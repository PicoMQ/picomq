//! The admin surface over a node: liveness, readiness, cluster and node
//! introspection, admin writes (stream transfer, slot updates), and the
//! embedded console. [`serve`](crate::serve) binds this router on the
//! admin address.
//!
//! The shape is lease/SQL-native. Raft-shaped endpoints (`/admin/peers`,
//! `/admin/transfer-leader`, snapshot archives, a `leaderKnown` readiness
//! term) are intentionally never added: the metadata plane is SQL-backed
//! tables, and maintenance leadership is a lease, reported as `leaseHolder`.

mod cluster;
mod console;
mod groups;
mod nodes;
mod offsets;
mod overview;
mod records;
mod tokens;
mod topics;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use picomq_auth::{AuthError, AuthPrincipal, Authorizer, Operation};
use picomq_core::topic::Topic;
use picomq_listener::Connections;
use picomq_metrics::Metrics;
use picomq_server::{OwnershipService as _, PicoNode, partition_log};
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::common::{auth_error, authenticate, error_response, service_error};
use crate::forward::Forward;

pub const PROTOCOL_NAME: &str = "admin";

/// What `/ready` reports on.
///
/// `#drainBeforeShutdown` clears. It lives here rather than on [`PicoNode`]
/// because it is a serving-lifecycle fact (this process still wants traffic),
/// not node state: an embedded node with no HTTP has no use for it.
#[derive(Clone)]
pub struct AdminState {
    pub(crate) node: Arc<PicoNode>,
    serving: Arc<AtomicBool>,
    /// Maintenance-lease holdership, when the host runs a lease keeper.
    leadership: Option<watch::Receiver<bool>>,
    /// Bearer enforcement on `/admin` routes. `None` leaves them open.
    pub(crate) authorizer: Option<Arc<Authorizer>>,
    pub(crate) forward: Option<Forward>,
    pub(crate) connections: Option<Arc<Connections>>,
    metrics: Option<Metrics>,
}

impl AdminState {
    pub fn new(node: Arc<PicoNode>) -> Self {
        Self {
            node,
            serving: Arc::new(AtomicBool::new(true)),
            leadership: None,
            authorizer: None,
            forward: None,
            connections: None,
            metrics: None,
        }
    }

    pub fn with_metrics(mut self, metrics: Option<Metrics>) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn with_connections(mut self, connections: Option<Arc<Connections>>) -> Self {
        self.connections = connections;
        self
    }

    pub fn with_forward(mut self, forward: Option<Forward>) -> Self {
        self.forward = forward;
        self
    }

    pub fn with_leadership(mut self, leadership: Option<watch::Receiver<bool>>) -> Self {
        self.leadership = leadership;
        self
    }

    pub fn with_authorizer(mut self, authorizer: Option<Arc<Authorizer>>) -> Self {
        self.authorizer = authorizer;
        self
    }

    pub fn stop_serving(&self) {
        self.serving.store(false, Ordering::Relaxed);
    }

    fn lease_holder(&self) -> Option<bool> {
        self.leadership.as_ref().map(|rx| *rx.borrow())
    }

    async fn forward_to(&self, target: i32, request: Request) -> Response {
        let Some(forward) = &self.forward else {
            return error_response(
                StatusCode::BAD_GATEWAY,
                "this node does not forward requests",
            );
        };
        forward.to(&self.node, target, request).await
    }

    async fn post_json(
        &self,
        target: i32,
        path: &str,
        headers: &HeaderMap,
        body: &Value,
    ) -> Option<Value> {
        self.forward
            .as_ref()?
            .post_json(&self.node, target, path, headers, body)
            .await
    }

    async fn remote_owner(&self, topic: &Topic, index: u32) -> Result<Option<i32>, Box<Response>> {
        if index >= topic.partitions {
            return Err(Box::new(missing_partition(index)));
        }

        let log = partition_log(topic, index).map_err(|error| Box::new(service_error(error)))?;
        let owner = self
            .node
            .ownership()
            .owner_of(&log)
            .await
            .map_err(|error| Box::new(service_error(error)))?;
        Ok(owner.node_id())
    }
}

async fn authorized_topic(
    state: &AdminState,
    headers: &HeaderMap,
    op: Operation,
    name: &str,
) -> Result<Topic, Box<Response>> {
    let principal = authenticate(state.authorizer.as_deref(), headers).await?;
    let topic = match state.node.topics().get(name).await {
        Ok(Some(topic)) => topic,
        Ok(None) => return Err(Box::new(missing_topic(name))),
        Err(error) => return Err(Box::new(service_error(error))),
    };
    if !allowed(principal.as_ref(), op, &topic) {
        return Err(Box::new(auth_error(&AuthError::Denied)));
    }
    Ok(topic)
}

fn allowed(principal: Option<&AuthPrincipal>, op: Operation, topic: &Topic) -> bool {
    principal.is_none_or(|principal| principal.scope.allows(op, Some(topic.name.spelling())))
}

fn missing_topic(name: &str) -> Response {
    error_response(StatusCode::NOT_FOUND, format!("topic {name} not found"))
}

fn missing_partition(index: u32) -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        format!("partition {index} not found"),
    )
}

/// Probes and console assets are open. `/admin` routes are gated when an
/// authorizer is set: the asset shell carries no data, it prompts for a token.
pub fn router(state: AdminState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .merge(nodes::routes())
        .merge(cluster::routes())
        .merge(overview::routes())
        .merge(tokens::routes())
        .merge(topics::routes())
        .merge(records::routes())
        .merge(groups::routes())
        .fallback(get(console::serve))
        .layer(axum::middleware::from_fn(cors))
        .with_state(state)
}

/// OPTIONS preflight plus CORS headers, so a console served from another
/// origin can send `Authorization`.
async fn cors(request: Request, next: Next) -> Response {
    if request.method() == Method::OPTIONS {
        let mut response = StatusCode::NO_CONTENT.into_response();
        cors_headers(response.headers_mut());
        return response;
    }
    let mut response = next.run(request).await;
    cors_headers(response.headers_mut());
    response
}

fn cors_headers(headers: &mut HeaderMap) {
    headers.insert("Access-Control-Allow-Origin", HeaderValue::from_static("*"));
    headers.insert(
        "Access-Control-Allow-Methods",
        HeaderValue::from_static("GET, PUT, POST, DELETE, OPTIONS"),
    );
    headers.insert(
        "Access-Control-Allow-Headers",
        HeaderValue::from_static("authorization, content-type"),
    );
}

async fn health() -> Response {
    (StatusCode::OK, "ok").into_response()
}

/// 200 once this node can serve, 503 otherwise,
/// with a diagnostic body of the same shape.
///
/// Registration is the readiness signal: `PicoNode::start` returns only after
/// its `RegisterNode` command applied and the engine recovered its WAL. A
/// fenced registration, or one replaced at a later epoch, is not ready. A
/// joining node is ready: it joins once the load balancer that reads this
/// routes to it.
async fn ready(State(state): State<AdminState>) -> Response {
    let local = state.node.lookup().local();
    let row = state.node.registration();
    let serving = state.serving.load(Ordering::Relaxed);
    let ready = serving && row.as_ref().is_some_and(|row| !row.fenced());
    let body = json!({
        "ready": ready,
        "serving": serving,
        "membership": row.map(|row| row.membership.as_str()),
        "version": local.version(),
        "nodeId": state.node.node_id(),
    });
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(body)).into_response()
}
