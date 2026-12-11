use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use picomq_auth::Operation;
use picomq_metadata::{Membership, NodeRow};
use picomq_metrics::{Gauges, MemoryGauge};
use s3stream::Budget;
use serde_json::{Value, json};

use super::{AdminState, offsets, overview, topics};
use crate::common::{error_response, gate, json_body, service_error};
use crate::forward::served_by;
use crate::paging::Paging;

pub(crate) fn routes() -> Router<AdminState> {
    Router::new()
        .route("/metrics", get(metrics))
        .route("/admin/nodes", get(nodes))
        .route("/admin/nodes/{id}", get(node).post(update_node))
        .route("/admin/nodes/{id}/metrics", get(node_metrics))
        .route("/admin/nodes/{id}/offsets", post(offsets::owned_offsets))
        .route("/admin/nodes/{id}/usage", post(overview::node_usage))
        .route("/admin/nodes/{id}/size", post(topics::node_size))
}

async fn nodes(State(state): State<AdminState>, uri: Uri, headers: HeaderMap) -> Response {
    if let Err(response) = gate(
        state.authorizer.as_deref(),
        &headers,
        Operation::NodeRead,
        None,
    )
    .await
    {
        return *response;
    }
    let paging = match Paging::from_query(&uri, &["membership"]) {
        Ok(paging) => paging,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let membership = match paging.filter("membership") {
        None => None,
        Some(name) => match Membership::ALL
            .into_iter()
            .find(|each| each.as_str() == name)
        {
            Some(membership) => Some(membership),
            None => {
                let names = Membership::ALL.map(Membership::as_str).join(", ");
                let message = format!("membership must be one of {names}");
                return error_response(StatusCode::BAD_REQUEST, message);
            }
        },
    };
    let after = match paging.after_as::<i32>() {
        Ok(after) => after,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };

    let page = state.node.nodes(after, paging.limit, |_, node| {
        membership.is_none_or(|membership| node.membership == membership)
    });
    let local_id = state.node.node_id();
    let counts = state.node.shard_counts();
    paging.reply(page, |id, node| {
        node_json(node, local_id, counts.get(id).copied().unwrap_or(0))
    })
}

async fn node(
    State(state): State<AdminState>,
    Path(id): Path<i32>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = gate(
        state.authorizer.as_deref(),
        &headers,
        Operation::NodeRead,
        None,
    )
    .await
    {
        return *response;
    }

    let Some(node) = state.node.node(id) else {
        return error_response(
            StatusCode::NOT_FOUND,
            format!("node {id} is not registered"),
        );
    };
    (StatusCode::OK, Json(node_json_for(&state, &node))).into_response()
}

async fn metrics(State(state): State<AdminState>, headers: HeaderMap) -> Response {
    if let Err(response) = gate(
        state.authorizer.as_deref(),
        &headers,
        Operation::NodeRead,
        None,
    )
    .await
    {
        return *response;
    }

    rendered(&state)
}

async fn node_metrics(
    State(state): State<AdminState>,
    Path(id): Path<i32>,
    request: Request,
) -> Response {
    if let Err(response) = gate(
        state.authorizer.as_deref(),
        request.headers(),
        Operation::NodeRead,
        None,
    )
    .await
    {
        return *response;
    }

    if id == state.node.node_id() {
        return rendered(&state);
    }
    state.forward_to(id, request).await
}

fn gauges(state: &AdminState) -> Gauges {
    let node = &state.node;
    let memory = node.memory();
    let gauge = |(holder, budget): (&'static str, Budget)| MemoryGauge {
        holder,
        used: budget.used,
        limit: budget.limit,
    };

    Gauges {
        shards_served: node.shards_served() as u64,
        open_streams: memory.engine.open_stream_count as u64,
        wal_uploads: memory.engine.wal_uploads as u64,
        utilization: u64::from(node.utilization().percent()),
        memory: memory
            .budgets()
            .into_iter()
            .chain(connections(state))
            .map(gauge)
            .collect(),
        resident: picomq_common::memory::resident(),
        allocated: picomq_common::memory::allocated(),
    }
}

fn connections(state: &AdminState) -> Option<(&'static str, Budget)> {
    let connections = state.connections.as_ref()?;
    let budget = Budget {
        used: connections.used_bytes(),
        limit: connections.limit_bytes(),
    };

    Some(("connections", budget))
}

fn rendered(state: &AdminState) -> Response {
    let Some(metrics) = &state.metrics else {
        return error_response(StatusCode::NOT_FOUND, "this node does not collect metrics");
    };

    let response = (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        metrics.render(&gauges(state)),
    )
        .into_response();
    served_by(&state.node, response)
}

/// Updates a registered node's placement weight by refreshing its
/// registration at its current epoch.
async fn update_node(
    State(state): State<AdminState>,
    Path(id): Path<i32>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = gate(
        state.authorizer.as_deref(),
        &headers,
        Operation::UpdateNodeSlots,
        None,
    )
    .await
    {
        return *response;
    }
    let body = match json_body(&body) {
        Ok(body) => body,
        Err(response) => return *response,
    };
    let Some(slots) = body
        .get("slots")
        .and_then(Value::as_u64)
        .and_then(|slots| u32::try_from(slots).ok())
    else {
        return error_response(StatusCode::BAD_REQUEST, "expected {\"slots\": count}");
    };

    match state.node.set_slots(id, slots).await {
        Ok(node) => (StatusCode::OK, Json(node_json_for(&state, &node))).into_response(),
        Err(error) => service_error(error),
    }
}

fn node_json_for(state: &AdminState, node: &NodeRow) -> Value {
    let counts = state.node.shard_counts();
    let shards = counts.get(&node.node_id).copied().unwrap_or(0);
    node_json(node, state.node.node_id(), shards)
}

fn node_json(node: &NodeRow, local_id: i32, shards: u64) -> Value {
    json!({
        "nodeId": node.node_id,
        "nodeEpoch": node.epoch,
        "advertisedAddress": if node.http_address.is_empty() {
            Value::Null
        } else {
            Value::String(node.http_address.clone())
        },
        "slots": node.slots,
        "local": node.node_id == local_id,
        "shardCount": shards,
        "membership": node.membership.as_str(),
    })
}
