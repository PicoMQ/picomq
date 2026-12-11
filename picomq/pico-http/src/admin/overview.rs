use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use picomq_auth::{AuthError, Operation};
use picomq_core::topic::TopicId;
use picomq_server::overview::{TopicUsage, Usage};
use serde_json::{Value, json};

use super::AdminState;
use crate::common::{auth_error, authenticate, gate, service_error};

pub(crate) fn routes() -> Router<AdminState> {
    Router::new().route("/admin/overview", get(overview))
}

async fn overview(State(state): State<AdminState>, headers: HeaderMap) -> Response {
    if let Err(response) = gate(
        state.authorizer.as_deref(),
        &headers,
        Operation::ClusterRead,
        None,
    )
    .await
    {
        return *response;
    }

    let overview = state.node.overview();
    let rankings = match overview.cached().await {
        Some(rankings) => rankings,
        None => match overview.rank(&usage(&state, &headers).await).await {
            Ok(rankings) => rankings,
            Err(error) => return service_error(error),
        },
    };
    let by_size: Vec<_> = rankings
        .by_size
        .iter()
        .map(|(topic, stored_bytes)| {
            json!({ "topic": topic.name.spelling(), "storedBytes": stored_bytes })
        })
        .collect();
    let by_write_rate: Vec<_> = rankings
        .by_write_rate
        .iter()
        .map(|(topic, rate)| json!({ "topic": topic.name.spelling(), "recordsPerSecond": rate }))
        .collect();

    let body = json!({
        "computedAtMs": rankings.computed_at_ms,
        "topicsBySize": by_size,
        "topicsByWriteRate": by_write_rate,
        "writeRateSinceMs": rankings.write_rate_since_ms,
    });
    (StatusCode::OK, Json(body)).into_response()
}

pub(crate) async fn node_usage(
    State(state): State<AdminState>,
    Path(id): Path<i32>,
    request: Request,
) -> Response {
    if id != state.node.node_id() {
        return state.forward_to(id, request).await;
    }
    let principal = match authenticate(state.authorizer.as_deref(), request.headers()).await {
        Ok(principal) => principal,
        Err(response) => return *response,
    };
    let permitted = principal
        .as_ref()
        .is_none_or(|principal| principal.scope.allows(Operation::ClusterRead, None));
    if !permitted {
        return auth_error(&AuthError::Denied);
    }

    let usage = match state.node.overview().usage().await {
        Ok(usage) => usage,
        Err(error) => return service_error(error),
    };
    let topics: Vec<Value> = usage
        .topics
        .iter()
        .map(|(id, stored)| json!({ "id": id.hex(), "bytes": stored.bytes, "records": stored.records }))
        .collect();
    let body = json!({ "measuredAtMs": usage.measured_at_ms, "topics": topics });
    (StatusCode::OK, Json(body)).into_response()
}

async fn usage(state: &AdminState, headers: &HeaderMap) -> Vec<Arc<Usage>> {
    let local_id = state.node.node_id();
    let body = json!({});
    let local = state.node.lookup().local();
    let others = local
        .nodes()
        .values()
        .filter(|node| !node.fenced() && node.node_id != local_id)
        .map(|node| {
            let body = &body;
            async move {
                let path = format!("/admin/nodes/{}/usage", node.node_id);
                let answer = state.post_json(node.node_id, &path, headers, body).await?;
                parse_usage(&answer)
            }
        });

    let mut usages: Vec<Arc<Usage>> = futures::future::join_all(others)
        .await
        .into_iter()
        .flatten()
        .collect();
    if let Ok(own) = state.node.overview().usage().await {
        usages.push(own);
    }
    usages
}

fn parse_usage(body: &Value) -> Option<Arc<Usage>> {
    let topics = body["topics"]
        .as_array()?
        .iter()
        .filter_map(|entry| {
            let id = TopicId::from_hex(entry["id"].as_str()?)?;
            let stored = TopicUsage {
                bytes: entry["bytes"].as_u64()?,
                records: entry["records"].as_u64()?,
            };
            Some((id, stored))
        })
        .collect();
    Some(Arc::new(Usage {
        measured_at_ms: body["measuredAtMs"].as_i64()?,
        topics,
    }))
}
