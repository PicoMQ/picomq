use axum::Json;
use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use picomq_auth::Operation;
use picomq_core::topic::Topic;
use picomq_metadata::ShardRow;
use picomq_server::{Log, ServiceError, partition_log};
use serde_json::{Value, json};

use super::{AdminState, missing_topic};
use crate::common::{error_response, gate, json_body, service_error};
use crate::paging::Paging;
use crate::partition;

const TRANSFER_BODY: usize = 4096;

pub(crate) fn routes() -> Router<AdminState> {
    Router::new()
        .route("/admin/cluster", get(cluster))
        .route("/admin/shards", get(shards))
        .route("/admin/transfers", post(transfer))
}

async fn cluster(State(state): State<AdminState>, headers: HeaderMap) -> Response {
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
    let config = state.node.config();
    let local = state.node.lookup().local();
    let row = state.node.registration();
    let counts = match state.node.metadata().lookup().counts().await {
        Ok(counts) => counts,
        Err(error) => return service_error(error.into()),
    };
    let body = json!({
        "clusterId": config.cluster_id,
        "nodeId": state.node.node_id(),
        "nodeEpoch": state.node.metadata().node_epoch(),
        "advertisedAddress": config.http_address,
        "membership": row.map(|row| row.membership.as_str()),
        "version": local.version(),
        "shardCount": local.counters().shards,
        "objectCount": counts.objects,
        "storedBytes": counts.bytes,
        "preparedObjectCount": counts.prepared,
        // A head that does not advance while depth grows means a stuck cleaner.
        "gc": {
            "backlog": counts.destroyed,
            "oldestSeq": counts.oldest_destroyed,
            "nextSeq": local.counters().next_destroyed_seq,
        },
        "topicCount": counts.topics,
        "tokenCount": counts.tokens,
        "leaseHolder": state.lease_holder(),
    });
    (StatusCode::OK, Json(body)).into_response()
}

async fn transfer(State(state): State<AdminState>, request: Request) -> Response {
    if let Err(response) = gate(
        state.authorizer.as_deref(),
        request.headers(),
        Operation::TransferStream,
        None,
    )
    .await
    {
        return *response;
    }
    let (parts, body) = request.into_parts();
    let body = match axum::body::to_bytes(body, TRANSFER_BODY).await {
        Ok(body) => body,
        Err(_) => return error_response(StatusCode::PAYLOAD_TOO_LARGE, "body too large"),
    };
    let request = Request::from_parts(parts, axum::body::Body::from(body.clone()));
    let body = match json_body(&body) {
        Ok(body) => body,
        Err(response) => return *response,
    };
    let Some(name) = body.get("topic").and_then(Value::as_str) else {
        return error_response(StatusCode::BAD_REQUEST, "missing \"topic\"");
    };
    let Some(to_node) = body
        .get("toNode")
        .and_then(Value::as_i64)
        .and_then(|node| i32::try_from(node).ok())
    else {
        return error_response(StatusCode::BAD_REQUEST, "expected \"toNode\": node id");
    };
    let requested = match body.get("partition") {
        None => None,
        Some(value) => match value.as_u64().and_then(|index| u32::try_from(index).ok()) {
            Some(index) => Some(index),
            None => return error_response(StatusCode::BAD_REQUEST, "invalid \"partition\""),
        },
    };
    let topic = match state.node.topics().get(name).await {
        Ok(Some(topic)) => topic,
        Ok(None) => return missing_topic(name),
        Err(e) => return service_error(e),
    };
    let (partition, log) = match partition_of(&topic, requested) {
        Ok(chosen) => chosen,
        Err(e) => return service_error(e),
    };
    match state.remote_owner(&topic, partition).await {
        Ok(Some(serving)) => return state.forward_to(serving, request).await,
        Ok(None) => {}
        Err(response) => return *response,
    }

    let from_node = state.node.node_id();
    let shard = match state.node.transfer(&log, to_node).await {
        Ok(shard) => shard,
        Err(e) => return service_error(e),
    };
    let body = json!({
        "log": { "topic": topic.name.spelling(), "partition": partition },
        "shard": shard.shard_id,
        "fromNode": from_node,
        "toNode": to_node,
    });
    (StatusCode::OK, Json(body)).into_response()
}

async fn shards(State(state): State<AdminState>, uri: Uri, headers: HeaderMap) -> Response {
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
    let paging = match Paging::from_query(&uri, &[]) {
        Ok(paging) => paging,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let after = match paging.after_as::<u64>() {
        Ok(after) => after,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };

    let page = state.node.shards(after, paging.limit);
    paging.reply(page, |_, shard| shard_json(shard))
}

fn shard_json(shard: &ShardRow) -> Value {
    json!({ "shard": shard.shard_id, "nodeId": shard.node_id, "epoch": shard.epoch })
}

fn partition_of(topic: &Topic, requested: Option<u32>) -> Result<(u32, Log), ServiceError> {
    let index = partition::choose(topic, requested)?;
    Ok((index, partition_log(topic, index)?))
}
