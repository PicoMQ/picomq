use std::collections::BTreeMap;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use picomq_auth::{AuthError, Operation};
use picomq_core::topic::{Retention, Topic};
use picomq_protocol::config::ConfigUpdate;
use picomq_server::{CreateCommand, Page, Partition, Placement, page, partition_log};
use serde_json::{Value, json};

use super::offsets::{self, Offsets};
use super::{AdminState, allowed, authorized_topic, missing_partition, missing_topic};
use crate::common::streams::update_command;
use crate::common::{
    auth_error, authenticate, error_response, json_body, read_json, service_error,
};
use crate::paging::Paging;

const TRIM_BODY: usize = 4096;
const SIZE_BODY: usize = 4096;

pub(crate) fn routes() -> Router<AdminState> {
    Router::new()
        .route("/admin/topics", get(list).post(create))
        .route(
            "/admin/topics/{name}",
            get(detail).patch(update).delete(delete_topic),
        )
        .route("/admin/topics/{name}/partitions", get(partitions))
        .route("/admin/topics/{name}/partitions/{index}", get(partition))
        .route("/admin/topics/{name}/partitions/{index}/trim", post(trim))
}

async fn list(State(state): State<AdminState>, uri: Uri, headers: HeaderMap) -> Response {
    let principal = match authenticate(state.authorizer.as_deref(), &headers).await {
        Ok(principal) => principal,
        Err(response) => return *response,
    };
    let paging = match Paging::from_query(&uri, &["prefix"]) {
        Ok(paging) => paging,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };

    let page = match state
        .node
        .topics()
        .list(
            paging.filter("prefix").unwrap_or("/"),
            paging.after.as_deref(),
            paging.limit,
            |topic| allowed(principal.as_ref(), Operation::List, topic),
        )
        .await
    {
        Ok(page) => page,
        Err(error) => return service_error(error),
    };

    paging.reply(page, |_, topic| topic_json(topic))
}

async fn detail(
    State(state): State<AdminState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let topic = match authorized_topic(&state, &headers, Operation::Head, &name).await {
        Ok(topic) => topic,
        Err(response) => return *response,
    };

    let logs: Vec<_> = (0..topic.partitions)
        .filter_map(|index| partition_log(&topic, index).ok())
        .collect();
    let placements = match state.node.service().placements(&logs).await {
        Ok(placements) => placements,
        Err(error) => return service_error(error),
    };
    let mut owners: BTreeMap<Option<i32>, u32> = BTreeMap::new();
    for placement in placements.into_iter().flatten() {
        *owners.entry(placement.node_id).or_default() += 1;
    }
    let serving = owners.keys().copied().flatten();
    let stored_bytes = total_size(&state, &headers, &topic, serving).await;

    let mut body = topic_json(&topic);
    body["storedBytes"] = json!(stored_bytes);
    body["owners"] = owners
        .into_iter()
        .map(|(node, partitions)| json!({ "nodeId": node, "partitions": partitions }))
        .collect();
    (StatusCode::OK, Json(body)).into_response()
}

pub(crate) async fn node_size(
    State(state): State<AdminState>,
    Path(id): Path<i32>,
    request: Request,
) -> Response {
    if id != state.node.node_id() {
        return state.forward_to(id, request).await;
    }
    let (parts, body) = request.into_parts();
    let body = match read_json(Request::from_parts(parts.clone(), body), SIZE_BODY).await {
        Ok(body) => body,
        Err(response) => return *response,
    };
    let Some(name) = body["topic"].as_str() else {
        return error_response(StatusCode::BAD_REQUEST, "expected {\"topic\": name}");
    };
    let topic = match authorized_topic(&state, &parts.headers, Operation::Head, name).await {
        Ok(topic) => topic,
        Err(response) => return *response,
    };

    match local_size(&state, &topic).await {
        Ok(bytes) => (StatusCode::OK, Json(json!({ "storedBytes": bytes }))).into_response(),
        Err(error) => service_error(error),
    }
}

async fn local_size(state: &AdminState, topic: &Topic) -> Result<u64, picomq_server::ServiceError> {
    let logs: Vec<_> = (0..topic.partitions)
        .filter_map(|index| partition_log(topic, index).ok())
        .collect();
    let stored = state.node.service().stored_bytes(&logs).await?;
    Ok(stored.into_iter().flatten().sum())
}

async fn total_size(
    state: &AdminState,
    headers: &HeaderMap,
    topic: &Topic,
    serving: impl Iterator<Item = i32>,
) -> u64 {
    let local = state.node.node_id();
    let body = json!({ "topic": topic.name.spelling() });
    let asked = serving.map(|node| {
        let body = &body;
        async move {
            if node == local {
                return local_size(state, topic).await.ok();
            }
            let path = format!("/admin/nodes/{node}/size");
            let answer = state.post_json(node, &path, headers, body).await?;
            answer["storedBytes"].as_u64()
        }
    });

    let sizes = futures::future::join_all(asked).await;
    sizes.into_iter().flatten().sum()
}

async fn partitions(
    State(state): State<AdminState>,
    Path(name): Path<String>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let topic = match authorized_topic(&state, &headers, Operation::Head, &name).await {
        Ok(topic) => topic,
        Err(response) => return *response,
    };
    let paging = match Paging::from_query(&uri, &["node"]) {
        Ok(paging) => paging,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let Ok(node) = paging.filter("node").map(str::parse::<i32>).transpose() else {
        return error_response(StatusCode::BAD_REQUEST, "node must be a node id");
    };
    let after = match paging.after_as::<u32>() {
        Ok(after) => after,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };

    let start = after.map_or(0, |after| after.saturating_add(1));
    let wanted = match node {
        Some(_) => page::fetch_count(paging.limit),
        None => paging.limit.saturating_add(1),
    };
    let indexes: Vec<u32> = (start..topic.partitions).take(wanted).collect();
    let partitions: Vec<(&Topic, u32)> = indexes.iter().map(|index| (&topic, *index)).collect();
    let placed = offsets::placements(&state, &partitions).await;
    let entries = indexes.into_iter().zip(placed);
    let page = Page::scan(entries, paging.limit, |_, placement| {
        node.is_none_or(|node| placement.is_some_and(|placement| placement.node_id == Some(node)))
    });

    let rows: Vec<_> = page
        .items
        .iter()
        .map(|(index, placement)| (&topic, *index, *placement))
        .collect();
    let known = offsets::current(&state, &headers, &rows, None).await;

    paging.reply(page, |index, placement| {
        let (offsets, current) = known
            .get(&Partition::new(topic.id, *index))
            .copied()
            .unwrap_or((None, false));
        partition_json(*index, placement.as_ref(), offsets, current)
    })
}

async fn partition(
    State(state): State<AdminState>,
    Path((name, index)): Path<(String, u32)>,
    headers: HeaderMap,
) -> Response {
    let topic = match authorized_topic(&state, &headers, Operation::Head, &name).await {
        Ok(topic) => topic,
        Err(response) => return *response,
    };
    if index >= topic.partitions {
        return missing_partition(index);
    }

    let placement = offsets::placements(&state, &[(&topic, index)])
        .await
        .pop()
        .flatten();
    let known = offsets::current(&state, &headers, &[(&topic, index, placement)], None).await;

    let (offsets, current) = known
        .get(&Partition::new(topic.id, index))
        .copied()
        .unwrap_or((None, false));
    let body = partition_json(index, placement.as_ref(), offsets, current);
    (StatusCode::OK, Json(body)).into_response()
}

async fn create(State(state): State<AdminState>, headers: HeaderMap, body: Bytes) -> Response {
    let principal = match authenticate(state.authorizer.as_deref(), &headers).await {
        Ok(principal) => principal,
        Err(response) => return *response,
    };
    let body = match json_body(&body) {
        Ok(body) => body,
        Err(response) => return *response,
    };
    let command = match create_command(&body) {
        Ok(command) => command,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    if !principal.as_ref().is_none_or(|principal| {
        principal
            .scope
            .allows(Operation::Create, Some(&command.name))
    }) {
        return auth_error(&AuthError::Denied);
    }

    match state.node.topics().create(command).await {
        Ok(result) => {
            let status = if result.created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            };
            (status, Json(topic_json(&result.meta.topic))).into_response()
        }
        Err(error) => service_error(error),
    }
}

async fn update(
    State(state): State<AdminState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let topic = match authorized_topic(&state, &headers, Operation::Create, &name).await {
        Ok(topic) => topic,
        Err(response) => return *response,
    };
    let update = match ConfigUpdate::decode(topic.name.spelling().to_owned(), &body) {
        Ok(update) => update,
        Err(error) => return error_response(StatusCode::BAD_REQUEST, error.message),
    };

    let command = update_command(topic.name.spelling().to_owned(), update);
    match state.node.topics().update(command).await {
        Ok(topic) => (StatusCode::OK, Json(topic_json(&topic))).into_response(),
        Err(error) => service_error(error),
    }
}

async fn delete_topic(
    State(state): State<AdminState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let topic = match authorized_topic(&state, &headers, Operation::Delete, &name).await {
        Ok(topic) => topic,
        Err(response) => return *response,
    };

    match state.node.topics().delete(topic.name.spelling()).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => missing_topic(&name),
        Err(error) => service_error(error),
    }
}

async fn trim(
    State(state): State<AdminState>,
    Path((name, index)): Path<(String, u32)>,
    request: Request,
) -> Response {
    let topic = match authorized_topic(&state, request.headers(), Operation::Trim, &name).await {
        Ok(topic) => topic,
        Err(response) => return *response,
    };
    match state.remote_owner(&topic, index).await {
        Ok(Some(owner)) => return state.forward_to(owner, request).await,
        Ok(None) => {}
        Err(response) => return *response,
    }

    let body = match read_json(request, TRIM_BODY).await {
        Ok(body) => body,
        Err(response) => return *response,
    };
    let Some(before) = body["before"].as_u64() else {
        return error_response(StatusCode::BAD_REQUEST, "expected {\"before\": offset}");
    };

    match state
        .node
        .topics()
        .delete_records(&topic, index, before)
        .await
    {
        Ok(start) => (StatusCode::OK, Json(json!({ "startOffset": start }))).into_response(),
        Err(error) => service_error(error),
    }
}

fn topic_json(topic: &Topic) -> Value {
    json!({
        "name": topic.name.spelling(),
        "id": topic.id.hex(),
        "partitions": topic.partitions,
        "contentType": topic.content_type,
        "kafkaTopic": topic.name.kafka(),
        "retentionMs": topic.retention.ms,
        "retentionBytes": topic.retention.bytes,
        "ttlSeconds": topic.ttl_seconds,
        "expiresAtMs": topic.expires_at_ms,
        "closed": topic.closed,
    })
}

fn partition_json(
    index: u32,
    placement: Option<&Placement>,
    offsets: Option<Offsets>,
    current: bool,
) -> Value {
    json!({
        "index": index,
        "streamId": placement.map(|placement| placement.stream_id),
        "shard": placement.map(|placement| placement.shard_id),
        "ownerNodeId": placement.and_then(|placement| placement.node_id),
        "epoch": placement.map(|placement| placement.epoch),
        "startOffset": offsets.map(|offsets| offsets.start),
        "nextOffset": offsets.map(|offsets| offsets.next),
        "current": current,
        "storedBytes": offsets.map(|offsets| offsets.stored_bytes),
    })
}

fn create_command(body: &Value) -> Result<CreateCommand, String> {
    let name = body["name"]
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or("name is required")?;
    let content_type = body["contentType"]
        .as_str()
        .unwrap_or("application/octet-stream");
    let partitions = match &body["partitions"] {
        Value::Null => 1,
        value => value
            .as_u64()
            .and_then(|partitions| u32::try_from(partitions).ok())
            .ok_or("partitions must be a positive number")?,
    };

    let mut command = CreateCommand::new(name, content_type);
    command.partitions = partitions;
    command.ttl_seconds = optional_u64(body, "ttlSeconds")?;
    command.retention = Retention {
        ms: optional_u64(body, "retentionMs")?,
        bytes: optional_u64(body, "retentionBytes")?,
    };
    Ok(command)
}

fn optional_u64(body: &Value, field: &str) -> Result<Option<u64>, String> {
    match &body[field] {
        Value::Null => Ok(None),
        value => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("{field} must be a number")),
    }
}
