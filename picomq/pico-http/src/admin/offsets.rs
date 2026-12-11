use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use axum::Json;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use picomq_auth::{AuthError, Operation};
use picomq_core::topic::{Topic, TopicId};
use picomq_metadata::Local;
use picomq_server::{Log, Partition, Placement, partition_log};
use serde_json::{Value, json};

use super::{AdminState, allowed};
use crate::common::{auth_error, authenticate, error_response, read_json};

const MAX_PARTITIONS: usize = 1_000;
const MAX_BODY: usize = MAX_PARTITIONS * 512;

#[derive(Debug, Clone, PartialEq, Eq)]
struct OffsetsRequest {
    topic: String,
    index: u32,
    timestamp: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Offsets {
    pub(crate) start: u64,
    pub(crate) next: u64,
    pub(crate) at_timestamp: Option<u64>,
    pub(crate) stored_bytes: u64,
}

pub(crate) async fn owned_offsets(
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
    let body = match read_json(request, MAX_BODY).await {
        Ok(body) => body,
        Err(response) => return *response,
    };
    let Some(requests) = requests(&body).filter(|requests| requests.len() <= MAX_PARTITIONS) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            format!("expected up to {MAX_PARTITIONS} partitions as {{\"topic\", \"index\"}}"),
        );
    };

    let mut topics: BTreeMap<String, Option<Topic>> = BTreeMap::new();
    for request in &requests {
        if let Entry::Vacant(slot) = topics.entry(request.topic.clone()) {
            let topic = state.node.topics().get(&request.topic).await;
            slot.insert(topic.ok().flatten());
        }
    }
    let mut wanted = Vec::with_capacity(requests.len());
    for request in &requests {
        let Some(topic) = topics.get(&request.topic).and_then(Option::as_ref) else {
            continue;
        };
        if !allowed(principal.as_ref(), Operation::Head, topic) {
            return auth_error(&AuthError::Denied);
        }
        wanted.push((topic, request.index, request.timestamp));
    }

    let read = local_offsets(&state, &wanted).await;
    let owned: Vec<Value> = wanted
        .iter()
        .zip(read)
        .filter_map(|((topic, index, _), offsets)| {
            let offsets = offsets?;
            Some(json!({
                "topicId": topic.id.hex(),
                "index": index,
                "startOffset": offsets.start,
                "nextOffset": offsets.next,
                "atOffset": offsets.at_timestamp,
                "storedBytes": offsets.stored_bytes,
            }))
        })
        .collect();

    (StatusCode::OK, Json(json!({ "partitions": owned }))).into_response()
}

pub(crate) async fn placements(
    state: &AdminState,
    partitions: &[(&Topic, u32)],
) -> Vec<Option<Placement>> {
    let logs: Vec<Option<Log>> = partitions
        .iter()
        .map(|(topic, index)| partition_log(topic, *index).ok())
        .collect();
    let known: Vec<Log> = logs.iter().flatten().cloned().collect();
    let mut placements = match state.node.service().placements(&known).await {
        Ok(placements) => placements.into_iter(),
        Err(_) => Vec::new().into_iter(),
    };

    logs.iter()
        .map(|log| log.as_ref().and_then(|_| placements.next().flatten()))
        .collect()
}

pub(crate) async fn current(
    state: &AdminState,
    headers: &HeaderMap,
    partitions: &[(&Topic, u32, Option<Placement>)],
    timestamp: Option<i64>,
) -> BTreeMap<Partition, (Option<Offsets>, bool)> {
    let local_node = state.node.node_id();

    let mut remote: BTreeMap<i32, Vec<OffsetsRequest>> = BTreeMap::new();
    for (topic, index, placement) in partitions {
        let owner = placement.and_then(|placement| placement.node_id);
        if let Some(owner) = owner.filter(|owner| *owner != local_node) {
            remote.entry(owner).or_default().push(OffsetsRequest {
                topic: topic.name.spelling().to_owned(),
                index: *index,
                timestamp,
            });
        }
    }
    let owned = from_owners(state, headers, remote).await;

    let local: Vec<_> = partitions
        .iter()
        .filter(|(_, _, placement)| {
            placement.and_then(|placement| placement.node_id) == Some(local_node)
        })
        .map(|(topic, index, _)| (*topic, *index, timestamp))
        .collect();
    let read = local_offsets(state, &local).await;

    let mut known: BTreeMap<Partition, (Option<Offsets>, bool)> = partitions
        .iter()
        .map(|(topic, index, _)| {
            let partition = Partition::new(topic.id, *index);
            let offsets = owned.get(&partition).copied();
            (partition, (offsets, offsets.is_some()))
        })
        .collect();
    for ((topic, index, _), offsets) in local.iter().zip(read) {
        known.insert(
            Partition::new(topic.id, *index),
            (offsets, offsets.is_some()),
        );
    }
    known
}

pub(crate) fn fenced(local: &Local, node: i32) -> bool {
    local.nodes().get(&node).is_some_and(|row| row.fenced())
}

async fn from_owners(
    state: &AdminState,
    headers: &HeaderMap,
    remote: BTreeMap<i32, Vec<OffsetsRequest>>,
) -> BTreeMap<Partition, Offsets> {
    let requests = remote.into_iter().map(|(owner, requests)| async move {
        let body = json!({
            "partitions": requests
                .iter()
                .map(|request| json!({
                    "topic": request.topic,
                    "index": request.index,
                    "timestamp": request.timestamp,
                }))
                .collect::<Vec<_>>(),
        });
        let path = format!("/admin/nodes/{owner}/offsets");
        let owned = state.post_json(owner, &path, headers, &body).await;
        owned.map_or_else(Vec::new, |owned| reported(&owned))
    });

    futures::future::join_all(requests)
        .await
        .into_iter()
        .flatten()
        .collect()
}

async fn local_offsets(
    state: &AdminState,
    partitions: &[(&Topic, u32, Option<i64>)],
) -> Vec<Option<Offsets>> {
    let logs: Vec<Log> = partitions
        .iter()
        .filter_map(|(topic, index, _)| partition_log(topic, *index).ok())
        .collect();
    let stored = match state.node.service().stored_bytes(&logs).await {
        Ok(stored) if stored.len() == partitions.len() => stored,
        _ => vec![None; partitions.len()],
    };

    let topics = state.node.topics();
    let mut read = Vec::with_capacity(partitions.len());
    for ((topic, index, timestamp), stored) in partitions.iter().zip(stored) {
        let offsets = async {
            let offsets = topics.offsets(topic, *index).await.ok()?;
            let next = offsets.next_offset.record_offset();
            let at_timestamp = match timestamp {
                Some(timestamp) => {
                    let found = topics.record_at_or_after(topic, *index, *timestamp).await;
                    Some(found.ok()?.map_or(next, |record| record.offset))
                }
                None => None,
            };
            Some(Offsets {
                start: offsets.start_offset.record_offset(),
                next,
                at_timestamp,
                stored_bytes: stored?,
            })
        };
        read.push(offsets.await);
    }
    read
}

fn requests(body: &Value) -> Option<Vec<OffsetsRequest>> {
    body["partitions"]
        .as_array()?
        .iter()
        .map(|entry| {
            Some(OffsetsRequest {
                topic: entry["topic"].as_str()?.to_owned(),
                index: u32::try_from(entry["index"].as_u64()?).ok()?,
                timestamp: entry["timestamp"].as_i64(),
            })
        })
        .collect()
}

fn reported(body: &Value) -> Vec<(Partition, Offsets)> {
    body["partitions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let topic = TopicId::from_hex(entry["topicId"].as_str()?)?;
            let index = u32::try_from(entry["index"].as_u64()?).ok()?;
            let offsets = Offsets {
                start: entry["startOffset"].as_u64()?,
                next: entry["nextOffset"].as_u64()?,
                at_timestamp: entry["atOffset"].as_u64(),
                stored_bytes: entry["storedBytes"].as_u64()?,
            };
            Some((Partition::new(topic, index), offsets))
        })
        .collect()
}
