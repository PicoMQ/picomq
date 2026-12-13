//! The Durable Streams open protocol frontend.
//!
//! `ProtocolConverter`,
//! and the DS `SseEncoder`, on the exact wire vocabulary of the spec
//! (`Stream-*` / `Producer-*` headers are protocol constants and are NOT
//! rebranded):
//!
//! - `PUT /name`   create, optionally with an initial body (idempotent)

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::Response;
use axum::routing::any;
use bytes::Bytes;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;

use picomq_auth::{Audience, Authorizer};
use picomq_core::record::LogRecord;
use picomq_protocol::ds::{
    DEFAULT_CT, H_PRODUCER_EPOCH, H_PRODUCER_EXPECTED_SEQ, H_PRODUCER_ID, H_PRODUCER_RECEIVED_SEQ,
    H_PRODUCER_SEQ, H_STREAM_CLOSED, H_STREAM_CURSOR, H_STREAM_EXPIRES_AT, H_STREAM_NEXT_OFFSET,
    H_STREAM_PARTITIONS, H_STREAM_RETENTION_BYTES, H_STREAM_RETENTION_MS, H_STREAM_SEQ,
    H_STREAM_SSE_DATA_ENCODING, H_STREAM_TTL, H_STREAM_UP_TO_DATE, LIVE_LONG_POLL, LIVE_SSE,
    OFFSET_NOW, Q_CURSOR, Q_LIVE, Q_OFFSET, SseEncoder, encode_json_array, split_body,
};
use picomq_protocol::mime::{is_json, mime_of};
use picomq_server::ownership::OwnershipService;
use picomq_server::types::Producer;
use picomq_server::{
    AppendCommand, CreateCommand, DEFAULT_REQUEST_MEMORY_BYTES, ErrorKind, OffsetToken, ReadResult,
    RequestMemory, Reservation, ServiceError, Topics,
};

use crate::http::{
    bad_request, base_response, cursor, etag, format_instant, header_str, parse_instant_header,
    parse_partitions_header, parse_retention_headers, parse_strict_u64_header, query_param,
    set_header, truthy,
};
use crate::partition;
use crate::requests::{QUEUED_CHUNKS, attach, refused, reserve_response};
use crate::route::{Routing, RoutingMode, stream_name};

const CT_EVENT_STREAM: &str = "text/event-stream";
const CT_TEXT: &str = "text/plain; charset=utf-8";
const CACHE_CATCH_UP: &str = "public, max-age=60, stale-while-revalidate=300";
const DEFAULT_MAX_CHUNK_SIZE: usize = 64 * 1024;
const DEFAULT_MAX_REQUEST_SIZE: usize = 32 * 1024 * 1024;

/// The Durable Streams frontend over one node's topics + ownership pair.
///
/// Defaults: 25s long poll, 55s SSE cap, 64 KiB chunks, 32 MiB request bodies.
pub struct DsFrontend {
    topics: Arc<Topics>,
    ownership: Arc<dyn OwnershipService>,
    authorizer: Option<Arc<Authorizer>>,
    mode: RoutingMode,
    long_poll_timeout: Duration,
    sse_max_duration: Duration,
    max_chunk_size: usize,
    max_request_size: usize,
    requests: Arc<RequestMemory>,
}

impl DsFrontend {
    pub fn new(
        topics: Arc<Topics>,
        ownership: Arc<dyn OwnershipService>,
        mode: RoutingMode,
    ) -> Self {
        Self::with_tuning(
            topics,
            ownership,
            mode,
            Duration::from_secs(25),
            Duration::from_secs(55),
            DEFAULT_MAX_CHUNK_SIZE,
            DEFAULT_MAX_REQUEST_SIZE,
        )
    }

    pub fn with_tuning(
        topics: Arc<Topics>,
        ownership: Arc<dyn OwnershipService>,
        mode: RoutingMode,
        long_poll_timeout: Duration,
        sse_max_duration: Duration,
        max_chunk_size: usize,
        max_request_size: usize,
    ) -> Self {
        Self {
            topics,
            ownership,
            authorizer: None,
            mode,
            long_poll_timeout,
            sse_max_duration,
            max_chunk_size: if max_chunk_size > 0 {
                max_chunk_size
            } else {
                DEFAULT_MAX_CHUNK_SIZE
            },
            max_request_size: if max_request_size > 0 {
                max_request_size
            } else {
                DEFAULT_MAX_REQUEST_SIZE
            },
            requests: Arc::new(RequestMemory::new(DEFAULT_REQUEST_MEMORY_BYTES)),
        }
    }

    /// `None` disables the gate; requests pass through unauthenticated.
    pub fn with_authorizer(mut self, authorizer: Option<Arc<Authorizer>>) -> Self {
        self.authorizer = authorizer;
        self
    }

    pub fn with_requests(mut self, requests: Arc<RequestMemory>) -> Self {
        self.requests = requests;
        self
    }

    fn routing(&self) -> Routing<'_> {
        Routing {
            ownership: self.ownership.as_ref(),
            topics: &self.topics,
            mode: self.mode,
        }
    }

    pub fn router(self: Arc<Self>) -> Router {
        let limit = self.max_request_size;
        Router::new()
            .fallback(any(dispatch))
            .layer(axum::extract::DefaultBodyLimit::max(limit))
            .with_state(self)
    }
}

async fn dispatch(
    State(frontend): State<Arc<DsFrontend>>,
    request: axum::extract::Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let body = match axum::body::to_bytes(body, frontend.max_request_size).await {
        Ok(body) => body,
        Err(_) => return fail(413, "content too large"),
    };
    let permit = match crate::auth::gate(
        frontend.authorizer.as_deref(),
        Audience::DurableStreams,
        &parts.method,
        &parts.uri,
        &parts.headers,
        &body,
    )
    .await
    {
        Ok(permit) => permit,
        Err(response) => return *response,
    };
    let name = match permit {
        Some(permit) => permit.stream_name,
        None => match stream_name(&parts.uri) {
            Ok(name) => name,
            Err(e) => return service_error_response(e),
        },
    };
    let requested = match partition::requested(&parts.uri) {
        Ok(requested) => requested,
        Err(e) => return service_error_response(e),
    };
    let routing = frontend.routing();
    if let Some(response) = routing
        .route(&parts.method, &parts.uri, &name, requested)
        .await
    {
        return response;
    }

    let (method, uri) = (parts.method.clone(), parts.uri.clone());
    let response = frontend.handle(parts, body, name.clone(), requested).await;

    routing
        .route_refused(response, &method, &uri, &name, requested)
        .await
}

impl DsFrontend {
    async fn handle(
        &self,
        parts: Parts,
        body: Bytes,
        name: String,
        requested: Option<u32>,
    ) -> Response {
        let Parts {
            method,
            uri,
            headers,
            ..
        } = parts;

        let result = match method {
            Method::OPTIONS => Ok(options()),
            Method::PUT => self.put(&uri, &headers, body, name).await,
            Method::POST => self.post(&headers, body, name, requested).await,
            Method::DELETE => match self.topics.delete(&name).await {
                Ok(deleted) => Ok(respond(if deleted { 204 } else { 404 }, None, false)),
                Err(e) => Err(e),
            },
            Method::HEAD => self.head(&name, requested).await,
            Method::GET => self.get(&uri, &headers, &name, requested).await,
            _ => Ok(fail(405, "method not allowed")),
        };
        result.unwrap_or_else(service_error_response)
    }

    async fn put(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        body: Bytes,
        name: String,
    ) -> Result<Response, ServiceError> {
        let ttl_seconds = parse_strict_u64_header(headers, H_STREAM_TTL, "invalid Stream-TTL")?;
        let expires_at_ms =
            parse_instant_header(headers, H_STREAM_EXPIRES_AT, "invalid Stream-Expires-At")?;
        if ttl_seconds.is_some() && expires_at_ms.is_some() {
            return Err(bad_request("Stream-TTL and Stream-Expires-At both set"));
        }

        let partitions = parse_partitions_header(headers, H_STREAM_PARTITIONS)?;
        let retention =
            parse_retention_headers(headers, H_STREAM_RETENTION_MS, H_STREAM_RETENTION_BYTES)?;

        let content_type = header_str(headers, header::CONTENT_TYPE.as_str())
            .filter(|v| !v.is_empty())
            .unwrap_or(DEFAULT_CT)
            .to_owned();
        let initial_records = if body.is_empty() {
            Vec::new()
        } else {
            records_of(&content_type, &body, true)?
        };
        let result = self
            .topics
            .create(CreateCommand {
                ttl_seconds,
                expires_at_ms,
                closed: truthy(headers, H_STREAM_CLOSED),
                initial_records,
                partitions,
                retention,
                ..CreateCommand::new(name, content_type)
            })
            .await?;
        let meta = result.meta;

        let mut response = respond(
            if result.created { 201 } else { 200 },
            meta.offsets.as_ref().map(|offsets| &offsets.next_offset),
            meta.topic.closed,
        );
        set_header(
            &mut response,
            header::CONTENT_TYPE.as_str(),
            &meta.topic.content_type,
        );
        if result.created {
            let mut location = self
                .ownership
                .local_node()
                .advertised_address
                .trim_end_matches('/')
                .to_owned();
            location.push_str(uri.path());
            set_header(&mut response, header::LOCATION.as_str(), &location);
        }
        Ok(response)
    }

    async fn post(
        &self,
        headers: &HeaderMap,
        body: Bytes,
        name: String,
        requested: Option<u32>,
    ) -> Result<Response, ServiceError> {
        let partition = partition::resolve(&self.topics, &name, requested).await?;
        let close = truthy(headers, H_STREAM_CLOSED);
        let producer = producer_of(headers)?;
        let has_producer = producer.is_some();
        let content_type = header_str(headers, header::CONTENT_TYPE.as_str()).map(str::to_owned);

        if body.is_empty() && !close {
            return Err(bad_request("Empty body"));
        }
        let records = match content_type.as_deref().filter(|ct| !ct.is_empty()) {
            _ if body.is_empty() => Vec::new(),
            None => return Err(bad_request("missing Content-Type")),
            Some(ct) => records_of(ct, &body, false)?,
        };

        let result = self
            .topics
            .append(
                &name,
                partition,
                AppendCommand {
                    records,
                    content_type: content_type.clone(),
                    stream_seq: header_str(headers, H_STREAM_SEQ).map(str::to_owned),
                    match_seq: None,
                    producer,
                    close_after: close,
                }
                .normalized(),
            )
            .await?;

        let producer_appended = has_producer && result.applied;
        let mut response = respond(
            if producer_appended { 200 } else { 204 },
            Some(&result.next_offset),
            result.closed,
        );
        if let Some(ct) = content_type.filter(|ct| !ct.is_empty()) {
            set_header(&mut response, header::CONTENT_TYPE.as_str(), &ct);
        }
        if let Some(epoch) = result.producer_epoch {
            set_header(&mut response, H_PRODUCER_EPOCH, &epoch.to_string());
        }
        if let Some(seq) = result.producer_seq {
            set_header(&mut response, H_PRODUCER_SEQ, &seq.to_string());
        }
        Ok(response)
    }

    async fn head(&self, name: &str, requested: Option<u32>) -> Result<Response, ServiceError> {
        let Some((topic, offsets)) = partition::head(&self.topics, name, requested).await? else {
            return Ok(respond(404, None, false));
        };

        let next = offsets.map(|offsets| offsets.next_offset);
        let mut response = respond(200, next.as_ref(), topic.closed);
        set_header(
            &mut response,
            H_STREAM_PARTITIONS,
            &topic.partitions.to_string(),
        );
        set_header(
            &mut response,
            header::CONTENT_TYPE.as_str(),
            &topic.content_type,
        );
        if let Some(ttl) = topic.ttl_seconds {
            set_header(&mut response, H_STREAM_TTL, &ttl.to_string());
        }
        if let Some(expires_at_ms) = topic.expires_at_ms {
            set_header(
                &mut response,
                H_STREAM_EXPIRES_AT,
                &format_instant(expires_at_ms),
            );
        }
        if let Some(ms) = topic.retention.ms {
            set_header(&mut response, H_STREAM_RETENTION_MS, &ms.to_string());
        }
        if let Some(bytes) = topic.retention.bytes {
            set_header(&mut response, H_STREAM_RETENTION_BYTES, &bytes.to_string());
        }
        Ok(response)
    }

    async fn get(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        name: &str,
        requested: Option<u32>,
    ) -> Result<Response, ServiceError> {
        let partition = partition::resolve(&self.topics, name, requested).await?;
        let live = query_param(uri, Q_LIVE)?.filter(|v| !v.is_empty());
        let offset_raw = query_param(uri, Q_OFFSET)?;
        let offset_now = offset_raw
            .as_deref()
            .is_some_and(|raw| raw.eq_ignore_ascii_case(OFFSET_NOW));
        let offset = self
            .parse_offset(name, partition, offset_raw.as_deref(), live.is_some())
            .await?;
        let cursor_raw = query_param(uri, Q_CURSOR)?;
        let scope = format!("{name}:{partition}");

        match live.as_deref() {
            None => {
                let out = self
                    .topics
                    .read(name, partition, offset, self.max_chunk_size, 0)
                    .await?;
                self.read_response(headers, &scope, offset, out, false, offset_now)
                    .await
            }
            Some(LIVE_LONG_POLL) => {
                self.long_poll(
                    headers,
                    name,
                    partition,
                    &scope,
                    offset,
                    cursor_raw.as_deref(),
                )
                .await
            }
            Some(LIVE_SSE) => {
                self.sse(name, partition, offset, cursor_raw.as_deref())
                    .await
            }
            Some(_) => Err(bad_request("invalid live mode")),
        }
    }

    async fn long_poll(
        &self,
        headers: &HeaderMap,
        name: &str,
        partition: u32,
        scope: &str,
        offset: OffsetToken,
        cursor_raw: Option<&str>,
    ) -> Result<Response, ServiceError> {
        let cursor = cursor(cursor_raw);
        let out = self
            .topics
            .read(name, partition, offset, self.max_chunk_size, 0)
            .await?;
        if !(out.records.is_empty() && out.up_to_date) || out.closed {
            let mut response = self
                .read_response(headers, scope, offset, out, true, false)
                .await?;
            set_header(&mut response, H_STREAM_CURSOR, &cursor.to_string());
            return Ok(response);
        }

        let _reader = picomq_metrics::live_reader();
        if self
            .topics
            .wait_appended(name, partition, offset, self.long_poll_timeout)
            .await?
        {
            let out = self
                .topics
                .read(name, partition, offset, self.max_chunk_size, 0)
                .await?;
            let mut response = self
                .read_response(headers, scope, offset, out, true, false)
                .await?;
            set_header(&mut response, H_STREAM_CURSOR, &cursor.to_string());
            return Ok(response);
        }

        let Some((topic, offsets)) = partition::offsets(&self.topics, name, partition).await?
        else {
            return Ok(respond(404, None, false));
        };
        let mut response = respond(204, Some(&offsets.next_offset), topic.closed);
        set_header(&mut response, H_STREAM_CURSOR, &cursor.to_string());
        set_header(&mut response, H_STREAM_UP_TO_DATE, "true");
        Ok(response)
    }

    /// SSE tail per the DS spec: JSON streams emit a JSON-array data event,
    /// text streams raw lines, binary streams base64 (announced via
    /// `Stream-SSE-Data-Encoding`).
    async fn sse(
        &self,
        name: &str,
        partition: u32,
        start: OffsetToken,
        cursor_raw: Option<&str>,
    ) -> Result<Response, ServiceError> {
        let Some(topic) = self.topics.get(name).await? else {
            return Ok(respond(404, None, false));
        };
        let encoder = SseEncoder::new(&topic.content_type);
        let cursor = cursor(cursor_raw);

        let mut response = base_response(200);
        set_header(
            &mut response,
            header::CONTENT_TYPE.as_str(),
            CT_EVENT_STREAM,
        );
        set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-cache");
        if encoder.base64 {
            set_header(&mut response, H_STREAM_SSE_DATA_ENCODING, "base64");
        }

        let (tx, rx) = tokio::sync::mpsc::channel::<(Bytes, Reservation)>(QUEUED_CHUNKS);
        let topics = self.topics.clone();
        let requests = self.requests.clone();
        let name = name.to_owned();
        let max_chunk_size = self.max_chunk_size;
        let deadline = tokio::time::Instant::now() + self.sse_max_duration;
        let reader = picomq_metrics::live_reader();
        tokio::spawn(async move {
            let _reader = reader;
            let mut offset = start;
            let mut announced_caught_up = false;
            while tokio::time::Instant::now() < deadline {
                let taken = tokio::time::timeout_at(deadline, tx.reserve());
                let Ok(Ok(place)) = taken.await else {
                    return;
                };

                let Ok(read) = topics
                    .read(&name, partition, offset, max_chunk_size, 0)
                    .await
                else {
                    return;
                };

                if !read.records.is_empty() {
                    let bytes = read.value_bytes().min(requests.response_limit());
                    let reservation = requests.reserve(bytes).await;
                    let payloads: Vec<Bytes> = read
                        .records
                        .iter()
                        .map(|r| r.record.value.clone().unwrap_or_default())
                        .collect();
                    offset = read.next_offset;
                    let closed_at_tail = read.closed && read.up_to_date;
                    let events = [
                        encoder.data_event(&payloads),
                        encoder.control_event(
                            &offset.value(),
                            if closed_at_tail { None } else { Some(cursor) },
                            read.up_to_date,
                            closed_at_tail,
                        ),
                    ];
                    let events = Bytes::from(events.concat());
                    place.send((events, reservation));
                    if closed_at_tail {
                        return;
                    }
                    announced_caught_up = read.up_to_date;
                    continue;
                }

                if read.closed {
                    let control =
                        encoder.control_event(&read.next_offset.value(), None, true, true);
                    place.send((control, Reservation::default()));
                    return;
                }

                if !announced_caught_up {
                    let control =
                        encoder.control_event(&read.next_offset.value(), Some(cursor), true, false);
                    place.send((control, Reservation::default()));
                    announced_caught_up = true;
                }

                if topics
                    .wait_appended(&name, partition, offset, Duration::from_secs(1))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });

        *response.body_mut() = Body::from_stream(
            ReceiverStream::new(rx)
                .map(|(event, _reservation)| Ok::<_, std::convert::Infallible>(event)),
        );
        Ok(response)
    }

    async fn read_response(
        &self,
        headers: &HeaderMap,
        scope: &str,
        start: OffsetToken,
        out: ReadResult,
        live: bool,
        offset_now: bool,
    ) -> Result<Response, ServiceError> {
        let Some(reservation) = reserve_response(&self.requests, out.value_bytes()).await else {
            return Ok(refused());
        };

        let mut response = self.write_read(headers, scope, start, out, live, offset_now)?;
        attach(&mut response, reservation);
        Ok(response)
    }

    fn write_read(
        &self,
        headers: &HeaderMap,
        scope: &str,
        start: OffsetToken,
        out: ReadResult,
        live: bool,
        offset_now: bool,
    ) -> Result<Response, ServiceError> {
        let empty_tail = out.records.is_empty() && out.up_to_date;
        let json = is_json(&mime_of(Some(&out.content_type)));

        let mut response = base_response(if empty_tail && live { 204 } else { 200 });
        set_header(
            &mut response,
            header::CACHE_CONTROL.as_str(),
            if live || offset_now {
                "no-store"
            } else {
                CACHE_CATCH_UP
            },
        );
        set_header(
            &mut response,
            H_STREAM_NEXT_OFFSET,
            &out.next_offset.value(),
        );
        if out.closed && out.up_to_date {
            set_header(&mut response, H_STREAM_CLOSED, "true");
        }
        if out.up_to_date {
            set_header(&mut response, H_STREAM_UP_TO_DATE, "true");
        }
        let content_type = if out.content_type.is_empty() {
            DEFAULT_CT
        } else {
            &out.content_type
        };
        set_header(&mut response, header::CONTENT_TYPE.as_str(), content_type);

        if !live && !offset_now {
            let etag = etag(scope, &start, &out.next_offset, out.closed && empty_tail);
            set_header(&mut response, header::ETAG.as_str(), &etag);
            if header_str(headers, header::IF_NONE_MATCH.as_str()) == Some(etag.as_str()) {
                *response.status_mut() = StatusCode::NOT_MODIFIED;
                return Ok(response);
            }
        }

        if !(empty_tail && live) {
            let body = if json {
                let payloads: Vec<Bytes> = out
                    .records
                    .iter()
                    .map(|r| r.record.value.clone().unwrap_or_default())
                    .collect();
                encode_json_array(&payloads)
            } else {
                out.concatenated_values()
            };
            *response.body_mut() = Body::from(body);
        }
        Ok(response)
    }

    async fn parse_offset(
        &self,
        name: &str,
        partition: u32,
        raw: Option<&str>,
        required: bool,
    ) -> Result<OffsetToken, ServiceError> {
        let Some(raw) = raw else {
            if required {
                return Err(bad_request("offset required"));
            }
            return partition::start(&self.topics, name, partition).await;
        };
        if raw.eq_ignore_ascii_case(OFFSET_NOW) {
            return partition::offsets(&self.topics, name, partition)
                .await?
                .map(|(_, offsets)| offsets.next_offset)
                .ok_or_else(|| ServiceError::kind(ErrorKind::NotFound));
        }
        if OffsetToken::names_beginning(Some(raw)) {
            return partition::start(&self.topics, name, partition).await;
        }
        OffsetToken::parse(Some(raw))
    }
}

fn options() -> Response {
    let mut response = base_response(204);
    set_header(
        &mut response,
        "Access-Control-Allow-Methods",
        "GET, PUT, POST, DELETE, HEAD, OPTIONS",
    );
    set_header(
        &mut response,
        "Access-Control-Allow-Headers",
        "content-type, authorization, If-None-Match, Stream-Seq, Stream-TTL, Stream-Expires-At, \
         Stream-Partitions, Stream-Retention-Ms, Stream-Retention-Bytes, Stream-Closed, \
         Producer-Id, Producer-Epoch, Producer-Seq",
    );
    set_header(
        &mut response,
        "Access-Control-Expose-Headers",
        "Stream-Next-Offset, Stream-Cursor, Stream-Up-To-Date, Stream-Closed, Producer-Epoch, \
         Producer-Seq, Producer-Expected-Seq, Producer-Received-Seq, etag, content-type",
    );
    set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-store");
    response
}

pub(crate) fn service_error_response(e: ServiceError) -> Response {
    let kind = e.kind;
    let mut response = match e.kind {
        ErrorKind::NotFound => respond(404, None, false),
        ErrorKind::BadRequest
        | ErrorKind::InvalidName
        | ErrorKind::CorruptBatch
        | ErrorKind::MatchFailed => fail(400, &e.message),
        ErrorKind::OffsetOutOfRange => fail(410, &e.message),
        ErrorKind::Fenced => {
            let mut response = fail(403, &e.message);
            if let Some(epoch) = e.producer_epoch {
                set_header(&mut response, H_PRODUCER_EPOCH, &epoch.to_string());
            }
            response
        }
        ErrorKind::SequenceGap => {
            let mut response = fail(409, &e.message);
            if let Some(expected) = e.expected_seq {
                set_header(
                    &mut response,
                    H_PRODUCER_EXPECTED_SEQ,
                    &expected.to_string(),
                );
            }
            if let Some(received) = e.received_seq {
                set_header(
                    &mut response,
                    H_PRODUCER_RECEIVED_SEQ,
                    &received.to_string(),
                );
            }
            response
        }
        ErrorKind::Conflict | ErrorKind::Closed => respond(409, e.next_offset.as_ref(), e.closed),
        ErrorKind::Durability | ErrorKind::Internal => fail(500, &e.message),
        ErrorKind::Timeout => fail(504, &e.message),
        ErrorKind::Transferring | ErrorKind::Unavailable => fail(503, &e.message),
    };
    response.extensions_mut().insert(kind);

    response
}

/// DS bodies are value-only records; JSON arrays fan out per element.
fn records_of(
    content_type: &str,
    body: &Bytes,
    create: bool,
) -> Result<Vec<LogRecord>, ServiceError> {
    Ok(split_body(content_type, body, create)
        .map_err(|e| bad_request(e.message))?
        .into_iter()
        .map(LogRecord::value)
        .collect())
}

fn producer_of(headers: &HeaderMap) -> Result<Option<Producer>, ServiceError> {
    let id = header_str(headers, H_PRODUCER_ID);
    let epoch = header_str(headers, H_PRODUCER_EPOCH);
    let seq = header_str(headers, H_PRODUCER_SEQ);
    if id.is_none() && epoch.is_none() && seq.is_none() {
        return Ok(None);
    }
    let (Some(id), Some(epoch), Some(seq)) = (id, epoch, seq) else {
        return Err(bad_request(
            "All producer headers (Producer-Id, Producer-Epoch, Producer-Seq) must be provided \
             together",
        ));
    };
    if id.is_empty() {
        return Err(bad_request("Invalid Producer-Id: must not be empty"));
    }
    let epoch = parse_producer_long(
        epoch,
        "Invalid Producer-Epoch: must be a non-negative integer",
    )?;
    let seq = parse_producer_long(seq, "Invalid Producer-Seq: must be a non-negative integer")?;
    Ok(Some(Producer::new(id, epoch, seq)?))
}

fn parse_producer_long(raw: &str, message: &str) -> Result<u64, ServiceError> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad_request(message.to_owned()));
    }
    raw.parse::<u64>()
        .map_err(|_| bad_request(message.to_owned()))
}

fn respond(status: u16, next: Option<&OffsetToken>, closed: bool) -> Response {
    let mut response = base_response(status);
    set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-store");
    if let Some(next) = next {
        set_header(&mut response, H_STREAM_NEXT_OFFSET, &next.value());
    }
    if closed {
        set_header(&mut response, H_STREAM_CLOSED, "true");
    }
    response
}

pub(crate) fn fail(status: u16, message: &str) -> Response {
    let mut response = base_response(status);
    set_header(&mut response, header::CONTENT_TYPE.as_str(), CT_TEXT);
    set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-store");
    let message = if message.is_empty() { "error" } else { message };
    *response.body_mut() = Body::from(message.to_owned());
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moving_stream_is_unavailable_not_a_conflict() {
        let moving = service_error_response(ServiceError::kind(ErrorKind::Transferring));
        assert_eq!(moving.status(), 503);
        let conflict = service_error_response(ServiceError::kind(ErrorKind::Conflict));
        assert_eq!(conflict.status(), 409);
    }

    #[test]
    fn a_read_from_below_the_start_of_the_log_answers_410() {
        let below = service_error_response(ServiceError::kind(ErrorKind::OffsetOutOfRange));

        assert_eq!(below.status(), 410);
    }
}
