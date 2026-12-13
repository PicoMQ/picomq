//! The Pico protocol: PicoMQ's native HTTP API. All custom headers use the
//! `Pico-*` prefix.
//!
//! - `PUT /name`          create (idempotent, 201 created / 200 exists / 409 CT clash)
//! - `POST /name`         append (single body, JSON batch, or binary batch) or
//!   trim when `Pico-Trim-Seq` is set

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

use picomq_auth::{Audience, Authorizer, Resource};
use picomq_core::record::{LogRecord, StreamRecord};
use picomq_core::topic::Topic;
use picomq_protocol::mime::mime_of;
use picomq_protocol::pico::{
    CT_BATCH_BINARY, CT_BATCH_JSON, CT_EVENT_STREAM, CT_JSON, DEFAULT_CT, E_BAD_REQUEST, E_CLOSED,
    E_CONFLICT, E_DURABILITY, E_FENCED, E_INTERNAL, E_MATCH_FAILED, E_NOT_FOUND,
    E_OFFSET_OUT_OF_RANGE, E_SEQUENCE_GAP, E_TIMEOUT, E_UNAVAILABLE, ErrorBody, FORMAT_BINARY,
    FORMAT_JSON, FORMAT_RAW, H_CLOSED, H_CURSOR, H_EXPECTED_SEQ, H_EXPIRES_AT, H_KAFKA_TOPIC,
    H_KEY, H_MATCH_SEQ, H_NEXT_SEQ, H_PARTITIONS, H_PRODUCER_EPOCH, H_PRODUCER_ID, H_PRODUCER_SEQ,
    H_RECEIVED_SEQ, H_RETENTION_BYTES, H_RETENTION_MS, H_START_SEQ, H_TIMESTAMP, H_TRIM_SEQ, H_TTL,
    H_UP_TO_DATE, LIVE_LONG_POLL, LIVE_SSE, Q_BYTES, Q_COUNT, Q_CURSOR, Q_FORMAT, Q_LIVE, Q_PREFIX,
    Q_SEQ, SEQ_NOW, StreamEntry, sse_control_event, sse_data_event,
};
use picomq_protocol::record::{
    PicoRecord, SequencedRecord, decode_batch_append, decode_json_append, encode_batch_read,
    encode_json_read,
};
use picomq_server::ownership::OwnershipService;
use picomq_server::{
    AppendCommand, CreateCommand, DEFAULT_REQUEST_MEMORY_BYTES, ErrorKind, LogOffsets, OffsetToken,
    ReadResult, RequestMemory, Reservation, ServiceError, Topics,
};

use crate::auth::Permit;
use crate::http::{
    bad_request, base_response, codec_error, cursor, etag, format_instant, header_str,
    parse_instant_header, parse_partitions_header, parse_retention_headers, parse_strict_u64,
    parse_strict_u64_header, query_param, set_header, truthy,
};
use crate::paging::Paging;
use crate::partition;
use crate::requests::{QUEUED_CHUNKS, attach, refused, reserve_response};
use crate::route::{Routing, RoutingMode, is_root, stream_name};

const CACHE_CATCH_UP: &str = "public, max-age=60, stale-while-revalidate=300";

const MAX_READ_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_MAX_CHUNK_SIZE: usize = 64 * 1024;
const DEFAULT_MAX_REQUEST_SIZE: usize = 32 * 1024 * 1024;

/// The Pico frontend over one node's topics + ownership pair.
///
/// Defaults: 25s long poll, 55s SSE cap, 64 KiB chunks, 32 MiB request bodies.
pub struct PicoFrontend {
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

impl PicoFrontend {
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

    /// `None` disables the gate, requests pass through unauthenticated.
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

    /// (`app.addHttpHandler(..., router::handle)`).
    pub fn router(self: Arc<Self>) -> Router {
        let limit = self.max_request_size;
        Router::new()
            .fallback(any(dispatch))
            .layer(axum::extract::DefaultBodyLimit::max(limit))
            .with_state(self)
    }
}

async fn dispatch(
    State(frontend): State<Arc<PicoFrontend>>,
    request: axum::extract::Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let body = match axum::body::to_bytes(body, frontend.max_request_size).await {
        Ok(body) => body,
        Err(_) => return error(413, "internal", "content too large", None),
    };
    let permit = match crate::auth::gate(
        frontend.authorizer.as_deref(),
        Audience::Pico,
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
    let name = match &permit {
        Some(permit) => permit.stream_name.clone(),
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
    let response = frontend
        .handle(parts, body, name.clone(), requested, permit)
        .await;

    routing
        .route_refused(response, &method, &uri, &name, requested)
        .await
}

impl PicoFrontend {
    async fn handle(
        &self,
        parts: Parts,
        body: Bytes,
        name: String,
        requested: Option<u32>,
        permit: Option<Permit>,
    ) -> Response {
        let Parts {
            method,
            uri,
            headers,
            ..
        } = parts;

        let result = match method {
            Method::OPTIONS => Ok(options()),
            Method::PUT => self.put(&uri, &headers, &body, &name).await,
            Method::POST => self.post(&uri, &headers, &body, &name, requested).await,
            Method::DELETE => self.delete(&name).await,
            Method::HEAD => self.head(&name, requested).await,
            Method::GET => {
                self.get(&uri, &headers, &name, requested, permit.as_ref())
                    .await
            }
            _ => Ok(error(405, "method_not_allowed", "method not allowed", None)),
        };
        result.unwrap_or_else(service_error_response)
    }

    async fn put(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        body: &Bytes,
        name: &str,
    ) -> Result<Response, ServiceError> {
        if is_root(uri) {
            return Ok(error(
                400,
                E_BAD_REQUEST,
                "cannot create the root stream",
                None,
            ));
        }
        if !body.is_empty() {
            return Ok(error(
                400,
                E_BAD_REQUEST,
                "create takes no body, append with POST",
                None,
            ));
        }

        let ttl_seconds = parse_strict_u64_header(headers, H_TTL, "invalid Pico-TTL")?;
        let expires_at_ms = parse_instant_header(headers, H_EXPIRES_AT, "invalid Pico-Expires-At")?;
        if ttl_seconds.is_some() && expires_at_ms.is_some() {
            return Err(bad_request("Pico-TTL and Pico-Expires-At both set"));
        }
        let partitions = parse_partitions_header(headers, H_PARTITIONS)?;
        let retention = parse_retention_headers(headers, H_RETENTION_MS, H_RETENTION_BYTES)?;

        let content_type = header_str(headers, header::CONTENT_TYPE.as_str())
            .filter(|v| !v.is_empty())
            .unwrap_or(DEFAULT_CT)
            .to_owned();
        let result = self
            .topics
            .create(CreateCommand {
                ttl_seconds,
                expires_at_ms,
                closed: truthy(headers, H_CLOSED),
                partitions,
                retention,
                ..CreateCommand::new(name, content_type.clone())
            })
            .await?;
        let meta = result.meta;
        let offsets = meta.offsets.as_ref();

        let mut response = respond(
            if result.created { 201 } else { 200 },
            offsets.map(|offsets| &offsets.next_offset),
            meta.topic.closed,
        );
        write_meta(&mut response, &meta.topic, offsets);
        if result.created {
            set_header(&mut response, header::LOCATION.as_str(), uri.path());
        }
        Ok(response)
    }

    async fn head(&self, name: &str, requested: Option<u32>) -> Result<Response, ServiceError> {
        let Some((topic, offsets)) = partition::head(&self.topics, name, requested).await? else {
            return Ok(respond(404, None, false));
        };

        let next = offsets.map(|offsets| offsets.next_offset);
        let mut response = respond(200, next.as_ref(), topic.closed);
        write_meta(&mut response, &topic, offsets.as_ref());
        Ok(response)
    }

    async fn post(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        body: &Bytes,
        name: &str,
        requested: Option<u32>,
    ) -> Result<Response, ServiceError> {
        if is_root(uri) {
            return Ok(error(400, E_BAD_REQUEST, "no stream in path", None));
        }
        if let Some(trim_seq) =
            parse_strict_u64_header(headers, H_TRIM_SEQ, "invalid Pico-Trim-Seq")?
        {
            if !body.is_empty() {
                return Err(bad_request("trim takes no body"));
            }
            let partition = partition::resolve(&self.topics, name, requested).await?;
            let start = self.topics.trim(name, partition, trim_seq).await?;
            let mut response = respond(200, None, false);
            set_header(&mut response, H_START_SEQ, &start.to_string());
            return Ok(response);
        }

        let partition = partition::resolve(&self.topics, name, requested).await?;
        self.append(name, partition, headers, body).await
    }

    async fn append(
        &self,
        name: &str,
        partition: u32,
        headers: &HeaderMap,
        body: &Bytes,
    ) -> Result<Response, ServiceError> {
        let close = truthy(headers, H_CLOSED);
        let match_seq = parse_strict_u64_header(headers, H_MATCH_SEQ, "invalid Pico-Match-Seq")?;
        let producer = producer_of(headers)?;
        if body.is_empty() && !close {
            return Err(bad_request("empty body"));
        }

        let records = if body.is_empty() {
            Vec::new()
        } else {
            decode_records(headers, body)?
        };
        let count = records.len() as u64;

        let result = self
            .topics
            .append(
                name,
                partition,
                AppendCommand {
                    records,
                    content_type: None,
                    stream_seq: None,
                    match_seq,
                    producer,
                    close_after: close,
                },
            )
            .await?;

        let mut response = respond(200, Some(&result.next_offset), result.closed);
        if let (true, Some(timestamp)) = (result.applied && count > 0, result.timestamp_ms) {
            let start = result.next_offset.record_offset() - count;
            set_header(&mut response, H_START_SEQ, &start.to_string());
            set_header(&mut response, H_TIMESTAMP, &timestamp.to_string());
        }
        if let Some(epoch) = result.producer_epoch {
            set_header(&mut response, H_PRODUCER_EPOCH, &epoch.to_string());
        }
        if let Some(seq) = result.producer_seq {
            set_header(&mut response, H_PRODUCER_SEQ, &seq.to_string());
        }
        Ok(response)
    }

    async fn delete(&self, name: &str) -> Result<Response, ServiceError> {
        let deleted = self.topics.delete(name).await?;
        Ok(respond(if deleted { 204 } else { 404 }, None, false))
    }

    async fn get(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        name: &str,
        requested: Option<u32>,
        permit: Option<&Permit>,
    ) -> Result<Response, ServiceError> {
        if is_root(uri) {
            return self.list(uri, permit).await;
        }

        let partition = partition::resolve(&self.topics, name, requested).await?;
        let scope = format!("{name}:{partition}");
        let seq = self.parse_seq(uri, headers, name, partition).await?;

        match query_param(uri, Q_LIVE)? {
            None => {
                let out = self.read(name, partition, seq, uri).await?;
                self.read_response(uri, headers, &scope, seq, out, false)
                    .await
            }
            Some(mode) if mode == LIVE_LONG_POLL => {
                self.long_poll(uri, headers, name, partition, &scope, seq)
                    .await
            }
            Some(mode) if mode == LIVE_SSE => self.sse(name, partition, seq).await,
            Some(mode) => Err(bad_request(format!("invalid live mode: {mode}"))),
        }
    }

    async fn list(&self, uri: &Uri, permit: Option<&Permit>) -> Result<Response, ServiceError> {
        let paging =
            Paging::from_query(uri, &[Q_PREFIX]).map_err(|message| bad_request(&message))?;
        let prefix = match permit {
            Some(permit) => permit.stream_name.clone(),
            None => paging
                .filter(Q_PREFIX)
                .filter(|prefix| !prefix.is_empty())
                .unwrap_or("/")
                .to_owned(),
        };

        let page = self
            .topics
            .list(&prefix, paging.after.as_deref(), paging.limit, |topic| {
                permit.is_none_or(|permit| {
                    permit.principal.scope.allows_stream(topic.name.spelling())
                })
            })
            .await?;

        let mut response = paging.reply(page, |_, topic| {
            let spelling = topic.name.spelling();
            let name = match permit {
                Some(permit) => permit.principal.scope.strip(Resource::Stream, spelling),
                None => spelling,
            };
            StreamEntry {
                name: name.to_owned(),
                content_type: Some(topic.content_type.clone()),
                partitions: topic.partitions,
                closed: topic.closed,
                ttl_seconds: topic.ttl_seconds,
                expires_at: topic.expires_at_ms.map(format_instant),
            }
            .encode()
        });
        set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-store");
        Ok(response)
    }

    async fn read(
        &self,
        name: &str,
        partition: u32,
        seq: OffsetToken,
        uri: &Uri,
    ) -> Result<ReadResult, ServiceError> {
        let count = parse_strict_u64(query_param(uri, Q_COUNT)?.as_deref(), "invalid count")?;
        let bytes = parse_strict_u64(query_param(uri, Q_BYTES)?.as_deref(), "invalid bytes")?;
        let cap = self.max_chunk_size.max(MAX_READ_BYTES);
        let max_bytes = match bytes {
            None => self.max_chunk_size,
            Some(bytes) => (bytes as usize).min(cap),
        };
        self.topics
            .read(name, partition, seq, max_bytes, count.unwrap_or(0) as usize)
            .await
    }

    async fn long_poll(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        name: &str,
        partition: u32,
        scope: &str,
        seq: OffsetToken,
    ) -> Result<Response, ServiceError> {
        let cursor = cursor(query_param(uri, Q_CURSOR)?.as_deref());
        let out = self.read(name, partition, seq, uri).await?;
        if !(out.records.is_empty() && out.up_to_date) || out.closed {
            let mut response = self
                .read_response(uri, headers, scope, seq, out, true)
                .await?;
            set_header(&mut response, H_CURSOR, &cursor.to_string());
            return Ok(response);
        }

        let _reader = picomq_metrics::live_reader();
        if self
            .topics
            .wait_appended(name, partition, seq, self.long_poll_timeout)
            .await?
        {
            let out = self.read(name, partition, seq, uri).await?;
            let mut response = self
                .read_response(uri, headers, scope, seq, out, true)
                .await?;
            set_header(&mut response, H_CURSOR, &cursor.to_string());
            return Ok(response);
        }

        let Some((topic, offsets)) = partition::offsets(&self.topics, name, partition).await?
        else {
            return Ok(respond(404, None, false));
        };
        let mut response = respond(204, Some(&offsets.next_offset), topic.closed);
        set_header(&mut response, H_CURSOR, &cursor.to_string());
        set_header(&mut response, H_UP_TO_DATE, "true");
        Ok(response)
    }

    async fn sse(
        &self,
        name: &str,
        partition: u32,
        start: OffsetToken,
    ) -> Result<Response, ServiceError> {
        if self.topics.get(name).await?.is_none() {
            return Ok(respond(404, None, false));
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
            let mut seq = start;
            let mut announced_caught_up = false;
            while tokio::time::Instant::now() < deadline {
                let taken = tokio::time::timeout_at(deadline, tx.reserve());
                let Ok(Ok(place)) = taken.await else {
                    return;
                };

                let Ok(read) = topics.read(&name, partition, seq, max_chunk_size, 0).await else {
                    return;
                };

                if !read.records.is_empty() {
                    let bytes = read.value_bytes().min(requests.response_limit());
                    let reservation = requests.reserve(bytes).await;
                    seq = read.next_offset;
                    let closed_at_tail = read.closed && read.up_to_date;
                    let records = to_sequenced(&read.records);
                    let events = [
                        sse_data_event(&records, seq.record_offset()),
                        sse_control_event(seq.record_offset(), read.up_to_date, closed_at_tail),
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
                    let control = sse_control_event(read.next_offset.record_offset(), true, true);
                    place.send((control, Reservation::default()));
                    return;
                }

                if !announced_caught_up {
                    let control = sse_control_event(read.next_offset.record_offset(), true, false);
                    place.send((control, Reservation::default()));
                    announced_caught_up = true;
                }

                if topics
                    .wait_appended(&name, partition, seq, Duration::from_secs(1))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });

        let mut response = base_response(200);
        set_header(
            &mut response,
            header::CONTENT_TYPE.as_str(),
            CT_EVENT_STREAM,
        );
        set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-cache");
        *response.body_mut() = Body::from_stream(
            ReceiverStream::new(rx)
                .map(|(event, _reservation)| Ok::<_, std::convert::Infallible>(event)),
        );
        Ok(response)
    }

    async fn read_response(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        scope: &str,
        start: OffsetToken,
        out: ReadResult,
        live: bool,
    ) -> Result<Response, ServiceError> {
        let Some(reservation) = reserve_response(&self.requests, out.value_bytes()).await else {
            return Ok(refused());
        };

        let mut response = self.write_read(uri, headers, scope, start, out, live)?;
        attach(&mut response, reservation);
        Ok(response)
    }

    fn write_read(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        scope: &str,
        start: OffsetToken,
        out: ReadResult,
        live: bool,
    ) -> Result<Response, ServiceError> {
        let format = query_param(uri, Q_FORMAT)?
            .filter(|f| !f.is_empty())
            .unwrap_or_else(|| FORMAT_JSON.into());
        let empty_tail = out.records.is_empty() && out.up_to_date;

        let mut response = base_response(if empty_tail && live { 204 } else { 200 });
        set_header(
            &mut response,
            header::CACHE_CONTROL.as_str(),
            if live { "no-store" } else { CACHE_CATCH_UP },
        );
        set_header(
            &mut response,
            H_NEXT_SEQ,
            &out.next_offset.record_offset().to_string(),
        );
        if out.up_to_date {
            set_header(&mut response, H_UP_TO_DATE, "true");
        }
        if out.closed && out.up_to_date {
            set_header(&mut response, H_CLOSED, "true");
        }

        if !live {
            let etag = etag(
                &format!("{scope}:{format}"),
                &start,
                &out.next_offset,
                out.closed && empty_tail,
            );
            set_header(&mut response, header::ETAG.as_str(), &etag);
            if header_str(headers, header::IF_NONE_MATCH.as_str()) == Some(etag.as_str()) {
                *response.status_mut() = StatusCode::NOT_MODIFIED;
                return Ok(response);
            }
        }

        if empty_tail && live {
            return Ok(response);
        }

        let records = to_sequenced(&out.records);
        match format.as_str() {
            FORMAT_JSON => {
                set_header(&mut response, header::CONTENT_TYPE.as_str(), CT_JSON);
                *response.body_mut() = Body::from(encode_json_read(&records));
            }
            FORMAT_BINARY => {
                set_header(
                    &mut response,
                    header::CONTENT_TYPE.as_str(),
                    CT_BATCH_BINARY,
                );
                *response.body_mut() = Body::from(encode_batch_read(&records));
            }
            FORMAT_RAW => {
                set_header(
                    &mut response,
                    header::CONTENT_TYPE.as_str(),
                    &out.content_type,
                );
                *response.body_mut() = Body::from(out.concatenated_values());
            }
            other => return Err(bad_request(format!("invalid format: {other}"))),
        }
        Ok(response)
    }

    async fn parse_seq(
        &self,
        uri: &Uri,
        headers: &HeaderMap,
        name: &str,
        partition: u32,
    ) -> Result<OffsetToken, ServiceError> {
        let Some(raw) = query_param(uri, Q_SEQ)? else {
            if let Some(last_event_id) =
                header_str(headers, "last-event-id").filter(|v| !v.is_empty())
            {
                return OffsetToken::parse(Some(last_event_id));
            }
            return partition::start(&self.topics, name, partition).await;
        };
        if raw.eq_ignore_ascii_case(SEQ_NOW) {
            return partition::offsets(&self.topics, name, partition)
                .await?
                .map(|(_, offsets)| offsets.next_offset)
                .ok_or_else(|| ServiceError::kind(ErrorKind::NotFound));
        }
        if OffsetToken::names_beginning(Some(&raw)) {
            return partition::start(&self.topics, name, partition).await;
        }
        OffsetToken::parse(Some(&raw))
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
        "content-type, authorization, If-None-Match, Pico-Key, Pico-Match-Seq, Pico-Trim-Seq, \
         Pico-TTL, Pico-Expires-At, Pico-Partitions, Pico-Retention-Ms, Pico-Retention-Bytes, \
         Pico-Closed, Pico-Producer-Id, Pico-Producer-Epoch, Pico-Producer-Seq",
    );
    set_header(
        &mut response,
        "Access-Control-Expose-Headers",
        "Pico-Start-Seq, Pico-Next-Seq, Pico-Timestamp, Pico-Cursor, Pico-Up-To-Date, Pico-Closed, \
         Pico-Producer-Epoch, Pico-Producer-Seq, Pico-Expected-Seq, Pico-Received-Seq, etag, \
         content-type",
    );
    set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-store");
    response
}

pub(crate) fn service_error_response(e: ServiceError) -> Response {
    let kind = e.kind;
    let mut response = match e.kind {
        ErrorKind::NotFound => error(404, E_NOT_FOUND, "no such stream", None),
        ErrorKind::BadRequest | ErrorKind::InvalidName | ErrorKind::CorruptBatch => {
            error(400, E_BAD_REQUEST, &e.message, None)
        }
        ErrorKind::OffsetOutOfRange => error(410, E_OFFSET_OUT_OF_RANGE, &e.message, None),
        ErrorKind::Fenced => {
            let mut response = error(403, E_FENCED, &e.message, None);
            if let Some(epoch) = e.producer_epoch {
                set_header(&mut response, H_PRODUCER_EPOCH, &epoch.to_string());
            }
            response
        }
        ErrorKind::SequenceGap => {
            let mut response = error(409, E_SEQUENCE_GAP, &e.message, None);
            if let Some(expected) = e.expected_seq {
                set_header(&mut response, H_EXPECTED_SEQ, &expected.to_string());
            }
            if let Some(received) = e.received_seq {
                set_header(&mut response, H_RECEIVED_SEQ, &received.to_string());
            }
            response
        }
        ErrorKind::MatchFailed => error(412, E_MATCH_FAILED, &e.message, e.next_offset.as_ref()),
        ErrorKind::Conflict => error(409, E_CONFLICT, &e.message, e.next_offset.as_ref()),
        ErrorKind::Closed => {
            let mut response = error(409, E_CLOSED, "stream is closed", e.next_offset.as_ref());
            set_header(&mut response, H_CLOSED, "true");
            response
        }
        ErrorKind::Durability => error(500, E_DURABILITY, &e.message, None),
        ErrorKind::Internal => error(500, E_INTERNAL, &e.message, None),
        ErrorKind::Timeout => error(504, E_TIMEOUT, &e.message, None),
        ErrorKind::Transferring | ErrorKind::Unavailable => {
            error(503, E_UNAVAILABLE, &e.message, None)
        }
    };
    response.extensions_mut().insert(kind);

    response
}

/// A batch body carries full records; any other body is one record whose
/// value is the body (optionally keyed via `Pico-Key`).
fn decode_records(headers: &HeaderMap, body: &Bytes) -> Result<Vec<LogRecord>, ServiceError> {
    let mime = mime_of(header_str(headers, header::CONTENT_TYPE.as_str()));
    let records = if mime == CT_BATCH_JSON {
        decode_json_append(body).map_err(codec_error)?
    } else if mime == CT_BATCH_BINARY {
        decode_batch_append(body).map_err(codec_error)?
    } else {
        let mut record = PicoRecord::new(body.clone());
        if let Some(key) = header_str(headers, H_KEY) {
            record.key = Some(Bytes::copy_from_slice(key.as_bytes()));
        }
        vec![record]
    };
    Ok(records.into_iter().map(to_log_record).collect())
}

fn to_log_record(record: PicoRecord) -> LogRecord {
    LogRecord {
        timestamp_ms: 0,
        key: record.key,
        value: record.body,
        headers: record.headers,
    }
}

fn producer_of(
    headers: &HeaderMap,
) -> Result<Option<picomq_server::types::Producer>, ServiceError> {
    let id = header_str(headers, H_PRODUCER_ID);
    let epoch = header_str(headers, H_PRODUCER_EPOCH);
    let seq = header_str(headers, H_PRODUCER_SEQ);
    if id.is_none() && epoch.is_none() && seq.is_none() {
        return Ok(None);
    }
    let (Some(id), Some(epoch), Some(seq)) = (id.filter(|v| !v.is_empty()), epoch, seq) else {
        return Err(bad_request(
            "all producer headers (Pico-Producer-Id, Pico-Producer-Epoch, Pico-Producer-Seq) \
             must be provided together",
        ));
    };
    let epoch = parse_strict_u64(Some(epoch), "invalid Pico-Producer-Epoch")?
        .ok_or_else(|| bad_request("invalid Pico-Producer-Epoch"))?;
    let seq = parse_strict_u64(Some(seq), "invalid Pico-Producer-Seq")?
        .ok_or_else(|| bad_request("invalid Pico-Producer-Seq"))?;
    Ok(Some(picomq_server::types::Producer::new(id, epoch, seq)?))
}

fn write_meta(response: &mut Response, topic: &Topic, offsets: Option<&LogOffsets>) {
    set_header(response, header::CONTENT_TYPE.as_str(), &topic.content_type);
    set_header(response, H_PARTITIONS, &topic.partitions.to_string());
    if let Some(offsets) = offsets {
        set_header(
            response,
            H_START_SEQ,
            &offsets.start_offset.record_offset().to_string(),
        );
    }
    if let Some(ttl) = topic.ttl_seconds {
        set_header(response, H_TTL, &ttl.to_string());
    }
    if let Some(expires_at_ms) = topic.expires_at_ms {
        set_header(response, H_EXPIRES_AT, &format_instant(expires_at_ms));
    }
    if let Some(ms) = topic.retention.ms {
        set_header(response, H_RETENTION_MS, &ms.to_string());
    }
    if let Some(bytes) = topic.retention.bytes {
        set_header(response, H_RETENTION_BYTES, &bytes.to_string());
    }
    if let Some(kafka) = topic.name.kafka() {
        set_header(response, H_KAFKA_TOPIC, kafka);
    }
}

fn to_sequenced(records: &[StreamRecord]) -> Vec<SequencedRecord> {
    records
        .iter()
        .map(|record| SequencedRecord {
            seq: record.offset,
            record: PicoRecord {
                timestamp: record.record.timestamp_ms,
                key: record.record.key.clone(),
                headers: record.record.headers.clone(),
                body: record.record.value.clone(),
            },
        })
        .collect()
}

fn respond(status: u16, next: Option<&OffsetToken>, closed: bool) -> Response {
    let mut response = base_response(status);
    set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-store");
    if let Some(next) = next {
        set_header(&mut response, H_NEXT_SEQ, &next.record_offset().to_string());
    }
    if closed {
        set_header(&mut response, H_CLOSED, "true");
    }
    response
}

pub(crate) fn error(
    status: u16,
    code: &str,
    message: &str,
    next: Option<&OffsetToken>,
) -> Response {
    let mut response = base_response(status);
    set_header(&mut response, header::CONTENT_TYPE.as_str(), CT_JSON);
    set_header(&mut response, header::CACHE_CONTROL.as_str(), "no-store");
    let next_seq = next.map(|next| next.record_offset());
    if let Some(next_seq) = next_seq {
        set_header(&mut response, H_NEXT_SEQ, &next_seq.to_string());
    }
    let body = ErrorBody {
        code: code.to_owned(),
        message: Some(message.to_owned()).filter(|m| !m.is_empty()),
        next_seq,
    };
    *response.body_mut() = Body::from(body.encode());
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
}
