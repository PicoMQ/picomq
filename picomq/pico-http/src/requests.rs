use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, BodyDataStream, HttpBody};
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use futures::StreamExt;
use hyper::body::{Frame, SizeHint};
use picomq_auth::{Audience, Authorizer};
use picomq_server::{RequestMemory, Reservation};

const MAX_WAIT: Duration = Duration::from_secs(1);
const BODY_IDLE: Duration = Duration::from_secs(30);
const RETRY_AFTER_SECONDS: &str = "1";

#[derive(Clone)]
pub(crate) struct Requests {
    pub(crate) memory: Arc<RequestMemory>,
    pub(crate) max_request_size: usize,
    pub(crate) authorizer: Option<Arc<Authorizer>>,
    pub(crate) audience: Audience,
}

// A caller is authenticated before any memory is reserved for its body, so
// one without a credential cannot take what the others need. A body that
// says its length reserves it at once. One that does not reserves what
// arrives, as it arrives.
pub(crate) async fn reserve(
    State(requests): State<Requests>,
    request: Request,
    next: Next,
) -> Response {
    if request.body().is_end_stream() {
        return next.run(request).await;
    }
    if let Some(authorizer) = requests.authorizer.as_deref()
        && let Err(response) =
            crate::auth::authenticate(authorizer, requests.audience, request.headers()).await
    {
        return *response;
    }

    let declared = request.body().size_hint().upper();
    let reservation = match declared.and_then(|bytes| usize::try_from(bytes).ok()) {
        Some(bytes) => {
            let bytes = bytes.min(requests.max_request_size);
            match requests.memory.reserve_within(bytes, MAX_WAIT).await {
                Some(reservation) => reservation,
                None => return refused(),
            }
        }
        None => Reservation::default(),
    };

    let arriving = Arriving {
        frames: None,
        memory: requests.memory,
        reservation: Arc::new(reservation),
        declared: declared.is_some(),
        refused: Arc::new(AtomicBool::new(false)),
    };
    let (reservation, refused) = (arriving.reservation.clone(), arriving.refused.clone());
    let response = next.run(request.map(|body| arriving.body(body))).await;
    drop(reservation);

    match refused.load(Ordering::Acquire) {
        true => self::refused(),
        false => response,
    }
}

/// A request body on its way in. Its bytes are reserved for as long as the
/// request is served, so a peer that stops sending must not hold them: each
/// frame has `BODY_IDLE` to arrive.
struct Arriving {
    frames: Option<BodyDataStream>,
    memory: Arc<RequestMemory>,
    reservation: Arc<Reservation>,
    declared: bool,
    refused: Arc<AtomicBool>,
}

impl Arriving {
    fn body(mut self, body: Body) -> Body {
        self.frames = Some(body.into_data_stream());
        Body::from_stream(futures::stream::try_unfold(self, Self::next))
    }

    async fn next(mut self) -> io::Result<Option<(axum::body::Bytes, Self)>> {
        let frames = self.frames.as_mut().expect("set before the first frame");
        let frame = match tokio::time::timeout(BODY_IDLE, frames.next()).await {
            Err(_) => return Err(io::Error::from(io::ErrorKind::TimedOut)),
            Ok(None) => return Ok(None),
            Ok(Some(frame)) => frame.map_err(io::Error::other)?,
        };

        let room = self.declared
            || self
                .memory
                .extend(&self.reservation, frame.len(), MAX_WAIT)
                .await;
        if !room {
            self.refused.store(true, Ordering::Release);
            return Err(io::Error::from(io::ErrorKind::OutOfMemory));
        }
        Ok(Some((frame, self)))
    }
}

// The records of a read are copied into its response only once the bytes
// are reserved, so reads that come at once cannot build more than the
// request memory holds. `None` when no room comes in time.
pub(crate) async fn reserve_response(memory: &RequestMemory, bytes: usize) -> Option<Reservation> {
    if bytes == 0 {
        return Some(Reservation::default());
    }
    let bytes = bytes.min(memory.response_limit());

    memory.reserve_within(bytes, MAX_WAIT).await
}

/// Keeps `attached` until the connection has taken all of the response's
/// body: a reservation of its bytes, or the mark that a request is in flight.
pub(crate) fn attach<T: Send + Sync + 'static>(response: &mut Response, attached: T) {
    let body = std::mem::take(response.body_mut());

    *response.body_mut() = Body::new(ResponseBody {
        body,
        _attached: attached,
    });
}

struct ResponseBody<T> {
    body: Body,
    _attached: T,
}

impl<T> Unpin for ResponseBody<T> {}

impl<T> HttpBody for ResponseBody<T> {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

pub(crate) fn refused() -> Response {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(header::RETRY_AFTER, RETRY_AFTER_SECONDS)
        .header(header::CACHE_CONTROL, "no-store")
        .header("X-Error", "request memory is full")
        .body(Body::empty())
        .expect("static response")
}
