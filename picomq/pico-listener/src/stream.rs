use std::future::Future;
use std::io::{ErrorKind, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use picomq_metrics::GaugeGuard;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::Sleep;
use tokio_rustls::server::TlsStream;

use crate::connections::Connection;

pub struct Stream {
    io: Io,
    open: GaugeGuard,
    connection: Option<Arc<Connection>>,
    stall: Option<Stall>,
}

/// How long a write may wait on the peer before it fails. `waiting` is set
/// only while a write is waiting, so a connection with nothing to write
/// never times out.
struct Stall {
    limit: Duration,
    waiting: Option<Pin<Box<Sleep>>>,
}

impl Stall {
    fn check<T>(
        stall: &mut Option<Stall>,
        cx: &mut Context<'_>,
        written: Poll<std::io::Result<T>>,
    ) -> Poll<std::io::Result<T>> {
        let Some(stall) = stall else {
            return written;
        };
        if written.is_ready() {
            stall.waiting = None;
            return written;
        }

        let limit = stall.limit;
        let waiting = stall
            .waiting
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        match waiting.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(ErrorKind::TimedOut.into())),
            Poll::Pending => Poll::Pending,
        }
    }
}

enum Io {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

pub struct Reader {
    io: ReadIo,
    _open: Arc<GaugeGuard>,
    _connection: Option<Arc<Connection>>,
}

enum ReadIo {
    Plain(OwnedReadHalf),
    Tls(ReadHalf<Box<TlsStream<TcpStream>>>),
}

pub struct Writer {
    io: WriteIo,
    _open: Arc<GaugeGuard>,
    _connection: Option<Arc<Connection>>,
}

enum WriteIo {
    Plain(OwnedWriteHalf),
    Tls(WriteHalf<Box<TlsStream<TcpStream>>>),
}

impl Stream {
    pub(crate) fn plain(
        socket: TcpStream,
        open: GaugeGuard,
        connection: Option<Arc<Connection>>,
    ) -> Self {
        Self {
            io: Io::Plain(socket),
            open,
            connection,
            stall: None,
        }
    }

    pub(crate) fn tls(
        stream: TlsStream<TcpStream>,
        open: GaugeGuard,
        connection: Option<Arc<Connection>>,
    ) -> Self {
        Self {
            io: Io::Tls(Box::new(stream)),
            open,
            connection,
            stall: None,
        }
    }

    /// Fails a write that has waited on the peer for `limit`, so a peer
    /// that stops reading loses its connection. The halves of a split
    /// stream do not keep it.
    pub fn with_stall_timeout(mut self, limit: Duration) -> Self {
        self.stall = Some(Stall {
            limit,
            waiting: None,
        });
        self
    }

    pub fn connection(&self) -> Option<Arc<Connection>> {
        self.connection.clone()
    }

    pub fn is_tls(&self) -> bool {
        matches!(self.io, Io::Tls(_))
    }

    pub fn into_split(self) -> (Reader, Writer) {
        let open = Arc::new(self.open);
        let (read, write) = match self.io {
            Io::Plain(socket) => {
                let (read, write) = socket.into_split();
                (ReadIo::Plain(read), WriteIo::Plain(write))
            }
            Io::Tls(stream) => {
                let (read, write) = tokio::io::split(stream);
                (ReadIo::Tls(read), WriteIo::Tls(write))
            }
        };

        (
            Reader {
                io: read,
                _open: open.clone(),
                _connection: self.connection.clone(),
            },
            Writer {
                io: write,
                _open: open,
                _connection: self.connection,
            },
        )
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(socket) => Pin::new(socket).poll_read(cx, buf),
            Io::Tls(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let stream = self.get_mut();
        let written = match &mut stream.io {
            Io::Plain(socket) => Pin::new(socket).poll_write(cx, buf),
            Io::Tls(stream) => Pin::new(stream).poll_write(cx, buf),
        };

        Stall::check(&mut stream.stall, cx, written)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let stream = self.get_mut();
        let written = match &mut stream.io {
            Io::Plain(socket) => Pin::new(socket).poll_write_vectored(cx, bufs),
            Io::Tls(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
        };

        Stall::check(&mut stream.stall, cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        match &self.io {
            Io::Plain(socket) => socket.is_write_vectored(),
            Io::Tls(stream) => stream.is_write_vectored(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let stream = self.get_mut();
        let flushed = match &mut stream.io {
            Io::Plain(socket) => Pin::new(socket).poll_flush(cx),
            Io::Tls(stream) => Pin::new(stream).poll_flush(cx),
        };

        Stall::check(&mut stream.stall, cx, flushed)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(socket) => Pin::new(socket).poll_shutdown(cx),
            Io::Tls(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

impl AsyncRead for Reader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().io {
            ReadIo::Plain(read) => Pin::new(read).poll_read(cx, buf),
            ReadIo::Tls(read) => Pin::new(read).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Writer {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match &mut self.get_mut().io {
            WriteIo::Plain(write) => Pin::new(write).poll_write(cx, buf),
            WriteIo::Tls(write) => Pin::new(write).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().io {
            WriteIo::Plain(write) => Pin::new(write).poll_flush(cx),
            WriteIo::Tls(write) => Pin::new(write).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().io {
            WriteIo::Plain(write) => Pin::new(write).poll_shutdown(cx),
            WriteIo::Tls(write) => Pin::new(write).poll_shutdown(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use picomq_metrics::ListenerKind;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    async fn connected() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap());
        let (client, accepted) = tokio::join!(client, listener.accept());

        (client.unwrap(), accepted.unwrap().0)
    }

    #[tokio::test]
    async fn a_write_to_a_peer_that_stopped_reading_fails_after_the_stall_timeout() {
        let (client, accepted) = connected().await;
        let open = picomq_metrics::connection(ListenerKind::Stream);
        let mut stream =
            Stream::plain(accepted, open, None).with_stall_timeout(Duration::from_millis(200));

        let chunk = vec![0u8; 1 << 20];
        let written = async {
            loop {
                stream.write_all(&chunk).await?;
            }
        };
        let failed: std::io::Result<()> = tokio::time::timeout(Duration::from_secs(10), written)
            .await
            .expect("the write never failed");

        assert_eq!(failed.unwrap_err().kind(), ErrorKind::TimedOut);
        drop(client);
    }

    #[tokio::test]
    async fn a_stream_with_nothing_to_write_does_not_time_out() {
        let (mut client, accepted) = connected().await;
        let open = picomq_metrics::connection(ListenerKind::Stream);
        let mut stream =
            Stream::plain(accepted, open, None).with_stall_timeout(Duration::from_millis(50));

        tokio::time::sleep(Duration::from_millis(200)).await;
        stream.write_all(b"late").await.unwrap();

        let mut read = [0u8; 4];
        tokio::io::AsyncReadExt::read_exact(&mut client, &mut read)
            .await
            .unwrap();
        assert_eq!(&read, b"late");
    }
}
