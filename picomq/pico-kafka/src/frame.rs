use std::future::Future;
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::KafkaError;

const FRAME_HEADER_LEN: usize = 4;

pub async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin),
    max_bytes: usize,
    stall_timeout: Duration,
) -> Result<BytesMut, KafkaError> {
    let size = read_frame_size(reader, max_bytes).await?;
    read_frame_body(reader, size, stall_timeout).await
}

pub async fn read_frame_size(
    reader: &mut (impl AsyncRead + Unpin),
    max_bytes: usize,
) -> Result<usize, KafkaError> {
    let mut header = [0u8; FRAME_HEADER_LEN];
    reader.read_exact(&mut header).await?;
    let size = i32::from_be_bytes(header);
    if size < 0 {
        return Err(KafkaError::InvalidFrameSize(size));
    }
    let size = size as usize;
    if size > max_bytes {
        return Err(KafkaError::FrameTooLarge {
            size,
            max: max_bytes,
        });
    }
    Ok(size)
}

pub async fn read_frame_body(
    reader: &mut (impl AsyncRead + Unpin),
    size: usize,
    stall_timeout: Duration,
) -> Result<BytesMut, KafkaError> {
    let mut body = BytesMut::zeroed(size);
    let mut read = 0;
    while read < size {
        match timed(stall_timeout, reader.read(&mut body[read..])).await? {
            0 => return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into()),
            count => read += count,
        }
    }
    Ok(body)
}

pub async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    body: &[u8],
    stall_timeout: Duration,
) -> Result<(), KafkaError> {
    let size = i32::try_from(body.len()).map_err(|_| KafkaError::InvalidFrameSize(-1))?;
    timed(stall_timeout, writer.write_all(&size.to_be_bytes())).await?;

    let mut written = 0;
    while written < body.len() {
        match timed(stall_timeout, writer.write(&body[written..])).await? {
            0 => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into()),
            count => written += count,
        }
    }
    timed(stall_timeout, writer.flush()).await
}

// A frame's bytes are reserved for as long as it is on its way. A peer that
// stops sending or stops reading must not hold them, so each step of the
// transfer has `stall_timeout` to make progress.
async fn timed<T>(
    stall_timeout: Duration,
    step: impl Future<Output = std::io::Result<T>>,
) -> Result<T, KafkaError> {
    match tokio::time::timeout(stall_timeout, step).await {
        Ok(done) => Ok(done?),
        Err(_) => Err(KafkaError::Stalled(stall_timeout)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    const IDLE: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn round_trip_frame() {
        let (mut client, mut server) = duplex(64);
        let payload = b"hello";
        tokio::spawn(async move {
            write_frame(&mut client, payload, IDLE).await.unwrap();
        });
        let read = read_frame(&mut server, 1024, IDLE).await.unwrap();
        assert_eq!(&read[..], payload);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_stops_arriving_fails_once_the_stall_timeout_is_over() {
        let (mut client, mut server) = duplex(64);
        client.write_all(&100i32.to_be_bytes()).await.unwrap();
        client.write_all(&[7u8; 40]).await.unwrap();

        let size = read_frame_size(&mut server, 1024).await.unwrap();
        let read = read_frame_body(&mut server, size, IDLE).await;

        assert!(matches!(read, Err(KafkaError::Stalled(IDLE))));
    }

    #[tokio::test(start_paused = true)]
    async fn a_frame_nobody_reads_fails_once_the_stall_timeout_is_over() {
        let (mut client, _server) = duplex(64);

        let written = write_frame(&mut client, &[7u8; 1024], IDLE).await;

        assert!(matches!(written, Err(KafkaError::Stalled(IDLE))));
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_body_that_keeps_arriving_is_read_whole() {
        let (mut client, mut server) = duplex(64);
        tokio::spawn(async move {
            client.write_all(&12i32.to_be_bytes()).await.unwrap();
            for _ in 0..3 {
                tokio::time::sleep(IDLE - Duration::from_secs(1)).await;
                client.write_all(&[7u8; 4]).await.unwrap();
            }
        });

        let read = read_frame(&mut server, 1024, IDLE).await.unwrap();

        assert_eq!(&read[..], &[7u8; 12]);
    }
}
