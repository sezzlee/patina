use std::{io, marker::PhantomData};

use futures_util::{SinkExt, StreamExt};
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::{Instant, timeout_at};
use tokio_util::{
    bytes::{Buf, BufMut, BytesMut},
    codec::{Decoder, Encoder, FramedRead, FramedWrite},
};

use crate::{Frame, LeaseIdentity, MAX_FRAME_BYTES};

#[derive(Debug, Error)]
pub enum WireError {
    #[error("transport I/O failed")]
    Io(#[from] io::Error),
    #[error("empty frame")]
    EmptyFrame,
    #[error("frame exceeds the size limit")]
    FrameSize,
    #[error("peer disconnected within a frame")]
    IncompleteFrame,
    #[error("invalid frame JSON")]
    Json,
    #[error("unsupported protocol version")]
    Version,
    #[error("wrong lease identity")]
    Lease,
    #[error("failed to authenticate the lease")]
    Authentication,
    #[error("unexpected message for the session state")]
    State,
    #[error("invalid operation ID or sequence")]
    Sequence,
    #[error("invalid output chunk size")]
    ChunkSize,
    #[error("operation output exceeds its budget")]
    OutputBudget,
    #[error("protocol timeout")]
    Timeout,
    #[error("peer disconnected")]
    Disconnected,
}

pub struct FrameCodec<M>(PhantomData<fn() -> M>);

impl<M> Default for FrameCodec<M> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<M: DeserializeOwned> Decoder for FrameCodec<M> {
    type Item = Frame<M>;
    type Error = WireError;

    fn decode(&mut self, buffer: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let Some(mut header) = buffer.get(..4) else {
            return Ok(None);
        };
        let length = header.get_u32() as usize;
        frame_length(length)?;
        let Some(body) = buffer.get(4..4 + length) else {
            return Ok(None);
        };
        let frame: Frame<M> = serde_json::from_slice(body).map_err(|_| WireError::Json)?;
        frame.check_version()?;
        buffer.advance(4 + length);
        Ok(Some(frame))
    }

    fn decode_eof(&mut self, buffer: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match self.decode(buffer)? {
            None if !buffer.is_empty() => Err(WireError::IncompleteFrame),
            frame => Ok(frame),
        }
    }
}

impl<M: Serialize> Encoder<Frame<M>> for FrameCodec<M> {
    type Error = WireError;

    fn encode(&mut self, frame: Frame<M>, buffer: &mut BytesMut) -> Result<(), Self::Error> {
        let body = serde_json::to_vec(&frame).map_err(|_| WireError::Json)?;
        let length = frame_length(body.len())?;
        buffer.reserve(4 + body.len());
        buffer.put_u32(length);
        buffer.extend_from_slice(&body);
        Ok(())
    }
}

fn frame_length(length: usize) -> Result<u32, WireError> {
    match length {
        0 => Err(WireError::EmptyFrame),
        1..=MAX_FRAME_BYTES => u32::try_from(length).map_err(|_| WireError::FrameSize),
        _ => Err(WireError::FrameSize),
    }
}

pub async fn receive<R: AsyncRead + Unpin, M: DeserializeOwned>(
    reader: &mut FramedRead<R, FrameCodec<M>>,
    lease: LeaseIdentity,
    deadline: Instant,
) -> Result<M, WireError> {
    if Instant::now() >= deadline {
        return Err(WireError::Timeout);
    }
    timeout_at(deadline, reader.next())
        .await
        .map_err(|_| WireError::Timeout)?
        .ok_or(WireError::Disconnected)?
        .map_err(hang_up)?
        .into_message(lease)
}

/// A peer that closes while we read or write surfaces as an I/O error whose kind depends on
/// timing and platform (Linux reports a write into a closed socket as a broken pipe); it is
/// still the peer going away.
fn hang_up(error: WireError) -> WireError {
    match error {
        WireError::Io(error)
            if matches!(
                error.kind(),
                io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::UnexpectedEof
            ) =>
        {
            WireError::Disconnected
        }
        error => error,
    }
}

pub async fn send<W: AsyncWrite + Unpin, M: Serialize>(
    writer: &mut FramedWrite<W, FrameCodec<M>>,
    lease: LeaseIdentity,
    message: M,
    deadline: Instant,
) -> Result<(), WireError> {
    if Instant::now() >= deadline {
        return Err(WireError::Timeout);
    }
    timeout_at(deadline, writer.send(Frame::new(lease, message)))
        .await
        .map_err(|_| WireError::Timeout)?
        .map_err(hang_up)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ServerMessage;
    use tokio::net::UnixStream;

    #[tokio::test]
    async fn writing_to_a_closed_peer_is_a_disconnect() {
        let (local, remote) = UnixStream::pair().expect("socket pair");
        drop(remote);
        let mut writer = FramedWrite::new(local, FrameCodec::<ServerMessage>::default());
        let deadline = Instant::now() + std::time::Duration::from_secs(1);
        let lease = LeaseIdentity {
            launcher_incarnation: uuid::Uuid::from_u128(1),
            lease_id: uuid::Uuid::from_u128(2),
            application_id: uuid::Uuid::from_u128(3),
            run_id: uuid::Uuid::from_u128(4),
            fence: 1,
        };
        let mut result = Ok(());
        for _ in 0..4 {
            result = send(&mut writer, lease, ServerMessage::Heartbeat, deadline).await;
            if result.is_err() {
                break;
            }
        }
        assert!(matches!(result, Err(WireError::Disconnected)), "{result:?}");
    }
}
