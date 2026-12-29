//! Unified WebSocket <-> 9-byte `Frame` `SessionTransport` adapters for both
//! server (`axum::extract::ws::WebSocket`) and client (`tokio_tungstenite::WebSocketStream`).
//!
//! Enforces binary-only frames (rejecting text frames as protocol errors) and checks for
//! truncated trailing frames on close/EOF via `FrameCodec::decode_eof`.

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use bytes::BytesMut;
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use sheepcote_core::ports::{FrameReader, FrameWriter, SessionTransport, TransportKind};
use sheepcote_proto::frame::{Frame, FrameCodec};
use std::collections::VecDeque;
#[cfg(feature = "websocket-client")]
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Decoder, Encoder};

// ---- Server-side Axum WebSocket Transport ----

#[cfg(feature = "server")]
pub struct AxumWebSocketTransport {
    kind: TransportKind,
    websocket: axum::extract::ws::WebSocket,
}

#[cfg(feature = "server")]
impl AxumWebSocketTransport {
    pub fn new(kind: TransportKind, websocket: axum::extract::ws::WebSocket) -> Self {
        Self { kind, websocket }
    }
}

#[cfg(feature = "server")]
impl SessionTransport for AxumWebSocketTransport {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (sink, stream) = self.websocket.split();
        (
            Box::new(AxumWebSocketReader {
                stream,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
                queued: VecDeque::new(),
                eof: false,
            }),
            Box::new(AxumWebSocketWriter {
                sink,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
            }),
        )
    }
}

#[cfg(feature = "server")]
struct AxumWebSocketReader {
    stream: SplitStream<axum::extract::ws::WebSocket>,
    codec: FrameCodec,
    buf: BytesMut,
    queued: VecDeque<Frame>,
    eof: bool,
}

#[cfg(feature = "server")]
#[async_trait]
impl FrameReader for AxumWebSocketReader {
    async fn next_frame(&mut self) -> Result<Option<Frame>> {
        loop {
            if let Some(f) = self.queued.pop_front() {
                return Ok(Some(f));
            }
            if self.eof {
                return Ok(None);
            }
            match self.stream.next().await {
                Some(Ok(axum::extract::ws::Message::Binary(data))) => {
                    self.buf.extend_from_slice(&data);
                    while let Some(frame) = self.codec.decode(&mut self.buf)? {
                        self.queued.push_back(frame);
                    }
                }
                Some(Ok(axum::extract::ws::Message::Text(_))) => {
                    return Err(anyhow!(
                        "WebSocket protocol error: unexpected text frame on binary framed endpoint"
                    ));
                }
                Some(Ok(axum::extract::ws::Message::Ping(_)))
                | Some(Ok(axum::extract::ws::Message::Pong(_))) => {
                    // Handled automatically by axum/tungstenite protocol layer
                }
                Some(Ok(axum::extract::ws::Message::Close(_))) | None => {
                    self.eof = true;
                    if let Some(frame) = self.codec.decode_eof(&mut self.buf)? {
                        return Ok(Some(frame));
                    }
                    return Ok(None);
                }
                Some(Err(e)) => return Err(e.into()),
            }
        }
    }
}

#[cfg(feature = "server")]
struct AxumWebSocketWriter {
    sink: SplitSink<axum::extract::ws::WebSocket, axum::extract::ws::Message>,
    codec: FrameCodec,
    buf: BytesMut,
}

#[cfg(feature = "server")]
#[async_trait]
impl FrameWriter for AxumWebSocketWriter {
    async fn write_frame(&mut self, frame: Frame) -> Result<()> {
        self.buf.clear();
        self.codec.encode(frame, &mut self.buf)?;
        let bytes = self.buf.split().freeze();
        self.sink
            .send(axum::extract::ws::Message::Binary(bytes))
            .await
            .map_err(|e| anyhow!("axum websocket send failed: {e}"))
    }

    async fn flush(&mut self) -> Result<()> {
        self.sink
            .flush()
            .await
            .map_err(|e| anyhow!("axum websocket flush failed: {e}"))
    }
}

// ---- Client-side Tokio-Tungstenite WebSocket Transport ----

#[cfg(feature = "websocket-client")]
pub struct TungsteniteWebSocketTransport<S> {
    kind: TransportKind,
    pub(super) authenticated_cloud: bool,
    websocket: tokio_tungstenite::WebSocketStream<S>,
}

#[cfg(feature = "websocket-client")]
impl<S> TungsteniteWebSocketTransport<S> {
    pub fn new(kind: TransportKind, websocket: tokio_tungstenite::WebSocketStream<S>) -> Self {
        Self {
            kind,
            websocket,
            authenticated_cloud: false,
        }
    }
}

#[cfg(feature = "websocket-client")]
impl<S> SessionTransport for TungsteniteWebSocketTransport<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn authenticated_cloud(&self) -> bool {
        self.authenticated_cloud
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (sink, stream) = self.websocket.split();
        (
            Box::new(TungsteniteWebSocketReader {
                stream,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
                queued: VecDeque::new(),
                eof: false,
            }),
            Box::new(TungsteniteWebSocketWriter {
                sink,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
            }),
        )
    }
}

#[cfg(feature = "websocket-client")]
struct TungsteniteWebSocketReader<S> {
    stream: SplitStream<tokio_tungstenite::WebSocketStream<S>>,
    codec: FrameCodec,
    buf: BytesMut,
    queued: VecDeque<Frame>,
    eof: bool,
}

#[cfg(feature = "websocket-client")]
#[async_trait]
impl<S> FrameReader for TungsteniteWebSocketReader<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn next_frame(&mut self) -> Result<Option<Frame>> {
        use tokio_tungstenite::tungstenite::Message;
        loop {
            if let Some(f) = self.queued.pop_front() {
                return Ok(Some(f));
            }
            if self.eof {
                return Ok(None);
            }
            match self.stream.next().await {
                Some(Ok(Message::Binary(data))) => {
                    self.buf.extend_from_slice(&data);
                    while let Some(frame) = self.codec.decode(&mut self.buf)? {
                        self.queued.push_back(frame);
                    }
                }
                Some(Ok(Message::Text(_))) => {
                    return Err(anyhow!(
                        "WebSocket protocol error: unexpected text frame on binary framed endpoint"
                    ));
                }
                Some(Ok(Message::Ping(_)))
                | Some(Ok(Message::Pong(_)))
                | Some(Ok(Message::Frame(_))) => {}
                Some(Ok(Message::Close(_))) | None => {
                    self.eof = true;
                    if let Some(frame) = self.codec.decode_eof(&mut self.buf)? {
                        return Ok(Some(frame));
                    }
                    return Ok(None);
                }
                Some(Err(e)) => return Err(e.into()),
            }
        }
    }
}

#[cfg(feature = "websocket-client")]
struct TungsteniteWebSocketWriter<S> {
    sink: SplitSink<tokio_tungstenite::WebSocketStream<S>, tokio_tungstenite::tungstenite::Message>,
    codec: FrameCodec,
    buf: BytesMut,
}

#[cfg(feature = "websocket-client")]
#[async_trait]
impl<S> FrameWriter for TungsteniteWebSocketWriter<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn write_frame(&mut self, frame: Frame) -> Result<()> {
        use tokio_tungstenite::tungstenite::Message;
        self.buf.clear();
        self.codec.encode(frame, &mut self.buf)?;
        let bytes = self.buf.split().freeze();
        self.sink
            .send(Message::Binary(bytes))
            .await
            .map_err(|e| anyhow!("ws client send failed: {e}"))
    }

    async fn flush(&mut self) -> Result<()> {
        self.sink
            .flush()
            .await
            .map_err(|e| anyhow!("ws client flush failed: {e}"))
    }
}
