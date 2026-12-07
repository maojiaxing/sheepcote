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
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Decoder, Encoder};

// ---- Server-side Axum WebSocket Transport ----

pub struct AxumWsTransport {
    kind: TransportKind,
    ws: axum::extract::ws::WebSocket,
}

impl AxumWsTransport {
    pub fn new(kind: TransportKind, ws: axum::extract::ws::WebSocket) -> Self {
        Self { kind, ws }
    }
}

impl SessionTransport for AxumWsTransport {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (sink, stream) = self.ws.split();
        (
            Box::new(AxumWsReader {
                stream,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
                queued: VecDeque::new(),
                eof: false,
            }),
            Box::new(AxumWsWriter {
                sink,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
            }),
        )
    }
}

struct AxumWsReader {
    stream: SplitStream<axum::extract::ws::WebSocket>,
    codec: FrameCodec,
    buf: BytesMut,
    queued: VecDeque<Frame>,
    eof: bool,
}

#[async_trait]
impl FrameReader for AxumWsReader {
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

struct AxumWsWriter {
    sink: SplitSink<axum::extract::ws::WebSocket, axum::extract::ws::Message>,
    codec: FrameCodec,
    buf: BytesMut,
}

#[async_trait]
impl FrameWriter for AxumWsWriter {
    async fn write_frame(&mut self, frame: Frame) -> Result<()> {
        self.buf.clear();
        self.codec.encode(frame, &mut self.buf)?;
        let bytes = self.buf.split().freeze();
        self.sink
            .send(axum::extract::ws::Message::Binary(bytes))
            .await
            .map_err(|e| anyhow!("axum ws send failed: {e}"))
    }

    async fn flush(&mut self) -> Result<()> {
        self.sink
            .flush()
            .await
            .map_err(|e| anyhow!("axum ws flush failed: {e}"))
    }
}

// ---- Client-side Tokio-Tungstenite WebSocket Transport ----

pub struct TungsteniteWsTransport<S> {
    kind: TransportKind,
    ws: tokio_tungstenite::WebSocketStream<S>,
}

impl<S> TungsteniteWsTransport<S> {
    pub fn new(kind: TransportKind, ws: tokio_tungstenite::WebSocketStream<S>) -> Self {
        Self { kind, ws }
    }
}

impl<S> SessionTransport for TungsteniteWsTransport<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (sink, stream) = self.ws.split();
        (
            Box::new(TungsteniteWsReader {
                stream,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
                queued: VecDeque::new(),
                eof: false,
            }),
            Box::new(TungsteniteWsWriter {
                sink,
                codec: FrameCodec::new(),
                buf: BytesMut::with_capacity(64 * 1024),
            }),
        )
    }
}

struct TungsteniteWsReader<S> {
    stream: SplitStream<tokio_tungstenite::WebSocketStream<S>>,
    codec: FrameCodec,
    buf: BytesMut,
    queued: VecDeque<Frame>,
    eof: bool,
}

#[async_trait]
impl<S> FrameReader for TungsteniteWsReader<S>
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

struct TungsteniteWsWriter<S> {
    sink: SplitSink<tokio_tungstenite::WebSocketStream<S>, tokio_tungstenite::tungstenite::Message>,
    codec: FrameCodec,
    buf: BytesMut,
}

#[async_trait]
impl<S> FrameWriter for TungsteniteWsWriter<S>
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
