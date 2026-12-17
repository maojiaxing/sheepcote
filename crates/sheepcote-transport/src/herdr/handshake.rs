//! Plain NDJSON loop and lossless `hello { framed: true }` -> `HerdrFramedTransport` upgrade.

use crate::herdr::adapter::{
    translate_request_with_shell_and_addresses, translate_response_with_addresses, PendingRpcKind,
    TranslatedRequest,
};
use crate::herdr::errors::invalid_state_response;
use crate::herdr::{HerdrConfig, HerdrFramedTransport};
use anyhow::Result;
use bytes::BytesMut;
use sheepcote_core::local_transport::PrefixedStream;
use sheepcote_core::ports::{CallContext, RpcDispatcher, SessionAcceptor, TransportKind};
use sheepcote_proto::frame::MAX_CH0_FRAME_LEN;
use sheepcote_proto::rpc::{ErrorKind, RpcError, RpcMessage};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Handles a single accepted `herdr-core` client connection.
///
/// Starts in Plain newline-delimited JSON-RPC 2.0 mode; upon a successful
/// `hello { framed: true }` (or `FeatureFlag::FramedBinary`), flushes the JSON line
/// response and losslessly hands remaining buffered bytes + stream as
/// `HerdrFramedTransport` to `SessionAcceptor`.
pub async fn handle_herdr_connection<S>(
    mut stream: S,
    cfg: HerdrConfig,
    dispatcher: Arc<dyn RpcDispatcher>,
    acceptor: Arc<dyn SessionAcceptor>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut buf = BytesMut::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    loop {
        if let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
            let line = buf.split_to(nl_pos + 1);
            let trimmed = line.as_ref().trim_ascii();
            if trimmed.is_empty() {
                continue;
            }

            let msg = match RpcMessage::parse_slice(trimmed) {
                Ok(m) => m,
                Err(err) => {
                    let resp = crate::herdr::errors::error_response_value(None, &err);
                    write_ndjson(&mut stream, &resp).await?;
                    continue;
                }
            };

            match msg {
                RpcMessage::Request(req) => {
                    match translate_request_with_shell_and_addresses(
                        req,
                        false,
                        cfg.default_shell.as_deref(),
                        &cfg.terminal_addresses,
                    ) {
                        TranslatedRequest::LocalResponse(val) => {
                            write_ndjson(&mut stream, &val).await?;
                        }
                        TranslatedRequest::UploadAction(_) => {
                            // Should never occur when is_framed=false, guard defensively
                            let resp = invalid_state_response(
                                &sheepcote_proto::rpc::RpcId::Number(0),
                                "upload requires framed mode",
                                "send hello with {\"framed\": true} first",
                            );
                            write_ndjson(&mut stream, &resp).await?;
                        }
                        TranslatedRequest::Forward { req: fwd, kind } => {
                            let wants_framed =
                                matches!(kind, PendingRpcKind::Hello { framed: true });
                            let mut ctx = CallContext::new(
                                cfg.local_principal.clone(),
                                TransportKind::Local,
                                0,
                            );
                            ctx.is_framed = false;

                            let cloud_resp = dispatcher.dispatch(&ctx, fwd).await;
                            let ok = cloud_resp.error.is_none();
                            let out_val = translate_response_with_addresses(
                                cloud_resp,
                                kind,
                                None,
                                &cfg.core_id,
                                &cfg.core_name,
                                Some(&cfg.terminal_addresses),
                            );
                            write_ndjson(&mut stream, &out_val).await?;

                            if wants_framed && ok {
                                let prefixed = PrefixedStream::new(buf, stream);
                                let transport = Box::new(HerdrFramedTransport::with_context(
                                    prefixed,
                                    cfg.clone(),
                                    Some(Arc::clone(&dispatcher)),
                                ));
                                acceptor
                                    .accept_session(cfg.local_principal, transport)
                                    .await;
                                return Ok(());
                            }
                        }
                    }
                }
                RpcMessage::Notification(_) => {
                    // Ignore notifications before framing upgrade
                }
                RpcMessage::Response(_) => {
                    let err = RpcError::from_kind(
                        ErrorKind::InvalidParams,
                        "unexpected response on herdr Plain listener",
                    );
                    let resp = crate::herdr::errors::error_response_value(None, &err);
                    write_ndjson(&mut stream, &resp).await?;
                }
            }
            continue;
        }

        if buf.len() > MAX_CH0_FRAME_LEN {
            return Err(anyhow::anyhow!(
                "herdr Plain NDJSON line exceeded 2 MiB limit"
            ));
        }

        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

async fn write_ndjson<W: AsyncWrite + Unpin>(
    stream: &mut W,
    val: &serde_json::Value,
) -> Result<()> {
    let mut out = serde_json::to_vec(val)?;
    out.push(b'\n');
    stream.write_all(&out).await?;
    stream.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::herdr::codec::herdr_wire_codec;
    use async_trait::async_trait;
    use serde_json::json;
    use sheepcote_core::ports::{PrincipalRecord, SessionTransport};
    use sheepcote_proto::frame::Frame;
    use sheepcote_proto::rpc::RpcResponse;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::sync::Mutex;
    use tokio_util::codec::Encoder;

    struct EchoDispatcher;

    #[async_trait]
    impl RpcDispatcher for EchoDispatcher {
        async fn dispatch(
            &self,
            _ctx: &CallContext,
            req: sheepcote_proto::rpc::RpcRequest,
        ) -> RpcResponse {
            if req.method == "system.hello" {
                RpcResponse::ok(
                    req.id,
                    json!({
                        "server_version": "0.1.0",
                        "protocol_generation": 1,
                        "features": ["framed_binary"],
                        "epoch_id": "ep_test"
                    }),
                )
            } else {
                RpcResponse::ok(req.id, json!({ "ok": true }))
            }
        }
    }

    struct CaptureAcceptor {
        first_frame: Arc<Mutex<Option<Frame>>>,
    }

    #[async_trait]
    impl SessionAcceptor for CaptureAcceptor {
        async fn accept_session(
            &self,
            _principal: PrincipalRecord,
            transport: Box<dyn SessionTransport>,
        ) {
            let (mut reader, _writer) = transport.into_split();
            if let Ok(Some(f)) = reader.next_frame().await {
                *self.first_frame.lock().await = Some(f);
            }
        }
    }

    #[tokio::test]
    async fn pipelined_hello_and_first_framed_packet_loses_zero_bytes() {
        let (client_end, server_end) = tokio::io::duplex(64 * 1024);
        let captured = Arc::new(Mutex::new(None));
        let acceptor = Arc::new(CaptureAcceptor {
            first_frame: Arc::clone(&captured),
        });
        let dispatcher = Arc::new(EchoDispatcher);

        let server_task = tokio::spawn(handle_herdr_connection(
            server_end,
            HerdrConfig::default(),
            dispatcher,
            acceptor,
        ));

        // Write hello NDJSON AND the first 9-byte binary frame in a single write (sticky packet)
        let mut combined = BytesMut::from(
            &br#"{"jsonrpc":"2.0","id":1,"method":"hello","params":{"framed":true}}"#[..],
        );
        combined.extend_from_slice(b"\n");
        let mut codec = herdr_wire_codec();
        let first = Frame::data(1, b"pipelined-pty-bytes".as_slice());
        codec.encode(first.clone(), &mut combined).unwrap();

        let (r, mut w) = tokio::io::split(client_end);
        w.write_all(&combined).await.unwrap();
        w.flush().await.unwrap();
        drop(w);

        let mut line = String::new();
        let mut br = BufReader::new(r);
        br.read_line(&mut line).await.unwrap();
        let resp: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(resp["id"], 1);
        assert_eq!(resp["result"]["framed"], true);

        server_task.await.unwrap().unwrap();
        assert_eq!(*captured.lock().await, Some(first));
    }
}
