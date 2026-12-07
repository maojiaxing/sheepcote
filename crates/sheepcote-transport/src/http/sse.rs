//! HTTP SSE `/v1/events` endpoint (`?scopes=terminal,inbox`, `Last-Event-ID: <epoch_id>:<seq>`,
//! 15-second keepalive comments).

use crate::http::server::{authenticate_http, ClientCertFingerprint, HttpAppState};
use axum::extract::{Extension, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures::stream::Stream;
use serde::Deserialize;
use sheepcote_proto::methods::{EventCursor, EventScope};
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Deserialize)]
pub struct EventsQuery {
    #[serde(default)]
    pub scopes: Option<String>,
}

pub async fn handle_sse_events(
    State(state): State<HttpAppState>,
    Extension(client_cert): Extension<ClientCertFingerprint>,
    headers: HeaderMap,
    Query(query): Query<EventsQuery>,
) -> Response {
    let principal = match authenticate_http(&state, &headers, &client_cert).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };

    let cursor = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(EventCursor::parse_sse_id);

    let scopes: Vec<EventScope> = match query.scopes {
        Some(ref raw) if !raw.trim().is_empty() => raw
            .split(',')
            .filter_map(EventScope::from_str_opt)
            .collect(),
        _ => EventScope::ALL.to_vec(),
    };

    let rx = match state
        .events
        .subscribe_events(&principal, cursor, scopes)
        .await
    {
        Ok(rx) => rx,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
        }
    };

    let stream = ReceiverSseStream { rx };
    Sse::new(stream)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keepalive"),
        )
        .into_response()
}

struct ReceiverSseStream {
    rx: mpsc::Receiver<sheepcote_proto::methods::EventEnvelope>,
}

impl Stream for ReceiverSseStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(env)) => {
                let id = EventCursor {
                    epoch_id: env.epoch_id.clone(),
                    seq: env.seq,
                }
                .to_sse_id();
                let data = serde_json::to_string(&env).unwrap_or_else(|_| "{}".to_string());
                Poll::Ready(Some(Ok(Event::default().id(id).data(data))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
