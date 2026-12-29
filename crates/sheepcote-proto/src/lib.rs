//! Pure zero-I/O protocol crate for `sheepcote`.
//!
//! Defines:
//! - Strict JSON-RPC 2.0 envelopes, `params._meta`, and open `ErrorKind`
//! - `herdr-core`-compatible 9-byte binary `FrameCodec`
//! - All 8 OpenRPC kernel namespaces (`system`, `terminal`, `filesystem`, `store`,
//!   `agent`, `inbox`, `events`, `machine`)
//! - OpenRPC 1.x document generator (`rpc.discover` / `schema/current/`)

pub mod frame;
#[cfg(feature = "herdr")]
pub mod herdr;
pub mod methods;
pub mod openrpc;
pub mod rpc;

pub use frame::{
    ClosePayload, FactsPayload, FocusState, Frame, FrameCodec, FrameError, FrameKind,
    DECODE_RESERVE_CAP, DEFAULT_STREAM_CHUNK_LEN, FRAME_HEADER_LEN, INITIAL_CHANNEL_CREDIT,
    MAX_CH0_FRAME_LEN, MAX_STREAM_FRAME_LEN,
};
pub use openrpc::{
    bundle_split_openrpc_documents, generate_namespace_openrpc_document, generate_openrpc_document,
    generate_split_openrpc_documents, schema_is_backward_compatible, MethodDescriptor,
    OPENRPC_NAMESPACES,
};
pub use rpc::{
    canonical_params_bytes, ErrorKind, ExecErrorDetails, ExecErrorReason, ExecOutcome, RequestMeta,
    RpcError, RpcErrorData, RpcId, RpcMessage, RpcNotification, RpcRequest, RpcResponse,
    JSONRPC_VERSION,
};
