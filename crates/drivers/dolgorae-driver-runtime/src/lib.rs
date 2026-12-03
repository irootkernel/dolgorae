//! Shared provider-neutral driver runtime for Dolgorae v2.
//!
//! Hosts reusable mechanics shared across Tier-1 structured CLI drivers:
//! - [`env`]: Child process environment hygiene (API-key denylist, `AQUARIUM_CONTEXT`, `DOLGORAE_*`).
//! - [`framing`]: Bounded NDJSON line reader and writer primitives.
//! - [`rpc`]: Monotonic JSON-RPC ID allocation, response correlation, tolerant JSON-RPC parsing, and JSON field helpers.
//! - [`process`]: `PGID` process-group supervision, `RecordedExitProof`, stderr tailing, and single shared reaper thread.
//! - [`probe`]: Binary resolution (`PATH` / env overrides) and version probing.

#[cfg(feature = "test-support")]
pub mod conformance;
pub mod env;
pub mod framing;
pub mod probe;
pub mod process;
pub mod rpc;

pub use env::{ChildEnvPolicy, DENIED_API_KEY_ENV_VARS, is_denied_api_key_env, split_resume_spec};
pub use framing::{DEFAULT_MAX_LINE_BYTES, NdjsonReader, NdjsonWriter, SharedNdjsonWriter};
pub use probe::{ProbeResult, locate_binary_in_path, probe_binary, probe_version, resolve_binary};
pub use process::{
    ChildStdio, DEFAULT_DROP_GRACE, LeaderExitStatus, PgidEmptyStatus, RecordedExitProof,
    StderrTail, SupervisedProcess, join_or_abort_tasks, spawn_process_group,
};
pub use rpc::{
    JsonRpcFrame, PendingRpc, RpcCorrelator, json_bool, json_str, json_str_owned, json_u64,
    parse_jsonrpc_line, rpc_id_key,
};
