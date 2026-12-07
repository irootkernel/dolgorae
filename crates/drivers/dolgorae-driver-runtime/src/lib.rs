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
pub mod constraints;
pub mod env;
pub mod framing;
pub mod probe;
pub mod process;
pub mod rpc;
pub mod session;

pub use constraints::{
    PrivateTempDir, build_turn_prompt_text, canonicalize_interaction_paths,
    canonicalize_longest_ancestor, changes_touch_any_root, create_private_temp_dir,
    enforce_config_isolation, enforce_constraint, enforce_required_auth, enforce_tool_surface,
    format_schema_guidance, parse_mcp_prefixed_name, partition_ambient_mcps, path_within_any_root,
    push_unique_path, push_unique_str, resolve_abs_cwd, validate_constraints, validate_read_roots,
    verify_attached_mcps_from_value, writable_roots_within_cwd,
};
pub use env::{ChildEnvPolicy, DENIED_API_KEY_ENV_VARS, is_denied_api_key_env, split_resume_spec};
pub use framing::{DEFAULT_MAX_LINE_BYTES, NdjsonReader, NdjsonWriter, SharedNdjsonWriter};
pub use probe::{
    ProbeResult, absolutize_relative_binary, binary_identity_for_path, binary_identity_setting,
    is_version_qualified, locate_binary_in_path, probe_binary, probe_binary_identity,
    probe_version, resolve_binary, sha256_file,
};
pub use process::{
    ChildStdio, DEFAULT_DROP_GRACE, LeaderExitStatus, PgidEmptyStatus, RecordedExitProof,
    StderrTail, SupervisedProcess, join_or_abort_tasks, spawn_process_group,
};
pub use rpc::{
    JsonRpcFrame, PendingRpc, RpcCorrelator, json_arr, json_bool, json_f64, json_i64, json_insert,
    json_opt_bool, json_put_opt, json_str, json_str_owned, json_str_vec, json_u64,
    parse_jsonrpc_line, read_jsonrpc_stream, rpc_id_key,
};
pub use session::{PendingInteractionEntry, PendingInteractionTable, TurnLifecycleState};
