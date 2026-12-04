//! Shared enum conversions, pagination token codecs, and error mappers for `Store`.

use dolgorae_spi::{AccessMode, ApprovalPolicy, TurnTerminalStatus};

use crate::error::CoreError;
use crate::types::Cursor;

pub(super) fn format_page_token(cursor: u64) -> String {
    format!("tok:{cursor}")
}

pub(super) fn parse_page_token(token: Option<&str>) -> Result<u64, CoreError> {
    let Some(raw) = token else {
        return Ok(0);
    };
    let Some(digits) = raw.strip_prefix("tok:") else {
        return Err(CoreError::bad_request(format!(
            "invalid page_token '{raw}'"
        )));
    };
    Ok(Cursor::parse(digits)?.value())
}

pub(super) fn access_to_str(access: AccessMode) -> &'static str {
    match access {
        AccessMode::ReadOnly => "read_only",
        AccessMode::WorkspaceWrite => "workspace_write",
    }
}

pub(super) fn parse_access(s: &str) -> Result<AccessMode, CoreError> {
    match s {
        "read_only" => Ok(AccessMode::ReadOnly),
        "workspace_write" => Ok(AccessMode::WorkspaceWrite),
        other => Err(CoreError::internal(format!(
            "invalid access mode '{other}'"
        ))),
    }
}

pub(super) fn approval_to_str(policy: ApprovalPolicy) -> &'static str {
    match policy {
        ApprovalPolicy::Interactive => "interactive",
        ApprovalPolicy::AutoDeny => "auto_deny",
        ApprovalPolicy::AutoApproveScoped => "auto_approve_scoped",
    }
}

pub(super) fn parse_approval(s: &str) -> Result<ApprovalPolicy, CoreError> {
    match s {
        "interactive" => Ok(ApprovalPolicy::Interactive),
        "auto_deny" => Ok(ApprovalPolicy::AutoDeny),
        "auto_approve_scoped" => Ok(ApprovalPolicy::AutoApproveScoped),
        other => Err(CoreError::internal(format!(
            "invalid approval policy '{other}'"
        ))),
    }
}

pub(super) fn turn_status_to_str(status: TurnTerminalStatus) -> &'static str {
    match status {
        TurnTerminalStatus::Completed => "completed",
        TurnTerminalStatus::Interrupted => "interrupted",
        TurnTerminalStatus::Failed => "failed",
        TurnTerminalStatus::Unknown => "unknown",
    }
}

pub(super) fn db_err(err: rusqlite::Error) -> CoreError {
    CoreError::internal(format!("sqlite error: {err}"))
}

pub(super) fn ser_err(err: serde_json::Error) -> CoreError {
    CoreError::internal(format!("json serialization error: {err}"))
}

pub(super) fn de_err(err: serde_json::Error) -> CoreError {
    CoreError::internal(format!("json deserialization error: {err}"))
}
