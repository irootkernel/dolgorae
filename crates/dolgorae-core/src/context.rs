//! Aquarium correlation context (I5) validation, parsing, merging, and workspace filter helpers.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs;
use std::path::{Component, Path, PathBuf};

use serde_json::Value;

use crate::error::CoreError;

/// Canonical environment variable name for Aquarium correlation context (I5 / D13).
pub const AQUARIUM_CONTEXT_ENV: &str = "AQUARIUM_CONTEXT";

/// Canonical HTTP header name carrying explicit correlation references (I2 / I5 / R1-28).
pub const AQUARIUM_CONTEXT_HEADER: &str = "Aquarium-Context";

/// Maximum number of correlation references stored per session record.
pub const MAX_CONTEXT_REFS: usize = 16;

/// Maximum UTF-8 byte length of a single correlation reference.
pub const MAX_CONTEXT_REF_BYTES: usize = 256;

/// Maximum UTF-8 byte length of serialized `AQUARIUM_CONTEXT` or `Aquarium-Context`.
pub const MAX_AQUARIUM_CONTEXT_BYTES: usize = 4_096;

/// Maximum number of stored non-Dolgorae references included in exported `AQUARIUM_CONTEXT`.
pub const MAX_EXPORTED_EXTERNAL_REFS: usize = 14;

/// Prefix shared by all Dolgorae-owned correlation references.
pub const DOLGORAE_REF_PREFIX: &str = "aq:dolgorae:";

/// Builds the canonical Dolgorae session reference for `session_id`.
pub fn session_ref(session_id: &str) -> String {
    format!("aq:dolgorae:session:{session_id}")
}

/// Builds the canonical Dolgorae root-session reference for `root_session_id`.
pub fn root_session_ref(root_session_id: &str) -> String {
    format!("aq:dolgorae:root-session:{root_session_id}")
}

/// Returns true when `reference` belongs to the `dolgorae` tool namespace.
pub fn is_dolgorae_ref(reference: &str) -> bool {
    reference.starts_with(DOLGORAE_REF_PREFIX)
}

/// Validates a single reference against the I5 grammar and 256-byte limit:
/// `^aq:[a-z][a-z0-9]{0,31}:[a-z][a-z0-9-]{0,31}:[A-Za-z0-9][A-Za-z0-9._-]{0,186}$`.
pub fn validate_context_ref(reference: &str) -> Result<(), CoreError> {
    if reference.is_empty() || reference.len() > MAX_CONTEXT_REF_BYTES {
        return Err(CoreError::bad_request(format!(
            "invalid context_ref: length {} outside 1..={MAX_CONTEXT_REF_BYTES}",
            reference.len()
        )));
    }
    if !reference.is_ascii() {
        return Err(CoreError::bad_request(
            "invalid context_ref: must be ASCII matching I5 grammar",
        ));
    }
    let Some(rest) = reference.strip_prefix("aq:") else {
        return Err(CoreError::bad_request(format!(
            "invalid context_ref '{reference}': must start with 'aq:'"
        )));
    };
    let mut parts = rest.split(':');
    let (Some(tool), Some(kind), Some(native_id), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(CoreError::bad_request(format!(
            "invalid context_ref '{reference}': must have form aq:<tool>:<kind>:<native-id>"
        )));
    };

    if !is_valid_tool_segment(tool)
        || !is_valid_kind_segment(kind)
        || !is_valid_native_id_segment(native_id)
    {
        return Err(CoreError::bad_request(format!(
            "invalid context_ref '{reference}': does not match I5 grammar"
        )));
    }
    Ok(())
}

fn is_valid_tool_segment(seg: &str) -> bool {
    let bytes = seg.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn is_valid_kind_segment(seg: &str) -> bool {
    let bytes = seg.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_valid_native_id_segment(seg: &str) -> bool {
    let bytes = seg.as_bytes();
    if bytes.is_empty() || bytes.len() > 187 {
        return false;
    }
    bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Validates an explicit `context_refs` list (count <= 16 before deduplication,
/// every element valid) and deduplicates while preserving first occurrence.
pub fn validate_explicit_context_refs(refs: &[String]) -> Result<Vec<String>, CoreError> {
    if refs.len() > MAX_CONTEXT_REFS {
        return Err(CoreError::bad_request(format!(
            "context_refs count {} exceeds maximum {MAX_CONTEXT_REFS}",
            refs.len()
        )));
    }
    let mut seen = HashSet::with_capacity(refs.len());
    let mut out = Vec::with_capacity(refs.len());
    for item in refs {
        validate_context_ref(item)?;
        if seen.insert(item.as_str()) {
            out.push(item.clone());
        }
    }
    Ok(out)
}

/// Parses an explicit `Aquarium-Context` HTTP header value (`<= 4,096` raw UTF-8 bytes,
/// visible ASCII `0x21..=0x7E` with optional single space `0x20` after each comma,
/// up to 16 valid references). Preserves raw element list for pre-deduplication count checks.
pub fn parse_aquarium_context_header(raw: &[u8]) -> Result<Vec<String>, CoreError> {
    if raw.is_empty() {
        return Err(CoreError::bad_request(
            "Aquarium-Context header must not be empty",
        ));
    }
    if raw.len() > MAX_AQUARIUM_CONTEXT_BYTES {
        return Err(CoreError::bad_request(format!(
            "Aquarium-Context header length {} exceeds maximum {MAX_AQUARIUM_CONTEXT_BYTES} bytes",
            raw.len()
        )));
    }
    let text = std::str::from_utf8(raw)
        .map_err(|_| CoreError::bad_request("Aquarium-Context header must be valid UTF-8"))?;

    let mut out = Vec::new();
    for (idx, part) in text.split(',').enumerate() {
        let token = if idx == 0 {
            part
        } else {
            part.strip_prefix(' ').unwrap_or(part)
        };
        if token.is_empty() || !token.bytes().all(|b| (0x21..=0x7E).contains(&b)) {
            return Err(CoreError::bad_request(
                "Aquarium-Context header must contain visible ASCII references separated by commas with at most one space after each comma",
            ));
        }
        validate_context_ref(token)?;
        out.push(token.to_owned());
        if out.len() > MAX_CONTEXT_REFS {
            return Err(CoreError::bad_request(format!(
                "Aquarium-Context header exceeds maximum {MAX_CONTEXT_REFS} references"
            )));
        }
    }
    Ok(out)
}

/// Merges JSON body `context_refs` (first) with parsed `Aquarium-Context` header
/// references (second). Enforces `body.len() + header.len() <= 16` before deduplication
/// (Gul I5 §7.5 / R1-28 / R3-18) and deduplicates keeping the first occurrence.
pub fn merge_body_and_header_context_refs(
    body: &[String],
    header: &[String],
) -> Result<Vec<String>, CoreError> {
    let raw_total = body.len().saturating_add(header.len());
    if raw_total > MAX_CONTEXT_REFS {
        return Err(CoreError::bad_request(format!(
            "combined explicit context_refs count {raw_total} exceeds maximum {MAX_CONTEXT_REFS}"
        )));
    }
    let mut seen = HashSet::with_capacity(raw_total);
    let mut out = Vec::with_capacity(raw_total);
    for item in body.iter().chain(header.iter()) {
        validate_context_ref(item)?;
        if seen.insert(item.as_str()) {
            out.push(item.clone());
        }
    }
    Ok(out)
}

/// Merges a delegated child's validated explicit references with its parent's stored
/// non-Dolgorae references, deduplicated keeping first occurrence and capped at 16 slots
/// (inherited overflow beyond slot 16 is dropped without failing creation).
pub fn merge_inherited_context_refs(
    mut explicit: Vec<String>,
    parent_stored: &[String],
) -> Vec<String> {
    let mut seen: HashSet<String> = explicit.iter().cloned().collect();
    for item in parent_stored {
        if explicit.len() >= MAX_CONTEXT_REFS {
            break;
        }
        if is_dolgorae_ref(item) {
            continue;
        }
        if seen.insert(item.clone()) {
            explicit.push(item.clone());
        }
    }
    explicit
}

/// Merges explicit CLI `--context-ref` arguments (strict, fail-closed) with an optional
/// ambient `AQUARIUM_CONTEXT` environment value (tolerant per D10 / D25 / R1-26).
///
/// Returns `(merged_refs, optional_single_stderr_diagnostic)`.
pub fn merge_cli_context_refs(
    explicit: &[String],
    ambient_raw: Option<&OsStr>,
) -> Result<(Vec<String>, Option<String>), CoreError> {
    let mut merged = validate_explicit_context_refs(explicit)?;
    let Some(os_val) = ambient_raw else {
        return Ok((merged, None));
    };

    let Some(raw) = os_val.to_str() else {
        return Ok((
            merged,
            Some(format!(
                "warning: ignoring {AQUARIUM_CONTEXT_ENV}: value is not valid UTF-8"
            )),
        ));
    };
    if raw.len() > MAX_AQUARIUM_CONTEXT_BYTES {
        return Ok((
            merged,
            Some(format!(
                "warning: ignoring {AQUARIUM_CONTEXT_ENV}: length {} exceeds {MAX_AQUARIUM_CONTEXT_BYTES} UTF-8 bytes",
                raw.len()
            )),
        ));
    }

    let parsed: Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(err) => {
            return Ok((
                merged,
                Some(format!(
                    "warning: ignoring {AQUARIUM_CONTEXT_ENV}: invalid JSON ({err})"
                )),
            ));
        }
    };
    let Some(obj) = parsed.as_object() else {
        return Ok((
            merged,
            Some(format!(
                "warning: ignoring {AQUARIUM_CONTEXT_ENV}: expected JSON object"
            )),
        ));
    };

    let version_ok = matches!(obj.get("v"), Some(Value::Number(n)) if n.as_u64() == Some(1));
    if !version_ok {
        return Ok((
            merged,
            Some(format!(
                "warning: ignoring {AQUARIUM_CONTEXT_ENV}: field 'v' must be integer 1"
            )),
        ));
    }

    let Some(Value::Array(arr)) = obj.get("refs") else {
        return Ok((
            merged,
            Some(format!(
                "warning: ignoring {AQUARIUM_CONTEXT_ENV}: field 'refs' must be a JSON array"
            )),
        ));
    };

    let mut seen: HashSet<String> = merged.iter().cloned().collect();
    let mut dropped_invalid = 0usize;
    let mut dropped_overflow = 0usize;

    for elem in arr {
        let Some(s) = elem.as_str() else {
            dropped_invalid += 1;
            continue;
        };
        if validate_context_ref(s).is_err() {
            dropped_invalid += 1;
            continue;
        }
        if seen.contains(s) {
            continue;
        }
        if merged.len() >= MAX_CONTEXT_REFS {
            dropped_overflow += 1;
            continue;
        }
        seen.insert(s.to_owned());
        merged.push(s.to_owned());
    }

    let diagnostic = match (dropped_invalid, dropped_overflow) {
        (0, 0) => None,
        (inv, 0) => Some(format!(
            "warning: dropped {inv} invalid entry(s) from {AQUARIUM_CONTEXT_ENV}"
        )),
        (0, ovf) => Some(format!(
            "warning: dropped {ovf} overflow entry(s) from {AQUARIUM_CONTEXT_ENV} beyond {MAX_CONTEXT_REFS} refs"
        )),
        (inv, ovf) => Some(format!(
            "warning: dropped {inv} invalid and {ovf} overflow entry(s) from {AQUARIUM_CONTEXT_ENV}"
        )),
    };
    Ok((merged, diagnostic))
}

/// Result of composing exported `AQUARIUM_CONTEXT` for a provider process (ADR-003 §4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComposedAquariumContext {
    pub value: String,
    pub omitted_count: usize,
    pub diagnostic: Option<String>,
}

/// Composes compact JSON `{"v":1,"refs":[...]}` for a session's provider process and
/// injected MCP entries: own session ref, own root-session ref, and a contiguous prefix
/// of up to 14 stored non-Dolgorae references fitting within 4,096 UTF-8 bytes.
/// Stored `aq:dolgorae:*` references are excluded from export without triggering a warning.
pub fn compose_aquarium_context(
    session_id: &str,
    root_session_id: &str,
    stored_refs: &[String],
) -> ComposedAquariumContext {
    compose_aquarium_context_with_limits(
        session_id,
        root_session_id,
        stored_refs,
        MAX_EXPORTED_EXTERNAL_REFS,
        MAX_AQUARIUM_CONTEXT_BYTES,
    )
}

/// Parameterized core helper for `compose_aquarium_context` (also allows testing exact
/// 4,095 / 4,096 / 4,097-byte export-cap boundaries per R1-26).
pub fn compose_aquarium_context_with_limits(
    session_id: &str,
    root_session_id: &str,
    stored_refs: &[String],
    max_external_refs: usize,
    max_bytes: usize,
) -> ComposedAquariumContext {
    let mut exported = vec![session_ref(session_id), root_session_ref(root_session_id)];
    let external: Vec<&str> = stored_refs
        .iter()
        .map(String::as_str)
        .filter(|r| !is_dolgorae_ref(r))
        .collect();

    let mut current_json = serialize_compact_aquarium_context(&exported);
    let mut kept_external = 0usize;

    for ext in &external {
        if kept_external >= max_external_refs {
            break;
        }
        exported.push((*ext).to_owned());
        let candidate = serialize_compact_aquarium_context(&exported);
        if candidate.len() > max_bytes {
            exported.pop();
            break;
        }
        current_json = candidate;
        kept_external += 1;
    }

    let omitted_count = external.len().saturating_sub(kept_external);
    let diagnostic = if omitted_count > 0 {
        Some(format!(
            "omitted {omitted_count} stored non-Dolgorae context_refs from exported {AQUARIUM_CONTEXT_ENV} for session '{session_id}' (cap: {max_external_refs} external refs, {max_bytes} UTF-8 bytes)"
        ))
    } else {
        None
    };

    ComposedAquariumContext {
        value: current_json,
        omitted_count,
        diagnostic,
    }
}

fn serialize_compact_aquarium_context(refs: &[String]) -> String {
    // Deterministic compact JSON with no extra whitespace; valid I5 refs are unescaped ASCII.
    let mut out = String::from("{\"v\":1,\"refs\":[");
    for (idx, r) in refs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(r);
        out.push('"');
    }
    out.push_str("]}");
    out
}

/// Normalizes a `workspace` query filter for exact matching against stored canonical
/// workspace paths. Empty strings fail closed with `400 BAD_REQUEST`. Existing paths
/// use `fs::canonicalize`; deleted paths canonicalize the longest existing ancestor and
/// append lexically normalized remaining segments without a trailing slash.
pub fn normalize_workspace_filter(raw: &str) -> Result<String, CoreError> {
    if raw.is_empty() {
        return Err(CoreError::bad_request("workspace filter must not be empty"));
    }
    let path = Path::new(raw);
    if path.exists() {
        let canon = fs::canonicalize(path).map_err(|e| {
            CoreError::bad_request(format!("failed to canonicalize workspace filter: {e}"))
        })?;
        return path_buf_to_clean_string(&canon);
    }

    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| CoreError::internal(format!("failed to read current directory: {e}")))?
            .join(path)
    };

    // Walk components forward, canonicalizing each existing prefix (including symlinks)
    // before resolving subsequent `..` segments, and lexically normalizing any missing tail.
    let mut resolved = PathBuf::new();
    let mut missing_tail: Vec<std::ffi::OsString> = Vec::new();
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => resolved.push(p.as_os_str()),
            Component::RootDir => {
                resolved.push(comp.as_os_str());
                if let Ok(canon) = fs::canonicalize(&resolved) {
                    resolved = canon;
                }
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if missing_tail.pop().is_none() {
                    resolved.pop();
                }
            }
            Component::Normal(seg) => {
                if missing_tail.is_empty() {
                    let candidate = resolved.join(seg);
                    if candidate.exists() {
                        resolved = fs::canonicalize(&candidate).map_err(|e| {
                            CoreError::bad_request(format!(
                                "failed to canonicalize workspace filter: {e}"
                            ))
                        })?;
                    } else {
                        missing_tail.push(seg.to_os_string());
                    }
                } else {
                    missing_tail.push(seg.to_os_string());
                }
            }
        }
    }
    for seg in missing_tail {
        resolved.push(seg);
    }
    path_buf_to_clean_string(&resolved)
}

fn path_buf_to_clean_string(path: &Path) -> Result<String, CoreError> {
    let s = path
        .to_str()
        .ok_or_else(|| CoreError::bad_request("workspace filter must be valid UTF-8"))?;
    if s.len() > 1 {
        Ok(s.trim_end_matches('/').to_owned())
    } else {
        Ok(s.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    fn ref_of_len(tool: &str, kind: &str, total_len: usize) -> String {
        let prefix = format!("aq:{tool}:{kind}:");
        assert!(total_len > prefix.len());
        let fill = "a".repeat(total_len - prefix.len());
        format!("{prefix}{fill}")
    }

    #[test]
    fn grammar_and_256_byte_bounds() {
        assert!(validate_context_ref("aq:podway:session:pw-1.2_3").is_ok());
        assert!(validate_context_ref("aq:dolgorae:session:sess-0196f8e0").is_ok());
        assert!(validate_context_ref("aq:dolgorae:root-session:sess-0196f8e0").is_ok());
        assert!(
            validate_context_ref(&ref_of_len(
                "a".repeat(32).as_str(),
                "b".repeat(32).as_str(),
                256
            ))
            .is_ok()
        );

        // 257 bytes fails
        assert!(
            validate_context_ref(&ref_of_len(
                "a".repeat(32).as_str(),
                "b".repeat(32).as_str(),
                257
            ))
            .is_err()
        );
        // Native ID 188 bytes fails
        assert!(validate_context_ref(&format!("aq:t:k:{}", "a".repeat(188))).is_err());
        // Uppercase tool or kind fails
        assert!(validate_context_ref("aq:Podway:session:1").is_err());
        assert!(validate_context_ref("aq:podway:Session:1").is_err());
        // Leading hyphen/digit in tool/kind or leading dot/hyphen in native_id fails
        assert!(validate_context_ref("aq:1tool:kind:1").is_err());
        assert!(validate_context_ref("aq:tool:1kind:1").is_err());
        assert!(validate_context_ref("aq:tool:kind:-bad").is_err());
        assert!(validate_context_ref("aq:tool:kind:.bad").is_err());
        // Extra colon or missing segment or whitespace fails
        assert!(validate_context_ref("aq:tool:kind:a:b").is_err());
        assert!(validate_context_ref("aq:tool:kind").is_err());
        assert!(validate_context_ref("aq:tool:kind:a b").is_err());
        assert!(validate_context_ref("other:tool:kind:1").is_err());
    }

    #[test]
    fn explicit_16_accepted_and_17_rejected_before_dedup() {
        let refs_16: Vec<String> = (0..16).map(|i| format!("aq:podway:task:t-{i}")).collect();
        assert_eq!(validate_explicit_context_refs(&refs_16).unwrap().len(), 16);

        let mut refs_17_dup = refs_16.clone();
        refs_17_dup.push(refs_16[0].clone());
        assert!(validate_explicit_context_refs(&refs_17_dup).is_err());

        // Body + header combined raw count > 16 fails even with duplicates
        let header_dup = vec![refs_16[0].clone()];
        assert!(merge_body_and_header_context_refs(&refs_16, &header_dup).is_err());

        // Body + header <= 16 preserves body-first order and deduplicates
        let merged = merge_body_and_header_context_refs(
            &[
                "aq:podway:task:t-1".to_owned(),
                "aq:gul:tab:tab-1".to_owned(),
            ],
            &["aq:gul:tab:tab-1".to_owned(), "aq:gaori:run:r-9".to_owned()],
        )
        .unwrap();
        assert_eq!(
            merged,
            vec!["aq:podway:task:t-1", "aq:gul:tab:tab-1", "aq:gaori:run:r-9"]
        );
    }

    #[test]
    fn header_parsing_valid_and_invalid_forms() {
        let parsed =
            parse_aquarium_context_header(b"aq:podway:task:t-1, aq:gul:tab:tab-2,aq:gaori:run:r-3")
                .unwrap();
        assert_eq!(
            parsed,
            vec!["aq:podway:task:t-1", "aq:gul:tab:tab-2", "aq:gaori:run:r-3"]
        );
        // Leading space, double space, trailing comma, empty fail
        assert!(parse_aquarium_context_header(b"").is_err());
        assert!(parse_aquarium_context_header(b" aq:podway:task:t-1").is_err());
        assert!(parse_aquarium_context_header(b"aq:podway:task:t-1,  aq:gul:tab:tab-2").is_err());
        assert!(parse_aquarium_context_header(b"aq:podway:task:t-1,").is_err());
        assert!(parse_aquarium_context_header(b"aq:podway:task:t-1, ").is_err());
        assert!(parse_aquarium_context_header(b"aq:podway:task:t-1\t").is_err());
    }

    #[test]
    fn ambient_r1_26_exact_4095_4096_4097_and_wrong_shape_refs() {
        // Construct exact 4,095, 4,096, and 4,097 byte raw UTF-8 JSON values
        // Using 16 valid refs (each 251..=256 bytes) or padding whitespace before closing brace.
        let make_exact_json = |target_bytes: usize| -> String {
            // 16 valid 251-byte refs (32-char tool + 32-char kind + 182-char native_id = 251 bytes):
            // `{"v":1,"refs":[` (15) + 16*253 + 15 commas + `]}` (2) = 4,080 bytes
            let tool = "a".repeat(32);
            let kind = "b".repeat(32);
            let refs: Vec<String> = (0..16)
                .map(|i| {
                    let prefix = format!("aq:{tool}:{kind}:r{i:02}");
                    format!("{prefix}{}", "x".repeat(251 - prefix.len()))
                })
                .collect();
            let base = serde_json::json!({ "v": 1, "refs": refs }).to_string();
            assert!(base.len() < target_bytes);
            let pad = target_bytes - base.len();
            // Insert spaces before final `}` so it remains valid JSON of exact raw byte length
            let mut s = base[..base.len() - 1].to_owned();
            s.push_str(&" ".repeat(pad));
            s.push('}');
            assert_eq!(s.len(), target_bytes);
            s
        };

        let s4095 = make_exact_json(4_095);
        let (m4095, d4095) = merge_cli_context_refs(&[], Some(OsStr::new(&s4095))).unwrap();
        assert_eq!(m4095.len(), 16);
        assert!(d4095.is_none());

        let s4096 = make_exact_json(4_096);
        let (m4096, d4096) = merge_cli_context_refs(&[], Some(OsStr::new(&s4096))).unwrap();
        assert_eq!(m4096.len(), 16);
        assert!(d4096.is_none());

        // 4,097 raw bytes MUST be ignored whole even though compact JSON would fit <= 4,096!
        let s4097 = make_exact_json(4_097);
        let (m4097, d4097) = merge_cli_context_refs(&[], Some(OsStr::new(&s4097))).unwrap();
        assert!(m4097.is_empty());
        assert!(d4097.is_some());

        // Wrong-shape `refs` (missing, null, string, object, integer) -> ignore whole + 1 diagnostic
        for bad_json in [
            r#"{"v":1}"#,
            r#"{"v":1,"refs":null}"#,
            r#"{"v":1,"refs":"aq:podway:task:t-1"}"#,
            r#"{"v":1,"refs":{}}"#,
            r#"{"v":1,"refs":42}"#,
            r#"{"v":2,"refs":["aq:podway:task:t-1"]}"#,
            r#"{"v":"1","refs":["aq:podway:task:t-1"]}"#,
            r#"{"v":1.0,"refs":["aq:podway:task:t-1"]}"#,
            r#"[]"#,
            r#""#,
        ] {
            let (m, d) = merge_cli_context_refs(&[], Some(OsStr::new(bad_json))).unwrap();
            assert!(m.is_empty(), "expected empty for {bad_json}");
            assert!(d.is_some(), "expected diagnostic for {bad_json}");
        }

        // Mixed array: valid kept, non-string & malformed dropped individually with 1 diagnostic
        let mixed = r#"{"v":1,"extra":true,"refs":["aq:podway:task:t-1",123,"bad ref",null,"aq:gul:tab:tab-2"]}"#;
        let (m, d) =
            merge_cli_context_refs(&["aq:gaori:run:r-1".to_owned()], Some(OsStr::new(mixed)))
                .unwrap();
        assert_eq!(
            m,
            vec!["aq:gaori:run:r-1", "aq:podway:task:t-1", "aq:gul:tab:tab-2"]
        );
        assert!(d.as_deref().unwrap().contains("dropped 3 invalid"));

        // Non-UTF-8 ambient value ignored with 1 diagnostic
        let bad_os = OsString::from_vec(vec![0xff, 0xfe]);
        let (m, d) = merge_cli_context_refs(&[], Some(bad_os.as_os_str())).unwrap();
        assert!(m.is_empty());
        assert!(d.is_some());
    }

    #[test]
    fn child_inheritance_drops_dolgorae_refs_and_overflow() {
        let explicit = vec!["aq:podway:task:child-1".to_owned()];
        let mut parent = vec![
            "aq:dolgorae:session:sess-parent".to_owned(),
            "aq:dolgorae:root-session:sess-root".to_owned(),
            "aq:podway:task:child-1".to_owned(),
        ];
        for i in 0..16 {
            parent.push(format!("aq:gul:item:p-{i}"));
        }
        let merged = merge_inherited_context_refs(explicit, &parent);
        assert_eq!(merged.len(), 16);
        assert_eq!(merged[0], "aq:podway:task:child-1");
        assert!(merged.iter().all(|r| !is_dolgorae_ref(r)));
        assert_eq!(merged[15], "aq:gul:item:p-14");
    }

    #[test]
    fn normalize_workspace_filter_handles_existing_and_deleted_paths() {
        assert!(normalize_workspace_filter("").is_err());

        let tmp_dir = std::env::temp_dir().join(format!("dg-ctx-filter-{}", uuid::Uuid::now_v7()));
        fs::create_dir_all(&tmp_dir).expect("mkdir");
        let existing_canon = fs::canonicalize(&tmp_dir)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            normalize_workspace_filter(tmp_dir.to_str().unwrap()).unwrap(),
            existing_canon
        );

        let deleted_sub = tmp_dir.join("removed-worktree");
        let expected_deleted = format!("{existing_canon}/removed-worktree");
        let with_dots = format!("{}/./sub/../removed-worktree/", tmp_dir.display());
        assert_eq!(
            normalize_workspace_filter(&with_dots).unwrap(),
            expected_deleted
        );
        assert_eq!(
            normalize_workspace_filter(deleted_sub.to_str().unwrap()).unwrap(),
            expected_deleted
        );

        // Regression (H1-F1): symlink followed by `..` and deleted leaf resolves
        // against the symlink target's parent, not the lexical parent of the symlink.
        let actual_nested = tmp_dir.join("actual").join("nested");
        fs::create_dir_all(&actual_nested).expect("mkdir actual/nested");
        let link_path = tmp_dir.join("link");
        std::os::unix::fs::symlink(&actual_nested, &link_path).expect("symlink");
        let symlink_dotdot_deleted = format!("{}/../removed-leaf/", link_path.display());
        assert_eq!(
            normalize_workspace_filter(&symlink_dotdot_deleted).unwrap(),
            format!("{existing_canon}/actual/removed-leaf")
        );

        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn compose_aquarium_context_covers_root_nested_14_15_16_and_byte_caps() {
        let sid = "sess-0196f8e0-1111-7000-8000-000000000001";
        let root_sid = "sess-0196f8e0-1111-7000-8000-000000000000";

        // 1. Root session carries both session and root-session with the same ID.
        let root_c = compose_aquarium_context(root_sid, root_sid, &[]);
        assert_eq!(root_c.omitted_count, 0);
        assert!(root_c.diagnostic.is_none());
        assert_eq!(
            root_c.value,
            format!(
                r#"{{"v":1,"refs":["aq:dolgorae:session:{root_sid}","aq:dolgorae:root-session:{root_sid}"]}}"#
            )
        );

        // 2. Stored Dolgorae reference is omitted from export without warning.
        let stored_with_dg = vec![
            "aq:dolgorae:session:sess-launcher".to_owned(),
            "aq:podway:task:t-139".to_owned(),
        ];
        let c_dg = compose_aquarium_context(sid, root_sid, &stored_with_dg);
        assert_eq!(c_dg.omitted_count, 0);
        assert!(c_dg.diagnostic.is_none());
        let parsed: Value = serde_json::from_str(&c_dg.value).unwrap();
        assert_eq!(
            parsed["refs"],
            serde_json::json!([
                format!("aq:dolgorae:session:{sid}"),
                format!("aq:dolgorae:root-session:{root_sid}"),
                "aq:podway:task:t-139"
            ])
        );

        // 3. 14, 15, and 16 external references.
        let ext14: Vec<String> = (0..14).map(|i| format!("aq:podway:task:e-{i}")).collect();
        let c14 = compose_aquarium_context(sid, root_sid, &ext14);
        assert_eq!(c14.omitted_count, 0);
        assert!(c14.diagnostic.is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&c14.value).unwrap()["refs"]
                .as_array()
                .unwrap()
                .len(),
            16
        );

        let ext15: Vec<String> = (0..15).map(|i| format!("aq:podway:task:e-{i}")).collect();
        let c15 = compose_aquarium_context(sid, root_sid, &ext15);
        assert_eq!(c15.omitted_count, 1);
        assert!(c15.diagnostic.is_some());
        assert!(!c15.value.contains("e-14"));

        let ext16: Vec<String> = (0..16).map(|i| format!("aq:podway:task:e-{i}")).collect();
        let c16 = compose_aquarium_context(sid, root_sid, &ext16);
        assert_eq!(c16.omitted_count, 2);
        assert!(c16.diagnostic.is_some());
        assert!(!c16.value.contains("e-14"));
        assert!(!c16.value.contains("e-15"));

        // 4. Nested launch holding 2 Dolgorae refs + 14 external refs: all 14 exported, 0 omitted.
        let mut nested = vec![
            "aq:dolgorae:session:sess-outer".to_owned(),
            "aq:dolgorae:root-session:sess-outer-root".to_owned(),
        ];
        nested.extend(ext14.clone());
        assert_eq!(nested.len(), 16);
        let c_nested = compose_aquarium_context(sid, root_sid, &nested);
        assert_eq!(c_nested.omitted_count, 0);
        assert!(c_nested.diagnostic.is_none());
        let nested_refs = serde_json::from_str::<Value>(&c_nested.value).unwrap()["refs"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(nested_refs.len(), 16);
        assert_eq!(nested_refs[2], "aq:podway:task:e-0");
        assert_eq!(nested_refs[15], "aq:podway:task:e-13");

        // 5. Real 2 + 14 maximum (2 own sess-<uuidv7> refs + 14 max-256-byte external refs = 3,775 bytes <= 4,096).
        let tool32 = "a".repeat(32);
        let kind32 = "b".repeat(32);
        let max_ext14: Vec<String> = (0..14)
            .map(|i| {
                let p = format!("aq:{tool32}:{kind32}:m{i:02}");
                format!("{p}{}", "z".repeat(256 - p.len()))
            })
            .collect();
        let c_max = compose_aquarium_context(sid, root_sid, &max_ext14);
        assert_eq!(c_max.omitted_count, 0);
        assert!(c_max.diagnostic.is_none());
        assert_eq!(c_max.value.len(), 3_775);
        assert!(c_max.value.len() <= MAX_AQUARIUM_CONTEXT_BYTES);

        // 6. R1-26 exact 4,095 / 4,096 / 4,097-byte export byte-cap boundary vectors
        //    (using max_external_refs = 20 with production max_bytes = 4,096 to reach exact 4,096 boundary).
        let base_refs: Vec<String> = (0..15)
            .map(|i| {
                let p = format!("aq:{tool32}:{kind32}:b{i:02}");
                format!("{p}{}", "x".repeat(256 - p.len()))
            })
            .collect();
        let prefix_15 = compose_aquarium_context_with_limits(sid, root_sid, &base_refs, 20, 4_096);
        assert_eq!(prefix_15.omitted_count, 0);
        let base_len = prefix_15.value.len(); // 3,775 + 259 = 4,034 bytes
        // Adding one more ref of length L adds `,"<L>"` = L + 3 bytes.
        let make_last_ref = |target_total: usize| -> String {
            let need_ref_len = target_total - base_len - 3;
            let p = "aq:t:k:last";
            format!("{p}{}", "y".repeat(need_ref_len - p.len()))
        };

        let mut v4095 = base_refs.clone();
        v4095.push(make_last_ref(4_095));
        let r4095 = compose_aquarium_context_with_limits(sid, root_sid, &v4095, 20, 4_096);
        assert_eq!(r4095.value.len(), 4_095);
        assert_eq!(r4095.omitted_count, 0);
        assert!(r4095.diagnostic.is_none());

        let mut v4096 = base_refs.clone();
        v4096.push(make_last_ref(4_096));
        let r4096 = compose_aquarium_context_with_limits(sid, root_sid, &v4096, 20, 4_096);
        assert_eq!(r4096.value.len(), 4_096);
        assert_eq!(r4096.omitted_count, 0);
        assert!(r4096.diagnostic.is_none());

        // 4,097 bytes drops the overflowing ref AND any smaller subsequent ref (contiguous prefix!) + 1 diagnostic.
        let mut v4097 = base_refs.clone();
        v4097.push(make_last_ref(4_097));
        v4097.push("aq:t:k:short".to_owned());
        let r4097 = compose_aquarium_context_with_limits(sid, root_sid, &v4097, 20, 4_096);
        assert_eq!(r4097.value.len(), base_len);
        assert_eq!(r4097.omitted_count, 2);
        assert!(r4097.diagnostic.is_some());
        assert!(!r4097.value.contains("aq:t:k:short"));
    }
}
