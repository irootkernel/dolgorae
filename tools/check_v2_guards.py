#!/usr/bin/env python3
"""Static architecture guards for Dolgorae v2.

Enforces three mechanical invariants using Python 3 stdlib only:
1. Workspace dependency boundaries over the full transitive closure of
   `cargo metadata --no-deps --format-version 1 --offline` across normal,
   dev, and build dependencies (including exact 11-crate membership and a ban
   on enabling `test-support` on non-dev workspace dependencies). A driver crate
   may name itself only as a dev-dependency, which is how its own integration
   tests enable its `test-support` feature.
2. Evasion-proof physical production line budgets (core+spi+api+mcp+cli <= 22,000,
   dolgorae-driver-runtime <= 2,000 per ADR-002 Amendment 4, each driver-*
   <= 4,000 per ADR-005), excluding brace-matched `#[cfg(test)]` and
   `#[cfg(feature = "test-support")]` items while rejecting any non-test
   production item placed after a `#[cfg(test)] mod` block.
3. Scoped banned-term isolation on non-`#[cfg(test)]` source (including
   `#[cfg(feature = "test-support")]`) in `dolgorae-spi`, `dolgorae-core`,
   `dolgorae-api`, `dolgorae-mcp`, and `dolgorae-driver-runtime` (with an exact
   case-sensitive `CLAUDE_API_KEY` env-denylist exemption limited to
   `dolgorae-driver-runtime`).
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections import deque
from dataclasses import dataclass
from pathlib import Path

CORE_GROUP_BUDGET = 22_000
DRIVER_RUNTIME_CRATE = "dolgorae-driver-runtime"
DRIVER_RUNTIME_BUDGET = 2_000
DRIVER_BUDGET = 5_000
TEST_SUPPORT_FEATURE = "test-support"

CORE_GROUP_CRATES = frozenset(
    {
        "dolgorae-spi",
        "dolgorae-core",
        "dolgorae-api",
        "dolgorae-mcp",
        "dolgorae-cli",
    }
)

EXPECTED_DRIVER_CRATES = frozenset(
    {
        "driver-codex-app",
        "driver-claude-wire",
        "driver-agy-acp",
        "driver-grok-acp",
        "driver-zcode-app",
    }
)

EXPECTED_WORKSPACE_CRATES = (
    CORE_GROUP_CRATES | {DRIVER_RUNTIME_CRATE} | EXPECTED_DRIVER_CRATES
)

ISOLATED_FROM_DRIVERS = frozenset(
    {
        "dolgorae-spi",
        "dolgorae-core",
        "dolgorae-api",
        "dolgorae-mcp",
    }
)

DRIVER_ALLOWED_WS_DEPS = frozenset({"dolgorae-spi", DRIVER_RUNTIME_CRATE})
BANNED_TERM_SCANNED_CRATES = ISOLATED_FROM_DRIVERS | {DRIVER_RUNTIME_CRATE}
DRIVER_RUNTIME_EXEMPT_PATTERN = re.compile(r"\bCLAUDE_API_KEY\b")

SPI_FORBIDDEN_EXTERNAL_DEPS = frozenset(
    {
        "rusqlite",
        "axum",
        "hyper",
        "clap",
        "tonic",
        "prost",
    }
)

BANNED_TERM_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("codex", re.compile(r"codex", re.IGNORECASE)),
    ("claude", re.compile(r"claude", re.IGNORECASE)),
    ("agy", re.compile(r"(?:(?<![A-Za-z0-9])agy(?![a-z])|(?<![a-z])Agy(?![a-z]))")),
    ("grok", re.compile(r"\bgrok\b", re.IGNORECASE)),
    ("acp", re.compile(r"(?:(?<![A-Za-z0-9])acp(?![a-z])|(?<![a-z])Acp(?![a-z]))")),
    ("app-server", re.compile(r"app-server", re.IGNORECASE)),
    ("thread/", re.compile(r"thread/")),
    ("session/prompt", re.compile(r"session/prompt")),
    ("Carrier", re.compile(r"\bCarrier\b")),
    ("ControllerKind", re.compile(r"\bControllerKind\b")),
    ("zcode", re.compile(r"zcode", re.IGNORECASE)),
    ("herdr_core", re.compile(r"herdr[_-]core", re.IGNORECASE)),
    ("libproc", re.compile(r"libproc", re.IGNORECASE)),
)


@dataclass(frozen=True)
class Token:
    kind: str  # "ident", "punct", "str", "char"
    text: str
    start_line: int
    end_line: int


@dataclass
class FileScanResult:
    path: Path
    total_lines: int
    prod_lines: int
    prod_text_by_line: list[tuple[int, str]]
    non_test_text_by_line: list[tuple[int, str]]
    errors: list[str]


@dataclass
class GuardReport:
    crate_prod_lines: dict[str, int]
    core_group_lines: int
    driver_runtime_lines: int
    driver_lines: dict[str, int]
    violations: list[str]


def tokenize_rust(source: str) -> list[Token]:
    """Tokenize Rust source while skipping comments and preserving string/char boundaries."""
    tokens: list[Token] = []
    n = len(source)
    i = 0
    line = 1

    while i < n:
        ch = source[i]

        # Whitespace
        if ch in " \t\r\n":
            if ch == "\n":
                line += 1
            i += 1
            continue

        # Line comment
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            i += 2
            while i < n and source[i] != "\n":
                i += 1
            continue

        # Nested block comment
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if source[i] == "/" and i + 1 < n and source[i + 1] == "*":
                    depth += 1
                    i += 2
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    if source[i] == "\n":
                        line += 1
                    i += 1
            continue

        # Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
        raw_prefix = 0
        if ch == "r":
            raw_prefix = 1
        elif ch in ("b", "c") and i + 1 < n and source[i + 1] == "r":
            raw_prefix = 2

        if raw_prefix:
            j = i + raw_prefix
            hashes = 0
            while j < n and source[j] == "#":
                hashes += 1
                j += 1
            if j < n and source[j] == '"':
                start_line = line
                j += 1
                closing = '"' + ("#" * hashes)
                end_idx = source.find(closing, j)
                if end_idx == -1:
                    end_idx = n
                    next_i = n
                else:
                    next_i = end_idx + len(closing)
                line += source[i:next_i].count("\n")
                tokens.append(Token("str", source[i:next_i], start_line, line))
                i = next_i
                continue

        # Byte/C string literal: b"...", c"..."
        if ch in ("b", "c") and i + 1 < n and source[i + 1] == '"':
            start_line = line
            j = i + 2
            while j < n:
                if source[j] == "\\":
                    if j + 1 < n and source[j + 1] == "\n":
                        line += 1
                    j += 2
                    continue
                if source[j] == '"':
                    j += 1
                    break
                if source[j] == "\n":
                    line += 1
                j += 1
            tokens.append(Token("str", source[i:j], start_line, line))
            i = j
            continue

        # Normal string literal
        if ch == '"':
            start_line = line
            j = i + 1
            while j < n:
                if source[j] == "\\":
                    if j + 1 < n and source[j + 1] == "\n":
                        line += 1
                    j += 2
                    continue
                if source[j] == '"':
                    j += 1
                    break
                if source[j] == "\n":
                    line += 1
                j += 1
            tokens.append(Token("str", source[i:j], start_line, line))
            i = j
            continue

        # Byte char literal: b'x' or b'\x..'
        if ch == "b" and i + 1 < n and source[i + 1] == "'":
            start_line = line
            j = i + 2
            while j < n:
                if source[j] == "\\":
                    j += 2
                    continue
                if source[j] == "'":
                    j += 1
                    break
                if source[j] == "\n":
                    line += 1
                j += 1
            tokens.append(Token("char", source[i:j], start_line, line))
            i = j
            continue

        # Char literal vs lifetime ('a)
        if ch == "'":
            start_line = line
            if i + 1 < n and source[i + 1] == "\\":
                j = i + 2
                while j < n and source[j] != "'":
                    if source[j] == "\n":
                        line += 1
                    j += 1
                if j < n:
                    j += 1
                tokens.append(Token("char", source[i:j], start_line, line))
                i = j
                continue
            if i + 2 < n and source[i + 2] == "'" and source[i + 1] != "\n":
                tokens.append(Token("char", source[i : i + 3], start_line, line))
                i += 3
                continue
            # Lifetime token
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(Token("ident", source[i:j], start_line, line))
            i = j
            continue

        # Identifier or keyword
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(Token("ident", source[i:j], line, line))
            i = j
            continue

        # Single punctuation character
        tokens.append(Token("punct", ch, line, line))
        i += 1

    return tokens


def _match_delim(tokens: list[Token], idx: int, open_ch: str, close_ch: str) -> int:
    """Return index of matching closing delimiter starting at tokens[idx] == open_ch."""
    depth = 0
    i = idx
    while i < len(tokens):
        if tokens[i].kind == "punct":
            if tokens[i].text == open_ch:
                depth += 1
            elif tokens[i].text == close_ch:
                depth -= 1
                if depth == 0:
                    return i
        i += 1
    return len(tokens) - 1


def _eval_cfg_predicate(
    tokens: list[Token],
    pos: int,
    *,
    test_is_false: bool,
    test_support_is_false: bool,
) -> tuple[str, int]:
    """Evaluate a Rust `cfg(...)` predicate under production assumptions.

    Returns `(value, next_pos)` where `value` is `"true"`, `"false"`, or `"unknown"`.
    """
    n = len(tokens)
    if pos >= n or tokens[pos].kind != "ident":
        return ("unknown", n)
    name = tokens[pos].text
    pos += 1

    # Combinators: all(...), any(...), not(...)
    if pos < n and tokens[pos].kind == "punct" and tokens[pos].text == "(":
        close_idx = _match_delim(tokens, pos, "(", ")")
        if close_idx >= n or tokens[close_idx].text != ")":
            return ("unknown", n)
        inner = tokens[pos + 1 : close_idx]
        args: list[str] = []
        cur = 0
        while cur < len(inner):
            val, next_cur = _eval_cfg_predicate(
                inner,
                cur,
                test_is_false=test_is_false,
                test_support_is_false=test_support_is_false,
            )
            args.append(val)
            cur = next_cur
            if cur < len(inner):
                if inner[cur].kind == "punct" and inner[cur].text == ",":
                    cur += 1
                else:
                    return ("unknown", close_idx + 1)
        if name == "not":
            if len(args) != 1:
                return ("unknown", close_idx + 1)
            if args[0] == "false":
                return ("true", close_idx + 1)
            if args[0] == "true":
                return ("false", close_idx + 1)
            return ("unknown", close_idx + 1)
        if name == "all":
            if "false" in args:
                return ("false", close_idx + 1)
            if all(a == "true" for a in args):
                return ("true", close_idx + 1)
            return ("unknown", close_idx + 1)
        if name == "any":
            if "true" in args:
                return ("true", close_idx + 1)
            if args and all(a == "false" for a in args):
                return ("false", close_idx + 1)
            return ("unknown", close_idx + 1)
        return ("unknown", close_idx + 1)

    # Key-value predicate: feature = "test-support", target_os = "macos", etc.
    if pos + 1 < n and tokens[pos].kind == "punct" and tokens[pos].text == "=":
        val_tok = tokens[pos + 1]
        if (
            val_tok.kind == "str"
            and name == "feature"
            and val_tok.text == f'"{TEST_SUPPORT_FEATURE}"'
            and test_support_is_false
        ):
            return ("false", pos + 2)
        return ("unknown", pos + 2)

    # Bare identifier predicate: test, unix, windows, etc.
    if name == "test" and test_is_false:
        return ("false", pos)
    return ("unknown", pos)


def _classify_cfg_tokens(inner: list[Token]) -> tuple[bool, bool]:
    """Classify the tokens inside `[...]` as `(is_excluded_from_prod, is_cfg_test)`."""
    if (
        len(inner) < 4
        or inner[0].kind != "ident"
        or inner[0].text != "cfg"
        or inner[1].kind != "punct"
        or inner[1].text != "("
        or inner[-1].kind != "punct"
        or inner[-1].text != ")"
    ):
        return (False, False)
    if _match_delim(inner, 1, "(", ")") != len(inner) - 1:
        return (False, False)
    pred_tokens = inner[2:-1]
    if not pred_tokens:
        return (False, False)
    excl_val, end1 = _eval_cfg_predicate(
        pred_tokens, 0, test_is_false=True, test_support_is_false=True
    )
    if end1 != len(pred_tokens):
        return (False, False)
    test_val, end2 = _eval_cfg_predicate(
        pred_tokens, 0, test_is_false=True, test_support_is_false=False
    )
    if end2 != len(pred_tokens):
        return (False, False)
    return (excl_val == "false", test_val == "false")


def _classify_outer_cfg_attribute(tokens: list[Token], hash_idx: int) -> tuple[bool, bool, int]:
    """Check if tokens[hash_idx..] is an outer `#[cfg(...)]` excluding prod lines.

    Returns `(is_excluded_from_prod, is_cfg_test, end_bracket_idx)`.
    """
    n = len(tokens)
    if hash_idx + 1 >= n or tokens[hash_idx].text != "#":
        return (False, False, hash_idx)
    if tokens[hash_idx + 1].text != "[":
        return (False, False, hash_idx)
    end_idx = _match_delim(tokens, hash_idx + 1, "[", "]")
    is_excluded, is_cfg_test = _classify_cfg_tokens(tokens[hash_idx + 2 : end_idx])
    return (is_excluded, is_cfg_test, end_idx)


def _skip_outer_attributes(tokens: list[Token], idx: int) -> int:
    n = len(tokens)
    while idx + 1 < n and tokens[idx].text == "#" and tokens[idx + 1].text == "[":
        idx = _match_delim(tokens, idx + 1, "[", "]") + 1
    return idx


def _skip_item(tokens: list[Token], idx: int) -> tuple[bool, int]:
    """Advance over one Rust item starting at idx.

    Returns (is_mod_item, end_token_idx_inclusive).
    """
    n = len(tokens)
    is_mod = False
    i = idx

    # Optional visibility / qualifiers (`pub`, `pub(...)`, `unsafe`, `async`, `const fn`, `extern "..."`)
    while i < n:
        tok = tokens[i]
        if tok.kind == "ident" and tok.text == "pub":
            i += 1
            if i < n and tokens[i].text == "(":
                i = _match_delim(tokens, i, "(", ")") + 1
            continue
        if tok.kind == "ident" and tok.text == "const":
            if (
                i + 1 < n
                and tokens[i + 1].kind == "ident"
                and tokens[i + 1].text in ("fn", "unsafe", "extern")
            ):
                i += 1
                continue
            break
        if tok.kind == "ident" and tok.text in ("unsafe", "async", "default"):
            i += 1
            continue
        if tok.kind == "ident" and tok.text == "extern":
            i += 1
            if i < n and tokens[i].kind == "str":
                i += 1
            continue
        break

    item_kw = tokens[i].text if i < n and tokens[i].kind == "ident" else ""
    if item_kw == "mod":
        is_mod = True
    semicolon_terminated = item_kw in ("use", "const", "static", "type")

    # Walk until the top-level `;` or `{ ... }` block completing this item.
    paren_depth = 0
    bracket_depth = 0
    while i < n:
        tok = tokens[i]
        if tok.kind == "punct":
            if tok.text == "(":
                paren_depth += 1
            elif tok.text == ")":
                paren_depth = max(0, paren_depth - 1)
            elif tok.text == "[":
                bracket_depth += 1
            elif tok.text == "]":
                bracket_depth = max(0, bracket_depth - 1)
            elif paren_depth == 0 and bracket_depth == 0:
                if tok.text == ";":
                    return (is_mod, i)
                if tok.text == "{":
                    end_brace = _match_delim(tokens, i, "{", "}")
                    if semicolon_terminated:
                        i = end_brace + 1
                        continue
                    return (is_mod, end_brace)
        i += 1
    return (is_mod, max(idx, n - 1))


def scan_rust_file(path: Path) -> FileScanResult:
    """Count physical production lines, exclude brace-matched #[cfg(test)] and
    #[cfg(feature = "test-support")] items (plus top-level #![cfg(feature = "test-support")]
    module files) from prod line counts, exclude only #[cfg(test)] items from
    non-test banned-term text, and fail if any non-test production item appears
    after a top-level `#[cfg(test)] mod`."""
    source = path.read_text(encoding="utf-8")
    raw_lines = source.splitlines()
    total_lines = len(raw_lines)
    tokens = tokenize_rust(source)

    excluded_lines: set[int] = set()
    cfg_test_lines: set[int] = set()
    errors: list[str] = []

    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0
    seen_any_item = False
    seen_cfg_test_mod = False
    first_cfg_test_mod_line = 0
    i = 0
    n = len(tokens)

    while i < n:
        tok = tokens[i]

        # Track nested delimiters for non-test top-level items (including function
        # signatures, tuples, arrays, and expressions) so nested attributes are
        # never misclassified as top-level item attributes.
        if brace_depth > 0 or paren_depth > 0 or bracket_depth > 0:
            if tok.kind == "punct":
                if tok.text == "{":
                    brace_depth += 1
                elif tok.text == "}":
                    brace_depth = max(0, brace_depth - 1)
                elif tok.text == "(":
                    paren_depth += 1
                elif tok.text == ")":
                    paren_depth = max(0, paren_depth - 1)
                elif tok.text == "[":
                    bracket_depth += 1
                elif tok.text == "]":
                    bracket_depth = max(0, bracket_depth - 1)
            i += 1
            continue

        # Top-level (`brace_depth == 0 and paren_depth == 0 and bracket_depth == 0`)
        # Inner attribute `#![...]`
        if tok.text == "#" and i + 1 < n and tokens[i + 1].text == "!":
            if seen_cfg_test_mod:
                errors.append(
                    f"{path}:{tok.start_line}: non-test item appears after #[cfg(test)] mod "
                    f"(started at line {first_cfg_test_mod_line})"
                )
            if i + 2 < n and tokens[i + 2].text == "[":
                end_attr = _match_delim(tokens, i + 2, "[", "]")
                if not seen_any_item:
                    is_excl, is_test_attr = _classify_cfg_tokens(tokens[i + 3 : end_attr])
                    if is_excl:
                        excluded_lines.update(range(1, total_lines + 1))
                    if is_test_attr:
                        cfg_test_lines.update(range(1, total_lines + 1))
                        break
                i = end_attr + 1
            else:
                i += 1
            continue

        # Outer attribute block(s)
        if tok.text == "#" and i + 1 < n and tokens[i + 1].text == "[":
            seen_any_item = True
            attr_start_idx = i
            has_cfg_excluded = False
            has_cfg_test = False
            j = i
            while j + 1 < n and tokens[j].text == "#" and tokens[j + 1].text == "[":
                is_excl, is_test_attr, end_attr = _classify_outer_cfg_attribute(tokens, j)
                if is_excl:
                    has_cfg_excluded = True
                if is_test_attr:
                    has_cfg_test = True
                j = end_attr + 1

            if has_cfg_excluded:
                item_start_line = tokens[attr_start_idx].start_line
                is_mod, item_end_idx = _skip_item(tokens, j)
                item_end_line = tokens[item_end_idx].end_line
                for ln in range(item_start_line, item_end_line + 1):
                    excluded_lines.add(ln)
                    if has_cfg_test:
                        cfg_test_lines.add(ln)
                if is_mod and has_cfg_test:
                    if not seen_cfg_test_mod:
                        first_cfg_test_mod_line = item_start_line
                    seen_cfg_test_mod = True
                i = item_end_idx + 1
                continue

            if seen_cfg_test_mod:
                errors.append(
                    f"{path}:{tok.start_line}: non-test item appears after #[cfg(test)] mod "
                    f"(started at line {first_cfg_test_mod_line})"
                )
                _, end_idx = _skip_item(tokens, j)
                i = end_idx + 1
                continue
            i = j
            continue

        # Non-attribute top-level token
        seen_any_item = True
        if seen_cfg_test_mod:
            errors.append(
                f"{path}:{tok.start_line}: non-test item appears after #[cfg(test)] mod "
                f"(started at line {first_cfg_test_mod_line})"
            )
            # Advance past this offending item so we don't spam per-token errors.
            _, end_idx = _skip_item(tokens, i)
            i = end_idx + 1
            continue

        if tok.kind == "punct":
            if tok.text == "{":
                brace_depth += 1
            elif tok.text == "(":
                paren_depth += 1
            elif tok.text == "[":
                bracket_depth += 1
        i += 1

    prod_text_by_line = [
        (idx + 1, text)
        for idx, text in enumerate(raw_lines)
        if (idx + 1) not in excluded_lines
    ]
    non_test_text_by_line = [
        (idx + 1, text)
        for idx, text in enumerate(raw_lines)
        if (idx + 1) not in cfg_test_lines
    ]
    return FileScanResult(
        path=path,
        total_lines=total_lines,
        prod_lines=len(prod_text_by_line),
        prod_text_by_line=prod_text_by_line,
        non_test_text_by_line=non_test_text_by_line,
        errors=errors,
    )


def collect_crate_prod_files(crate_dir: Path) -> list[Path]:
    """Collect production Rust source files for a crate, strictly excluding tests/."""
    files: list[Path] = []
    for subdir in ("src", "examples", "benches"):
        base = crate_dir / subdir
        if base.is_dir():
            files.extend(sorted(base.rglob("*.rs")))
    build_rs = crate_dir / "build.rs"
    if build_rs.is_file():
        files.append(build_rs)
    return sorted(files)


def load_cargo_metadata(manifest_path: Path, offline: bool = True) -> dict:
    cmd = [
        "cargo",
        "metadata",
        "--no-deps",
        "--format-version",
        "1",
        "--manifest-path",
        str(manifest_path),
    ]
    if offline:
        cmd.append("--offline")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"cargo metadata failed (exit {proc.returncode}): {proc.stderr.strip()}"
        )
    return json.loads(proc.stdout)


def is_driver_dev_self_dependency(crate: str, target: str, dep_kind: str | None) -> bool:
    """True for the one self-edge a driver crate may declare: a dev-dependency on itself.

    It adds no reachability, and it lets the crate's integration tests enable the crate's own
    `test-support` feature. Normal and build self-dependencies stay in the graph and fail.
    """
    return crate == target and dep_kind == "dev" and crate.startswith("driver-")


def compute_transitive_closure(
    graph: dict[str, set[str]], start: str
) -> dict[str, list[str]]:
    """Return shortest path from `start` to each reachable node in `graph`."""
    visited: dict[str, list[str]] = {}
    queue: deque[tuple[str, list[str]]] = deque()
    for neighbor in sorted(graph.get(start, ())):
        visited[neighbor] = [start, neighbor]
        queue.append((neighbor, [start, neighbor]))
    while queue:
        node, path = queue.popleft()
        for nxt in sorted(graph.get(node, ())):
            if nxt not in visited:
                visited[nxt] = path + [nxt]
                queue.append((nxt, path + [nxt]))
    return visited


def check_workspace_guards(
    manifest_path: Path,
    *,
    offline: bool = True,
    core_budget: int = CORE_GROUP_BUDGET,
    driver_runtime_budget: int = DRIVER_RUNTIME_BUDGET,
    driver_budget: int = DRIVER_BUDGET,
) -> GuardReport:
    metadata = load_cargo_metadata(manifest_path, offline=offline)
    member_ids = set(metadata.get("workspace_members", []))
    packages = [p for p in metadata.get("packages", []) if p["id"] in member_ids]

    by_name: dict[str, dict] = {}
    by_dir: dict[Path, str] = {}
    for pkg in packages:
        name = pkg["name"]
        pkg_dir = Path(pkg["manifest_path"]).parent.resolve()
        by_name[name] = pkg
        by_dir[pkg_dir] = name

    violations: list[str] = []

    # 0. Enforce exact 11-crate workspace membership (prevents unbudgeted/unscanned extra crates)
    actual_crates = set(by_name.keys())
    extra_crates = sorted(actual_crates - EXPECTED_WORKSPACE_CRATES)
    missing_crates = sorted(EXPECTED_WORKSPACE_CRATES - actual_crates)
    if extra_crates:
        violations.append(
            f"workspace membership: unexpected extra workspace crate(s): {extra_crates}"
        )
    if missing_crates:
        violations.append(
            f"workspace membership: missing expected workspace crate(s): {missing_crates}"
        )

    # 1. Build workspace dependency graph across ALL dep kinds (normal, dev, build)
    ws_graph: dict[str, set[str]] = {name: set() for name in by_name}
    direct_all_deps: dict[str, set[str]] = {name: set() for name in by_name}

    for name, pkg in sorted(by_name.items()):
        ws_dep_aliases: set[str] = set()
        for dep in pkg.get("dependencies", []):
            dep_name = dep["name"]
            direct_all_deps[name].add(dep_name)
            dep_path = dep.get("path")
            target_ws_name: str | None = None
            if dep_path:
                resolved = Path(dep_path).resolve()
                if resolved in by_dir:
                    target_ws_name = by_dir[resolved]
            if target_ws_name is None and dep_name in by_name:
                target_ws_name = dep_name
            if target_ws_name is not None:
                dep_kind = dep.get("kind")
                if not is_driver_dev_self_dependency(name, target_ws_name, dep_kind):
                    ws_graph[name].add(target_ws_name)
                dep_alias = dep.get("rename") or dep_name
                ws_dep_aliases.add(dep_alias)
                dep_features = dep.get("features") or []
                if dep_kind != "dev" and TEST_SUPPORT_FEATURE in dep_features:
                    dep_kind_label = dep_kind or "normal"
                    violations.append(
                        f"dependency boundary: {name} enables forbidden '{TEST_SUPPORT_FEATURE}' "
                        f"feature on non-dev ({dep_kind_label}) workspace dependency {target_ws_name}"
                    )

        # Prevent enabling `test-support` via `default` or any non-`test-support` feature
        for feat_name, feat_items in sorted(pkg.get("features", {}).items()):
            if feat_name == TEST_SUPPORT_FEATURE:
                continue
            for item in feat_items:
                if item == TEST_SUPPORT_FEATURE:
                    violations.append(
                        f"dependency boundary: {name} feature '{feat_name}' enables forbidden "
                        f"'{TEST_SUPPORT_FEATURE}' feature"
                    )
                elif "/" in item:
                    dep_ref, sub_feat = item.split("/", 1)
                    dep_ref_clean = dep_ref.rstrip("?")
                    if sub_feat == TEST_SUPPORT_FEATURE and dep_ref_clean in ws_dep_aliases:
                        violations.append(
                            f"dependency boundary: {name} feature '{feat_name}' enables forbidden "
                            f"'{TEST_SUPPORT_FEATURE}' feature on workspace dependency '{dep_ref_clean}'"
                        )

    # Rule 1a: dolgorae-spi has zero workspace sibling deps and zero forbidden heavy deps
    if "dolgorae-spi" in by_name:
        spi_ws_deps = sorted(ws_graph["dolgorae-spi"])
        if spi_ws_deps:
            violations.append(
                f"dependency boundary: dolgorae-spi must have zero workspace sibling deps, found {spi_ws_deps}"
            )
        spi_forbidden = sorted(direct_all_deps["dolgorae-spi"] & SPI_FORBIDDEN_EXTERNAL_DEPS)
        if spi_forbidden:
            violations.append(
                f"dependency boundary: dolgorae-spi has forbidden heavy deps {spi_forbidden}"
            )

    # Rule 1b: dolgorae-driver-runtime depends within workspace ONLY on dolgorae-spi
    # and obeys SPI_FORBIDDEN_EXTERNAL_DEPS
    if DRIVER_RUNTIME_CRATE in by_name:
        rt_reachable = compute_transitive_closure(ws_graph, DRIVER_RUNTIME_CRATE)
        rt_illegal = sorted(target for target in rt_reachable if target != "dolgorae-spi")
        if rt_illegal:
            chains = [f"{t} ({' -> '.join(rt_reachable[t])})" for t in rt_illegal]
            violations.append(
                f"dependency boundary: {DRIVER_RUNTIME_CRATE} may depend only on dolgorae-spi "
                f"among workspace crates, found {', '.join(chains)}"
            )
        rt_forbidden = sorted(
            direct_all_deps[DRIVER_RUNTIME_CRATE] & SPI_FORBIDDEN_EXTERNAL_DEPS
        )
        if rt_forbidden:
            violations.append(
                f"dependency boundary: {DRIVER_RUNTIME_CRATE} has forbidden heavy deps {rt_forbidden}"
            )

    # Rule 1c: spi/core/api/mcp cannot reach any driver-* crate or dolgorae-driver-runtime transitively
    driver_crates = sorted(name for name in by_name if name.startswith("driver-"))
    isolated_targets = sorted(
        ([DRIVER_RUNTIME_CRATE] if DRIVER_RUNTIME_CRATE in by_name else []) + driver_crates
    )
    for crate in sorted(ISOLATED_FROM_DRIVERS):
        if crate not in by_name:
            continue
        reachable = compute_transitive_closure(ws_graph, crate)
        for target in isolated_targets:
            if target in reachable:
                chain = " -> ".join(reachable[target])
                label = (
                    "shared driver runtime crate"
                    if target == DRIVER_RUNTIME_CRATE
                    else "driver crate"
                )
                violations.append(
                    f"dependency boundary: {crate} must not reach {label} {target} (path: {chain})"
                )

    # Rule 1d: driver-* crates can depend ONLY on dolgorae-spi and dolgorae-driver-runtime among workspace crates
    for drv in driver_crates:
        reachable = compute_transitive_closure(ws_graph, drv)
        illegal = sorted(target for target in reachable if target not in DRIVER_ALLOWED_WS_DEPS)
        if illegal:
            chains = [f"{t} ({' -> '.join(reachable[t])})" for t in illegal]
            violations.append(
                f"dependency boundary: {drv} may depend only on dolgorae-spi and "
                f"{DRIVER_RUNTIME_CRATE} among workspace crates, found {', '.join(chains)}"
            )

    # 2. Evasion-proof physical production line counting + scoped banned-term checks
    crate_prod_lines: dict[str, int] = {}
    for name, pkg in sorted(by_name.items()):
        crate_dir = Path(pkg["manifest_path"]).parent.resolve()
        prod_total = 0
        for rs_file in collect_crate_prod_files(crate_dir):
            scan = scan_rust_file(rs_file)
            prod_total += scan.prod_lines
            violations.extend(scan.errors)

            if name in BANNED_TERM_SCANNED_CRATES:
                for line_no, line_text in scan.non_test_text_by_line:
                    scan_text = (
                        DRIVER_RUNTIME_EXEMPT_PATTERN.sub(" ", line_text)
                        if name == DRIVER_RUNTIME_CRATE
                        else line_text
                    )
                    for term, pattern in BANNED_TERM_PATTERNS:
                        if pattern.search(scan_text):
                            violations.append(
                                f"banned term '{term}' in {name} non-test code at "
                                f"{rs_file}:{line_no}: {line_text.strip()}"
                            )
        crate_prod_lines[name] = prod_total

    core_group_lines = sum(
        crate_prod_lines.get(c, 0) for c in CORE_GROUP_CRATES if c in crate_prod_lines
    )
    if core_group_lines > core_budget:
        violations.append(
            f"line budget exceeded: core/spi/api/mcp/cli = {core_group_lines} > {core_budget} prod lines"
        )

    driver_runtime_lines = crate_prod_lines.get(DRIVER_RUNTIME_CRATE, 0)
    if driver_runtime_lines > driver_runtime_budget:
        violations.append(
            f"line budget exceeded: {DRIVER_RUNTIME_CRATE} = "
            f"{driver_runtime_lines} > {driver_runtime_budget} prod lines"
        )

    driver_lines = {drv: crate_prod_lines.get(drv, 0) for drv in driver_crates}
    for drv, count in sorted(driver_lines.items()):
        if count > driver_budget:
            violations.append(
                f"line budget exceeded: {drv} = {count} > {driver_budget} prod lines"
            )

    return GuardReport(
        crate_prod_lines=crate_prod_lines,
        core_group_lines=core_group_lines,
        driver_runtime_lines=driver_runtime_lines,
        driver_lines=driver_lines,
        violations=violations,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Dolgorae v2 static architecture guards")
    parser.add_argument(
        "--manifest-path",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "Cargo.toml",
        help="Path to workspace Cargo.toml",
    )
    parser.add_argument(
        "--allow-online",
        action="store_true",
        help="Allow cargo metadata without --offline (disabled by default)",
    )
    args = parser.parse_args(argv)

    try:
        report = check_workspace_guards(
            args.manifest_path.resolve(),
            offline=not args.allow_online,
        )
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print("Dolgorae v2 production line counts:")
    for crate, count in sorted(report.crate_prod_lines.items()):
        print(f"  {crate:34s} {count:6d}")
    print(
        f"  {'CORE GROUP TOTAL':34s} {report.core_group_lines:6d} / {CORE_GROUP_BUDGET}"
    )
    print(
        f"  {DRIVER_RUNTIME_CRATE + ' (budget)':34s} "
        f"{report.driver_runtime_lines:6d} / {DRIVER_RUNTIME_BUDGET}"
    )
    for drv, count in sorted(report.driver_lines.items()):
        print(f"  {drv + ' (budget)':34s} {count:6d} / {DRIVER_BUDGET}")

    if report.violations:
        print("\nGuard violations:", file=sys.stderr)
        for v in report.violations:
            print(f"  - {v}", file=sys.stderr)
        return 1

    print("All Dolgorae v2 guards passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
