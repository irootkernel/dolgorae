#!/usr/bin/env python3
"""Offline unit tests for tools/check_v2_guards.py.

All negative fixtures are created exclusively inside tempfile.TemporaryDirectory()
outside the repository tree and require zero network access.
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

TOOLS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TOOLS_DIR.parent
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import check_v2_guards as guards  # noqa: E402


def _write_minimal_workspace(
    root: Path,
    *,
    spi_deps: str = "",
    spi_features: str = "test-support = []\n",
    core_deps: str = 'dolgorae-spi = { path = "../dolgorae-spi" }\n',
    core_dev_deps: str = "",
    core_build_deps: str = "",
    core_features: str = "",
    core_extra_toml: str = "",
    api_deps: str = 'dolgorae-core = { path = "../dolgorae-core" }\n',
    runtime_deps: str = 'dolgorae-spi = { path = "../../dolgorae-spi" }\n',
    runtime_dev_deps: str = "",
    runtime_features: str = "test-support = []\n",
    driver_deps: str = 'dolgorae-spi = { path = "../../dolgorae-spi" }\n',
    driver_dev_deps: str = "",
    core_src: str = "pub fn ok() -> u32 { 1 }\n",
    mcp_src: str = "pub fn mcp() {}\n",
    runtime_src: str = "pub fn frame() {}\n",
    driver_src: str = 'pub fn id() -> &\'static str { "mock" }\n',
    extra_crates: dict[str, tuple[str, str]] | None = None,
    extra_files: dict[str, str] | None = None,
    omit_crates: set[str] | None = None,
) -> Path:
    """Create a self-contained offline 11-crate Cargo workspace in a temp directory."""
    omit = omit_crates or set()
    crates: dict[str, tuple[str, str]] = {
        "crates/dolgorae-spi": (
            f'[package]\nname = "dolgorae-spi"\nversion = "0.1.0"\nedition = "2024"\n\n'
            f"[features]\n{spi_features}\n"
            f"[dependencies]\n{spi_deps}",
            "pub struct Spec;\n",
        ),
        "crates/dolgorae-core": (
            f'[package]\nname = "dolgorae-core"\nversion = "0.1.0"\nedition = "2024"\n\n'
            f"[features]\n{core_features}\n"
            f"[dependencies]\n{core_deps}\n"
            f"[dev-dependencies]\n{core_dev_deps}\n"
            f"[build-dependencies]\n{core_build_deps}\n"
            f"{core_extra_toml}",
            core_src,
        ),
        "crates/dolgorae-api": (
            f'[package]\nname = "dolgorae-api"\nversion = "0.1.0"\nedition = "2024"\n\n'
            f"[dependencies]\n{api_deps}",
            "pub fn route() {}\n",
        ),
        "crates/dolgorae-mcp": (
            '[package]\nname = "dolgorae-mcp"\nversion = "0.1.0"\nedition = "2024"\n\n'
            '[dependencies]\ndolgorae-core = { path = "../dolgorae-core" }\n',
            mcp_src,
        ),
        "crates/dolgorae-cli": (
            '[package]\nname = "dolgorae-cli"\nversion = "0.1.0"\nedition = "2024"\n\n'
            '[dependencies]\ndolgorae-core = { path = "../dolgorae-core" }\n'
            'driver-codex-app = { path = "../drivers/driver-codex-app" }\n',
            "pub fn cli() {}\n",
        ),
        "crates/drivers/dolgorae-driver-runtime": (
            f'[package]\nname = "dolgorae-driver-runtime"\nversion = "0.1.0"\nedition = "2024"\n\n'
            f"[features]\n{runtime_features}\n"
            f"[dependencies]\n{runtime_deps}\n"
            f"[dev-dependencies]\n{runtime_dev_deps}",
            runtime_src,
        ),
        "crates/drivers/driver-codex-app": (
            f'[package]\nname = "driver-codex-app"\nversion = "0.1.0"\nedition = "2024"\n\n'
            f"[dependencies]\n{driver_deps}\n"
            f"[dev-dependencies]\n{driver_dev_deps}",
            driver_src,
        ),
        "crates/drivers/driver-claude-wire": (
            '[package]\nname = "driver-claude-wire"\nversion = "0.1.0"\nedition = "2024"\n\n'
            '[dependencies]\ndolgorae-spi = { path = "../../dolgorae-spi" }\n',
            'pub fn id() -> &\'static str { "claude-wire" }\n',
        ),
        "crates/drivers/driver-agy-acp": (
            '[package]\nname = "driver-agy-acp"\nversion = "0.1.0"\nedition = "2024"\n\n'
            '[dependencies]\ndolgorae-spi = { path = "../../dolgorae-spi" }\n',
            'pub fn id() -> &\'static str { "agy-acp" }\n',
        ),
        "crates/drivers/driver-grok-acp": (
            '[package]\nname = "driver-grok-acp"\nversion = "0.1.0"\nedition = "2024"\n\n'
            '[dependencies]\ndolgorae-spi = { path = "../../dolgorae-spi" }\n',
            'pub fn id() -> &\'static str { "grok-acp" }\n',
        ),
        "crates/drivers/driver-zcode-app": (
            '[package]\nname = "driver-zcode-app"\nversion = "0.1.0"\nedition = "2024"\n\n'
            '[dependencies]\ndolgorae-spi = { path = "../../dolgorae-spi" }\n',
            'pub fn id() -> &\'static str { "zcode-app" }\n',
        ),
    }

    for omitted in omit:
        crates.pop(omitted, None)
    if extra_crates:
        crates.update(extra_crates)

    members_toml = ",\n".join(f'    "{rel}"' for rel in crates)
    (root / "Cargo.toml").write_text(
        f'[workspace]\nresolver = "3"\nmembers = [\n{members_toml},\n]\n',
        encoding="utf-8",
    )

    for rel, (manifest, src) in crates.items():
        pkg_dir = root / rel
        (pkg_dir / "src").mkdir(parents=True, exist_ok=True)
        (pkg_dir / "Cargo.toml").write_text(manifest, encoding="utf-8")
        (pkg_dir / "src" / "lib.rs").write_text(src, encoding="utf-8")

    if extra_files:
        for rel_path, content in extra_files.items():
            dest = root / rel_path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(content, encoding="utf-8")

    return root / "Cargo.toml"


class TestCheckV2Guards(unittest.TestCase):
    def test_real_repository_passes_offline(self) -> None:
        self.assertEqual(guards.CORE_GROUP_BUDGET, 22_000)
        self.assertEqual(guards.DRIVER_RUNTIME_BUDGET, 2_000)
        self.assertEqual(guards.DRIVER_BUDGET, 5_000)
        self.assertEqual(len(guards.EXPECTED_WORKSPACE_CRATES), 11)

        report = guards.check_workspace_guards(REPO_ROOT / "Cargo.toml", offline=True)
        self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")
        self.assertEqual(set(report.crate_prod_lines.keys()), guards.EXPECTED_WORKSPACE_CRATES)
        self.assertGreater(report.crate_prod_lines["dolgorae-spi"], 100)
        self.assertLessEqual(report.core_group_lines, guards.CORE_GROUP_BUDGET)
        self.assertIn(guards.DRIVER_RUNTIME_CRATE, report.crate_prod_lines)
        self.assertNotIn(guards.DRIVER_RUNTIME_CRATE, report.driver_lines)
        self.assertLessEqual(report.driver_runtime_lines, guards.DRIVER_RUNTIME_BUDGET)
        for drv in (
            "driver-codex-app",
            "driver-claude-wire",
            "driver-agy-acp",
            "driver-grok-acp",
            "driver-zcode-app",
        ):
            self.assertIn(drv, report.driver_lines)
            self.assertLessEqual(report.driver_lines[drv], guards.DRIVER_BUDGET)

    def test_rejects_unknown_extra_workspace_crate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_crates={
                    "crates/dolgorae-util": (
                        '[package]\nname = "dolgorae-util"\nversion = "0.1.0"\nedition = "2024"\n',
                        "pub fn hidden() {}\n",
                    )
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("unexpected extra workspace crate(s): ['dolgorae-util']", joined)

    def test_rejects_missing_expected_workspace_crate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                omit_crates={"crates/drivers/driver-agy-acp"},
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("missing expected workspace crate(s): ['driver-agy-acp']", joined)

        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                omit_crates={"crates/drivers/dolgorae-driver-runtime"},
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "missing expected workspace crate(s): ['dolgorae-driver-runtime']",
                joined,
            )

    def test_rejects_core_to_driver_and_runtime_transitive_reachability(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_dev_deps='driver-codex-app = { path = "../drivers/driver-codex-app" }\n',
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("dolgorae-core must not reach driver crate driver-codex-app", joined)
            # api depends on core, so transitive closure must also catch dolgorae-api -> driver
            self.assertIn("dolgorae-api must not reach driver crate driver-codex-app", joined)

        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_dev_deps=(
                    'dolgorae-driver-runtime = { path = "../drivers/dolgorae-driver-runtime" }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "dolgorae-core must not reach shared driver runtime crate dolgorae-driver-runtime",
                joined,
            )
            self.assertIn(
                "dolgorae-api must not reach shared driver runtime crate dolgorae-driver-runtime",
                joined,
            )
            self.assertIn(
                "dolgorae-mcp must not reach shared driver runtime crate dolgorae-driver-runtime",
                joined,
            )

    def test_driver_dependencies_allow_spi_and_runtime_only(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                driver_deps=(
                    'dolgorae-spi = { path = "../../dolgorae-spi" }\n'
                    'dolgorae-driver-runtime = { path = "../dolgorae-driver-runtime" }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                driver_deps=(
                    'dolgorae-spi = { path = "../../dolgorae-spi" }\n'
                    'dolgorae-core = { path = "../../dolgorae-core" }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "driver-codex-app may depend only on dolgorae-spi and dolgorae-driver-runtime",
                joined,
            )

        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                driver_deps=(
                    'dolgorae-spi = { path = "../../dolgorae-spi" }\n'
                    'driver-agy-acp = { path = "../driver-agy-acp" }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "driver-codex-app may depend only on dolgorae-spi and dolgorae-driver-runtime",
                joined,
            )
            self.assertIn("driver-agy-acp", joined)

    def test_driver_self_dependency_is_allowed_only_as_dev_dependency(self) -> None:
        # Allowed: the crate's own integration tests enable its `test-support` feature.
        self_dep = 'driver-codex-app = { path = ".", features = ["test-support"] }\n'
        features = "\n[features]\ntest-support = []\n"
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp), driver_dev_deps=self_dep + features
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        # Normal and build self-dependencies fail, with and without the feature.
        for label, table in (("normal", "dependencies"), ("build", "build-dependencies")):
            for with_feature in (False, True):
                with self.subTest(kind=label, with_feature=with_feature):
                    dep = self_dep if with_feature else 'driver-codex-app = { path = "." }\n'
                    if table == "dependencies":
                        deps = {
                            "driver_deps": 'dolgorae-spi = { path = "../../dolgorae-spi" }\n' + dep,
                            "driver_dev_deps": features,
                        }
                    else:
                        deps = {"driver_dev_deps": f"\n[{table}]\n{dep}{features}"}
                    with tempfile.TemporaryDirectory() as tmp:
                        manifest = _write_minimal_workspace(Path(tmp), **deps)
                        report = guards.check_workspace_guards(manifest, offline=True)
                        joined = "\n".join(report.violations)
                        self.assertIn(
                            "driver-codex-app may depend only on dolgorae-spi and "
                            "dolgorae-driver-runtime among workspace crates, found driver-codex-app",
                            joined,
                        )
                        if with_feature:
                            self.assertIn(
                                f"feature on non-dev ({label}) workspace dependency driver-codex-app",
                                joined,
                            )

        # The exception covers only the crate itself, and only driver crates.
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp), driver_dev_deps='driver-agy-acp = { path = "../driver-agy-acp" }\n'
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertIn("found driver-agy-acp", "\n".join(report.violations))
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp), runtime_dev_deps='dolgorae-driver-runtime = { path = "." }\n'
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertIn(
                "dolgorae-driver-runtime may depend only on dolgorae-spi among workspace crates",
                "\n".join(report.violations),
            )

    def test_rejects_driver_runtime_illegal_ws_and_forbidden_external_deps(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                runtime_deps=(
                    'dolgorae-spi = { path = "../../dolgorae-spi" }\n'
                    'dolgorae-core = { path = "../../dolgorae-core" }\n'
                    'rusqlite = "0.37"\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "dolgorae-driver-runtime may depend only on dolgorae-spi among workspace crates",
                joined,
            )
            self.assertIn(
                "dolgorae-driver-runtime has forbidden heavy deps ['rusqlite']",
                joined,
            )

        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                runtime_dev_deps='driver-codex-app = { path = "../driver-codex-app" }\n',
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "dolgorae-driver-runtime may depend only on dolgorae-spi among workspace crates",
                joined,
            )
            self.assertIn("driver-codex-app", joined)

    def test_rejects_spi_sibling_and_forbidden_heavy_dep(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                spi_deps='dolgorae-core = { path = "../dolgorae-core" }\nrusqlite = "0.37"\n',
                core_deps="",
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("dolgorae-spi must have zero workspace sibling deps", joined)
            self.assertIn("dolgorae-spi has forbidden heavy deps ['rusqlite']", joined)

    def test_forbids_test_support_feature_on_non_dev_workspace_deps(self) -> None:
        # Allowed: dev-dependencies enabling test-support + test-support forwarding
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_dev_deps=(
                    'dolgorae-spi = { path = "../dolgorae-spi", features = ["test-support"] }\n'
                ),
                runtime_features='test-support = ["dolgorae-spi/test-support"]\n',
                driver_dev_deps=(
                    'dolgorae-driver-runtime = { path = "../dolgorae-driver-runtime", '
                    'features = ["test-support"] }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        # Rejected: normal dependency enabling test-support
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                driver_deps=(
                    'dolgorae-spi = { path = "../../dolgorae-spi" }\n'
                    'dolgorae-driver-runtime = { path = "../dolgorae-driver-runtime", '
                    'features = ["test-support"] }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "driver-codex-app enables forbidden 'test-support' feature on non-dev (normal) "
                "workspace dependency dolgorae-driver-runtime",
                joined,
            )

        # Rejected: build-dependency enabling test-support
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_build_deps=(
                    'dolgorae-spi = { path = "../dolgorae-spi", features = ["test-support"] }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "dolgorae-core enables forbidden 'test-support' feature on non-dev (build) "
                "workspace dependency dolgorae-spi",
                joined,
            )

        # Rejected: non-test-support feature forwarding test-support or default = ["test-support"]
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_features='default = ["dolgorae-spi/test-support"]\n',
                runtime_features='default = ["test-support"]\ntest-support = []\n',
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "dolgorae-core feature 'default' enables forbidden 'test-support' feature "
                "on workspace dependency 'dolgorae-spi'",
                joined,
            )
            self.assertIn(
                "dolgorae-driver-runtime feature 'default' enables forbidden 'test-support' feature",
                joined,
            )

        # Rejected: weak dep?/test-support feature forwarding and target-specific non-dev dep
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_deps='dolgorae-spi = { path = "../dolgorae-spi", optional = true }\n',
                core_features='sneaky = ["dolgorae-spi?/test-support"]\n',
                core_extra_toml=(
                    '[target.\'cfg(unix)\'.dependencies]\n'
                    'dolgorae-spi = { path = "../dolgorae-spi", features = ["test-support"] }\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn(
                "dolgorae-core feature 'sneaky' enables forbidden 'test-support' feature "
                "on workspace dependency 'dolgorae-spi'",
                joined,
            )
            self.assertIn(
                "dolgorae-core enables forbidden 'test-support' feature on non-dev (normal) "
                "workspace dependency dolgorae-spi",
                joined,
            )

    def test_excludes_cfg_test_support_items_from_budget_while_scanning_banned_terms(self) -> None:
        # Clean file: #[cfg(feature = "test-support")] module before prod code and #[cfg(test)] mod
        clean_src = """#[cfg(feature = "test-support")]
pub mod test_support {
    pub fn mock_helper() -> &'static str {
        "provider-neutral mock"
    }
}

#[cfg(all(unix, feature = "test-support"))]
pub fn unix_test_helper() {
    let _ = "neutral-unix-helper";
}

#[cfg(any(test, feature = "test-support"))]
pub fn shared_test_helper() {}

#[cfg(feature = "test-support")]
use crate::{ok as _reexported};

pub fn ok() -> u32 { 1 }

#[cfg(test)]
mod tests {
    #[test]
    fn works() {
        assert_eq!(super::ok(), 1);
    }
}
"""
        conformance_file = (
            '#![cfg(feature = "test-support")]\n'
            + "\n".join(f"pub fn case_{i}() {{}}" for i in range(1_600))
            + "\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_src=clean_src,
                extra_files={
                    "crates/drivers/dolgorae-driver-runtime/src/conformance.rs": conformance_file
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")
            # Only blank separator lines + `pub fn ok() -> u32 { 1 }` remain in core_src
            self.assertLess(report.crate_prod_lines["dolgorae-core"], 10)
            # Inner `#![cfg(feature = "test-support")]` module contributes 0 prod lines
            self.assertEqual(report.driver_runtime_lines, 1)

        # Banned terms inside #[cfg(feature = "test-support")] inline module and
        # #![cfg(feature = "test-support")] module file MUST STILL BE REJECTED
        # (ADR-002 Decision 2 limits test-support exclusion to line budgets only),
        # while their lines remain excluded from prod line counts.
        leaking_test_support_core = """#[cfg(feature = "test-support")]
pub mod test_support {
    pub fn mock_helper() -> &'static str {
        "codex thread/start"
    }
}

pub fn ok() -> u32 { 1 }
"""
        leaking_conformance_file = (
            '#![cfg(feature = "test-support")]\n'
            'pub const REJECTED_TOKEN: &str = "CLAUDE_API_KEY";\n'
            'pub const LEAKED: &str = "codex thread/start";\n'
            + "\n".join(f"pub fn case_{i}() {{}}" for i in range(1_600))
            + "\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_src=leaking_test_support_core,
                extra_files={
                    "crates/drivers/dolgorae-driver-runtime/src/conformance.rs": (
                        leaking_conformance_file
                    )
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("banned term 'codex' in dolgorae-core", joined)
            self.assertIn("banned term 'thread/' in dolgorae-core", joined)
            self.assertIn("banned term 'codex' in dolgorae-driver-runtime", joined)
            self.assertIn("banned term 'thread/' in dolgorae-driver-runtime", joined)
            self.assertIn("banned term 'claude' in dolgorae-driver-runtime", joined)
            # Budget exclusion still holds even when banned-term violations are reported
            self.assertLess(report.crate_prod_lines["dolgorae-core"], 5)
            self.assertEqual(report.driver_runtime_lines, 1)

        # Nested #[cfg(test)] inside function parameter list must not swallow the function body
        param_cfg_src = """pub fn f(
    #[cfg(test)] _t: (),
    cmd: &str,
) {
    let _ = (cmd, "codex");
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), core_src=param_cfg_src)
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("banned term 'codex' in dolgorae-core", joined)
            self.assertEqual(
                report.crate_prod_lines["dolgorae-core"],
                len(param_cfg_src.splitlines()),
            )

        # Negated / OR-with-prod cfg attributes MUST NOT be excluded from prod counts
        evasion_cfg_src = """#[cfg(not(feature = "test-support"))]
pub fn prod_only_a() -> u32 {
    1
}

#[cfg(any(unix, feature = "test-support"))]
pub fn prod_on_unix() -> u32 {
    2
}

#[cfg(all(not(feature = "test-support"), unix))]
pub fn prod_all_not() -> u32 {
    3
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), core_src=evasion_cfg_src)
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")
            self.assertEqual(
                report.crate_prod_lines["dolgorae-core"],
                len(evasion_cfg_src.splitlines()),
            )

        # Regular prod item after #[cfg(test)] mod STILL fails even when test-support mod exists
        sneaky_after_test = """#[cfg(feature = "test-support")]
pub mod mock_helpers {
    pub fn helper() {}
}

pub fn ok() -> u32 { 1 }

#[cfg(test)]
mod tests {
    #[test]
    fn inside() {}
}

pub fn snuck_after_tests() -> u32 { 2 }
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), core_src=sneaky_after_test)
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("non-test item appears after #[cfg(test)] mod", joined)

    def test_rejects_non_test_code_after_cfg_test_mod(self) -> None:
        evasive_src = """pub fn before() -> u32 { 1 }

#[cfg(test)]
mod tests {
    #[test]
    fn inside() {
        assert_eq!(1, 1);
    }
}

pub fn snuck_after_tests() -> u32 { 2 }
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), core_src=evasive_src)
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("non-test item appears after #[cfg(test)] mod", joined)

    def test_rejects_line_budget_overflow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            exact_driver = "\n".join(f"// line {i}" for i in range(5_000)) + "\n"
            manifest = _write_minimal_workspace(Path(tmp), driver_src=exact_driver)
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        with tempfile.TemporaryDirectory() as tmp:
            oversized_driver = "\n".join(f"// line {i}" for i in range(5_001)) + "\n"
            manifest = _write_minimal_workspace(Path(tmp), driver_src=oversized_driver)
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertIn(
                "line budget exceeded: driver-codex-app = 5001 > 5000",
                "\n".join(report.violations),
            )

        with tempfile.TemporaryDirectory() as tmp:
            exact_runtime = "\n".join(f"// line {i}" for i in range(2_000)) + "\n"
            manifest = _write_minimal_workspace(Path(tmp), runtime_src=exact_runtime)
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")
            self.assertEqual(report.driver_runtime_lines, 2_000)

        with tempfile.TemporaryDirectory() as tmp:
            oversized_runtime = "\n".join(f"// line {i}" for i in range(2_001)) + "\n"
            manifest = _write_minimal_workspace(Path(tmp), runtime_src=oversized_runtime)
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("line budget exceeded: dolgorae-driver-runtime = 2001 > 2000", joined)
            # Runtime crate must not be double-counted into core_group_lines
            self.assertLess(report.core_group_lines, 50)

        with tempfile.TemporaryDirectory() as tmp:
            oversized_core = "\n".join(f"// line {i}" for i in range(50)) + "\n"
            manifest = _write_minimal_workspace(Path(tmp), core_src=oversized_core)
            report = guards.check_workspace_guards(manifest, offline=True, core_budget=20)
            joined = "\n".join(report.violations)
            self.assertIn("line budget exceeded: core/spi/api/mcp/cli", joined)

    def test_rejects_banned_terms_in_non_test_code_only(self) -> None:
        leaking_src = """pub fn leak() -> &'static str {
    "thread/start via ControllerKind"
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), core_src=leaking_src)
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("banned term 'thread/'", joined)
            self.assertIn("banned term 'ControllerKind'", joined)

        # `grok` banned-term guard (ADR-004 Decision 2): rejects word-boundary `grok` in core
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp), core_src='pub const DRIVER: &str = "grok-acp";\n'
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("banned term 'grok' in dolgorae-core", joined)

        # `zcode` stays banned in every isolated crate (ADR-005), in any position of a word
        for crate_arg, crate in (("core_src", "dolgorae-core"), ("runtime_src", "dolgorae-driver-runtime")):
            for leak in ('pub const D: &str = "zcode-app";\n', "pub fn zcode_home() {}\n"):
                with self.subTest(crate=crate, leak=leak.strip()):
                    with tempfile.TemporaryDirectory() as tmp:
                        manifest = _write_minimal_workspace(Path(tmp), **{crate_arg: leak})
                        report = guards.check_workspace_guards(manifest, offline=True)
                        self.assertIn(
                            f"banned term 'zcode' in {crate}", "\n".join(report.violations)
                        )

        # Narrow word-boundary `\bgrok\b` (ADR-004 Decision 2) intentionally allows
        # suffixed words and identifier-joined tokens (`_` is a word character in Python `re`)
        for allowed_src in (
            'pub const WORD: &str = "grokking";\n',
            'pub const IDENT_SNAKE: &str = "grok_helper";\n',
            'pub const IDENT_CAMEL: &str = "GrokHelper";\n',
        ):
            with self.subTest(allowed_src=allowed_src.strip()):
                with tempfile.TemporaryDirectory() as tmp:
                    manifest = _write_minimal_workspace(Path(tmp), core_src=allowed_src)
                    report = guards.check_workspace_guards(manifest, offline=True)
                    self.assertEqual(
                        report.violations, [], f"unexpected violations: {report.violations}"
                    )

        # Terms inside trailing #[cfg(test)] mod must not trigger false positives
        clean_prod_with_test_ref = """pub fn clean() -> u32 { 42 }

#[cfg(test)]
mod tests {
    #[test]
    fn mentions_wire_example() {
        let _ = "codex thread/start";
    }
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), core_src=clean_prod_with_test_ref)
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

    def test_driver_runtime_banned_terms_reject_claude_api_key(self) -> None:
        # Provider-neutral env keys remain allowed in dolgorae-driver-runtime.
        neutral_runtime_src = """pub const ENV_KEYS: &[&str] = &[
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
];
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), runtime_src=neutral_runtime_src)
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        # Exact CLAUDE_API_KEY token is now rejected in both dolgorae-driver-runtime and dolgorae-core.
        claude_key_src = 'pub const KEY: &str = "CLAUDE_API_KEY";\n'
        for crate_arg, crate_name in (
            ("runtime_src", "dolgorae-driver-runtime"),
            ("core_src", "dolgorae-core"),
        ):
            with self.subTest(crate=crate_name):
                with tempfile.TemporaryDirectory() as tmp:
                    manifest = _write_minimal_workspace(Path(tmp), **{crate_arg: claude_key_src})
                    report = guards.check_workspace_guards(manifest, offline=True)
                    joined = "\n".join(report.violations)
                    self.assertIn(f"banned term 'claude' in {crate_name}", joined)

        # Other variants in dolgorae-driver-runtime MUST ALSO FAIL (including same-line mixes)
        bad_runtime_cases = [
            'pub const A: &str = "claude";\n',
            'pub const B: &str = "CLAUDE_BIN";\n',
            'pub const C: &str = "claude-wire";\n',
            'pub const D: &str = "claude_api_key";\n',
            'pub const E: &str = "MY_CLAUDE_API_KEY";\n',
            'pub const F: (&str, &str) = ("CLAUDE_API_KEY", "claude");\n',
            'pub const G: &str = "codex";\n',
            'pub const H: &str = "app-server";\n',
            'pub const I: &str = "grok";\n',
            'pub const J: &str = "grok-acp";\n',
            'pub const K: &str = "Grok";\n',
        ]
        for bad_src in bad_runtime_cases:
            with self.subTest(bad_src=bad_src.strip()):
                with tempfile.TemporaryDirectory() as tmp:
                    manifest = _write_minimal_workspace(Path(tmp), runtime_src=bad_src)
                    report = guards.check_workspace_guards(manifest, offline=True)
                    self.assertTrue(
                        any("banned term" in v and "dolgorae-driver-runtime" in v for v in report.violations),
                        f"expected banned term violation for {bad_src!r}, got {report.violations}",
                    )

    def test_ignore_guard_and_deploy_live_layer_isolation(self) -> None:
        # Allowed: #[ignore] fn deploy_* in any file, deploy_live_* in allowed E2E files.
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_files={
                    "crates/dolgorae-core/tests/heavy.rs": (
                        '#[test]\n#[ignore = "deploy-tier"]\nfn deploy_heavy_check() {}\n'
                    ),
                    "crates/drivers/driver-codex-app/tests/live_codex_constraints.rs": (
                        '#[test]\n#[ignore = "deploy-tier"]\nfn deploy_live_codex_smoke() {}\n'
                    ),
                    "crates/dolgorae-cli/tests/activity_status_parity.rs": (
                        '#[tokio::test]\n#[ignore = "deploy-tier"]\n'
                        'async fn deploy_live_parity() {}\n'
                    ),
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        # Rejected: #[ignore] test without deploy_ prefix.
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_files={
                    "crates/dolgorae-core/tests/bad_ignore.rs": (
                        '#[tokio::test]\n#[ignore]\nasync fn orphaned_ignored_test() {}\n'
                    ),
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("ignore guard: #[ignore] test 'orphaned_ignored_test'", joined)

        # Rejected: deploy_live_* inside src/ (unit) or non-live integration tests.
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_src='pub fn ok() -> u32 { 1 }\n#[test]\n#[ignore]\nfn deploy_live_in_unit() {}\n',
                extra_files={
                    "crates/drivers/driver-codex-app/tests/codex_constraints.rs": (
                        '#[test]\n#[ignore]\nfn deploy_live_in_int() {}\n'
                    ),
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("layer isolation: deploy_live_* test 'deploy_live_in_unit'", joined)
            self.assertIn("layer isolation: deploy_live_* test 'deploy_live_in_int'", joined)

        # Comment/string mentions of #[ignore] or fn deploy_live_ must not trigger false positives.
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                core_src=(
                    '// #[ignore]\n'
                    '// fn deploy_live_fake_comment() {}\n'
                    'pub const NOTE: &str = "#[ignore] fn deploy_live_in_str() {}";\n'
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

    def test_makefile_target_partition_guard(self) -> None:
        base_config = {
            "config.template.yaml": (
                "schema: aquarium.repo-config/v1\n"
                "isolation_dir: /tmp/custom_scratch\n"
            ),
            ".gitignore": "/target/\n/config.yaml\n",
        }
        valid_makefile = (
            "CORE_INT_TESTS := \\\n"
            "\t--test core_it\n"
            "DRIVER_INT_TESTS := \\\n"
            "\t--test conformance\n"
            "E2E_SYSTEM_TESTS := \\\n"
            "\t--test cli_e2e \\\n"
            "\t--test activity_status_parity\n"
            "LIVE_E2E_TESTS := \\\n"
            "\t--test live_codex_constraints \\\n"
            "\t--test activity_status_parity\n"
            "test-unit:\n"
            "\tcargo test --workspace --lib --bins\n"
            "test-deploy-unit:\n"
            "\tcargo test --workspace --lib --bins -- --ignored deploy_\n"
        )
        base_tests = {
            "crates/dolgorae-core/tests/core_it.rs": "#[test] fn ok() {}\n",
            "crates/drivers/driver-codex-app/tests/conformance.rs": "#[test] fn ok() {}\n",
            "crates/drivers/driver-claude-wire/tests/conformance.rs": "#[test] fn ok() {}\n",
            "crates/dolgorae-cli/tests/cli_e2e.rs": "#[test] fn ok() {}\n",
            "crates/dolgorae-cli/tests/activity_status_parity.rs": "#[test] fn ok() {}\n",
            "crates/drivers/driver-codex-app/tests/live_codex_constraints.rs": "#[test] fn ok() {}\n",
        }

        # Valid partition (activity_status_parity appears in both E2E vars inside e2e-system).
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_files={**base_config, **base_tests, "Makefile": valid_makefile},
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        # Rejected: live_*_constraints in DRIVER_INT_TESTS + cross-layer overlap + omitted target.
        bad_makefile = (
            "CORE_INT_TESTS := --test core_it --test cli_e2e\n"
            "DRIVER_INT_TESTS := --test live_codex_constraints\n"
            "E2E_SYSTEM_TESTS := --test cli_e2e --test activity_status_parity\n"
            "LIVE_E2E_TESTS := --test live_codex_constraints --test ghost_target\n"
            "test-unit:\n"
            "\tcargo test --workspace --lib --bins\n"
            "test-deploy-unit:\n"
            "\tcargo test --workspace --lib --bins -- --ignored deploy_\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_files={**base_config, **base_tests, "Makefile": bad_makefile},
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("live_*_constraints target(s) forbidden in int layer: ['live_codex_constraints']", joined)
            self.assertIn("target(s) assigned to multiple layers (int & e2e-system): ['cli_e2e', 'live_codex_constraints']", joined)
            self.assertIn("omitted from Makefile layers: ['conformance']", joined)
            self.assertIn("unknown/stale Makefile [[test]] target(s): ['ghost_target']", joined)

        # Rejected: commented-out continued line in Makefile variable drops target(s).
        commented_makefile = (
            "CORE_INT_TESTS := --test core_it\n"
            "DRIVER_INT_TESTS := \\\n"
            "\t# --test conformance \\\n"
            "\t--test extra_after_comment\n"
            "E2E_SYSTEM_TESTS := --test cli_e2e --test activity_status_parity\n"
            "LIVE_E2E_TESTS := --test live_codex_constraints --test activity_status_parity\n"
            "test-unit:\n"
            "\tcargo test --workspace --lib --bins\n"
            "test-deploy-unit:\n"
            "\tcargo test --workspace --lib --bins -- --ignored deploy_\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_files={**base_config, **base_tests, "Makefile": commented_makefile},
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("omitted from Makefile layers: ['conformance']", joined)

    def test_core_home_dir_isolation_positive_and_grouped_import_negative(self) -> None:
        # Positive control: struct fields, params, method defs, comments, and #[cfg(test)] are allowed.
        allowed_core_src = """pub struct CoreConfig {
    pub home_dir: std::path::PathBuf,
}
impl CoreConfig {
    pub fn home_dir(&self) -> &std::path::Path {
        &self.home_dir
    }
}
// var("HOME"), dirs::home_dir(), env::home_dir() in comments are ignored.
pub fn open(config: &CoreConfig, home_dir: &std::path::Path) -> usize {
    let _ = config.home_dir();
    let _ = &config.home_dir;
    home_dir.as_os_str().len()
}
#[cfg(test)]
mod tests {
    #[test]
    fn test_code_may_inspect_env() {
        let _ = std::env::var("HOME");
    }
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(Path(tmp), core_src=allowed_core_src)
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        # Negative controls: grouped import, aliased import, env::home_dir, bare home_dir(, var("HOME"), dirs::
        bad_cases = [
            ("use std::env::{self, home_dir};\n", "forbidden use-import of 'home_dir'"),
            ("use std::{env::{self, home_dir as hd}, fs};\n", "forbidden use-import of 'home_dir'"),
            ("pub fn f() { let _ = std::env::home_dir(); }\n", "forbidden 'env::home_dir'"),
            ("pub fn f() { let _ = home_dir(); }\n", "forbidden bare 'home_dir(' call"),
            ('pub fn f() { let _ = std::env::var("HOME"); }\n', 'forbidden \'var("HOME")\''),
            ('pub fn f() { let _ = std::env::var_os(r"HOME"); }\n', 'forbidden \'var_os("HOME")\''),
            ("pub fn f() { let _ = dirs::home_dir(); }\n", "forbidden 'dirs::' lookup"),
            ("use dirs::config_dir;\n", "forbidden 'dirs::' lookup"),
        ]
        for snippet, expected in bad_cases:
            with self.subTest(snippet=snippet.strip()):
                with tempfile.TemporaryDirectory() as tmp:
                    manifest = _write_minimal_workspace(
                        Path(tmp),
                        extra_files={"crates/dolgorae-core/src/store/bad.rs": snippet},
                    )
                    report = guards.check_workspace_guards(manifest, offline=True)
                    self.assertIn(expected, "\n".join(report.violations))

    def test_mcp_aquarium_context_isolation_and_repo_config_hygiene(self) -> None:
        # Comments mentioning AQUARIUM_CONTEXT and #[cfg(test)] usage are allowed.
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                mcp_src=(
                    "// Never read AQUARIUM_CONTEXT from process env.\n"
                    "pub fn mcp() {}\n"
                    "#[cfg(test)]\nmod tests { const K: &str = \"AQUARIUM_CONTEXT\"; }\n"
                ),
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        # Production string or identifier referencing AQUARIUM_CONTEXT fails.
        for bad_mcp in (
            'pub const K: &str = "AQUARIUM_CONTEXT";\n',
            "pub fn f() { let _ = AQUARIUM_CONTEXT_ENV; }\n",
        ):
            with self.subTest(bad_mcp=bad_mcp.strip()):
                with tempfile.TemporaryDirectory() as tmp:
                    manifest = _write_minimal_workspace(Path(tmp), mcp_src=bad_mcp)
                    report = guards.check_workspace_guards(manifest, offline=True)
                    self.assertIn(
                        "mcp context isolation: forbidden 'AQUARIUM_CONTEXT'",
                        "\n".join(report.violations),
                    )

        # Repo config hygiene: accepts any non-empty isolation_dir value; rejects missing schema/value/.gitignore.
        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_files={
                    "config.template.yaml": (
                        "schema: aquarium.repo-config/v1\n"
                        "isolation_dir: /custom/any/scratch\n"
                    ),
                    ".gitignore": "/config.yaml\n",
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            self.assertEqual(report.violations, [], f"unexpected violations: {report.violations}")

        with tempfile.TemporaryDirectory() as tmp:
            manifest = _write_minimal_workspace(
                Path(tmp),
                extra_files={
                    "config.template.yaml": "schema: wrong/v0\nisolation_dir: \"\"\n",
                    ".gitignore": "/target/\n",
                },
            )
            report = guards.check_workspace_guards(manifest, offline=True)
            joined = "\n".join(report.violations)
            self.assertIn("must declare 'schema: aquarium.repo-config/v1'", joined)
            self.assertIn("must declare a non-empty 'isolation_dir' value", joined)
            self.assertIn(".gitignore must contain '/config.yaml'", joined)


if __name__ == "__main__":
    unittest.main()
