PYTHON_BIN ?= python3

CORE_INT_TESTS := \
	--test activity_status_tests \
	--test constraints_effective_settings_tests \
	--test core_engine_tests \
	--test inline_instructions_tests \
	--test mailbox_notes_tests \
	--test purge_exit_proof_tests \
	--test store_hardening_tests \
	--test turn_records_tests \
	--test api_integration \
	--test mcp_integration

DRIVER_INT_TESTS := \
	--test conformance \
	--test codex_constraints \
	--test claude_constraints \
	--test agy_constraints \
	--test grok_constraints \
	--test zcode_constraints \
	--test credential_safety \
	--test session_protocol \
	--test codex_driver_integration \
	--test codex_runtime_env \
	--test fake_stdio \
	--test claude_runtime_env \
	--test acp_conformance \
	--test agy_runtime_env \
	--test grok_runtime_env \
	--test zcode_runtime_env

E2E_SYSTEM_TESTS := \
	--test cli_e2e \
	--test activity_status_parity

LIVE_E2E_TESTS := \
	--test live_codex_constraints \
	--test live_claude_constraints \
	--test live_agy_constraints \
	--test live_grok_constraints \
	--test live_zcode_constraints \
	--test activity_status_parity

.PHONY: format-check test-prepare test-unit test-int test-e2e-system test-e2e \
        test test-deploy-unit test-deploy-int test-deploy-e2e-system \
        test-deploy-e2e test-deploy

format-check:
	cargo fmt --all -- --check

test-prepare:
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets -- -D warnings
	$(PYTHON_BIN) tools/check_v2_guards.py

test-unit:
	cargo test --workspace --lib --bins
	$(PYTHON_BIN) -m unittest discover -s tools -p 'test_*.py' -v

test-int:
	cargo test --workspace $(CORE_INT_TESTS) $(DRIVER_INT_TESTS)

test-e2e-system:
	cargo test --workspace $(E2E_SYSTEM_TESTS)

test-e2e: test-e2e-system

test: test-prepare test-unit test-int test-e2e

test-deploy-unit:
	cargo test --workspace --lib --bins -- --ignored deploy_

test-deploy-int:
	cargo test --workspace $(CORE_INT_TESTS) $(DRIVER_INT_TESTS) -- --ignored deploy_

test-deploy-e2e-system:
	cargo test --workspace $(E2E_SYSTEM_TESTS) -- --ignored deploy_ --skip deploy_live_
	DOLGORAE_LIVE_SMOKE=1 cargo test --workspace $(LIVE_E2E_TESTS) -- --ignored deploy_live_ --test-threads=1

test-deploy-e2e: test-deploy-e2e-system

test-deploy: test-deploy-unit test-deploy-int test-deploy-e2e
