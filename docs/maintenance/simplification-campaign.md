# Simplification campaign ledger

Lightweight record for behaviour-preserving computeMCP maintenance tasks
following the campaign guide. Keep entries small and update the status as work
moves through review, validation, and merge.

| Field | Content |
| --- | --- |
| Baseline | `012d679bd2cd9cf82f2f382d68b9b96f1b87b5f6` (2026-12-30) |
| Task | `SIM-001` — simplify pure data path validation and bring `src/compute_mcp/data_paths.py` into the strict Pyright scope |
| Ownership | `src/compute_mcp/data_paths.py`, `tests/test_data_paths.py`, `pyrightconfig.json`, `docs/typing.md`, `docs/boundary-inventory.md`, `REUSE.toml`, this ledger; pure module with no persisted state or deployment helper changes |
| Dependencies | None |
| Risk | Low — deterministic pure path/mount validation; public functions, error codes/messages, and validation order preserved |
| Preservation evidence | Existing and new characterization tests in `tests/test_data_paths.py` passed on baseline `012d679` and candidate; separate-process 1089-case baseline/candidate corpus matched byte-for-byte (`sha256:d213192964a0de5232113a0115d08304a1fbb8c1ddbaf65afc535ff35ea60e0e`); exhaustive `_contains_control` check over U+0000–U+10FFFF matched the previous predicate; Pyright strict reported 0 errors/warnings; no suppressions or casts added in the strict scope or runtime modules (the non-strict test file keeps four `# type: ignore[arg-type]` comments for intentional invalid-type calls) |
| Bugs | None discovered or fixed; no behaviour changes intended |
| Validation | Local Python 3.12.3 venv: targeted data/boundary suite `tests/test_data_paths.py tests/test_data_access.py tests/test_data_plan.py tests/test_data_http.py tests/test_data_cli.py tests/test_data_mcp.py tests/test_data_docs.py tests/test_docs_contract.py tests/test_schemas_mcp.py tests/test_schemas_records.py tests/test_schemas_gateway.py tests/test_schemas_settings.py tests/test_validation_boundaries.py tests/test_mcp_boundary.py tests/test_contracts.py` → `506 passed`; docs group `tests/test_data_docs.py tests/test_docs_contract.py tests/test_build_manifest_release.py` → `66 passed`; `python -m pyright` → `0 errors, 0 warnings`; `reuse lint` → compliant `271/271`. `hal` (fresh archive, Python 3.12.3): install rc 0, pyright `0 errors, 0 warnings`, same 506 tests passed in 32.96s; session closed and temp files removed. `rosi` (gpu-v100 private job `job-25abc3f6b6db451b99e06cf5b8f4e782`, fresh archive, Python 3.12.3): install rc 0, pyright `0 errors, 0 warnings`, same 506 tests passed; extra `tests/test_data_bundle.py` and `tests/test_data_runtime.py` run produced 225 passed and 15 failures from root/fakeroot permission-semantics assumptions unrelated to `data_paths`; session closed, job terminal (`scheduler_cancelled`), temp files removed. Full local suite was not run to completion; CI covers the remaining suites. |
| Status | review |
| Rollback | Revert this PR (characterization tests, implementation, and docs commits); no persisted records, bundles, or external state change |
