# Simplification campaign ledger

Lightweight record for behaviour-preserving computeMCP maintenance tasks
following the campaign guide. Keep entries small and update the status as work
moves through review, validation, and merge.

| Field | Content |
| --- | --- |
| Baseline | `012d679bd2cd9cf82f2f382d68b9b96f1b87b5f6` (2026-12-30) |
| Task | `SIM-001` — simplify pure data path validation and bring `src/compute_mcp/data_paths.py` into the strict Pyright scope |
| Ownership | `src/compute_mcp/data_paths.py`, `tests/test_data_paths.py`, `pyrightconfig.json`, `docs/typing.md`, `docs/boundary-inventory.md`, this ledger; pure module with no persisted state or deployment helper changes |
| Dependencies | None |
| Risk | Low — deterministic pure path/mount validation; public functions, error codes/messages, and validation order preserved |
| Preservation evidence | Existing and new characterization tests in `tests/test_data_paths.py` passed on baseline `012d679` and candidate; separate-process 1089-case baseline/candidate corpus matched byte-for-byte (`sha256:d213192964a0de5232113a0115d08304a1fbb8c1ddbaf65afc535ff35ea60e0e`); exhaustive `_contains_control` check over U+0000–U+10FFFF matched the previous predicate; Pyright strict reported 0 errors/warnings |
| Bugs | None discovered or fixed; no behaviour changes intended |
| Validation | Local Python 3.12.3 venv: `python -m pytest -q tests/test_data_paths.py tests/test_data_access.py tests/test_data_plan.py tests/test_data_http.py tests/test_data_cli.py tests/test_data_mcp.py tests/test_data_docs.py tests/test_docs_contract.py tests/test_schemas_mcp.py tests/test_schemas_records.py tests/test_schemas_gateway.py tests/test_schemas_settings.py tests/test_validation_boundaries.py tests/test_mcp_boundary.py tests/test_contracts.py` → `506 passed`; `python -m pyright` → `0 errors, 0 warnings`. Remote `hal`/`rosi` validation recorded in the PR. |
| Status | review |
| Rollback | Revert this PR (characterization tests, implementation, and docs commits); no persisted records, bundles, or external state change |
