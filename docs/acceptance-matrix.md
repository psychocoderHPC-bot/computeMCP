# Acceptance matrix — computeMCP native Slurm extension

Run: `cm-slurm-20261217` · Worker: I1 + R10 alignment + R11 DEF-1 recovery + R12 fixture rework + L3 final validation + R14 gap rework + F2 workers up to R-F2D + R3 remediation + R4 follow-up (A1/A2/B/C/D/E) + R5 follow-up (R5-A/R5-B) + final docs/matrix refresh · PR: **#52** · Branch: `feat/policy-controlled-slurm-queues` (final integrated R5 product/code head `f8447ff201ccb7069bf443e096185b45d622b692`, 69 commits / 125 files from base `038151ec481913c471556b248d0fe43c4937ab23`; this docs-only commit is final branch history, 70 commits / 125 files, with the exact final head SHA recorded in PR #52; R5 adds **3 commits / 10 files** since R4 docs commit `c2b20632b0eb01ce02d74d72eebab925ccbb1c77`, split as 2 code commits / 5 files on top of `c2b2063` (`985efb4` R5-A, `f8447ff` R5-B) plus this docs-only commit / 5 documentation files (`CHANGELOG.md`, `docs/acceptance-matrix.md`, `docs/config-v2.md`, `docs/configuration.md`, `docs/provisioning.md`); historical R4 product/code head `65a6b3bb2792ab90cc5d54d6b8b327fdef24ffff`, 66 commits / 125 files at code head and 67 commits at R4 docs close; R4 added **8 commits / 50 files** on top of `f1f9099d47caf961a8656ddaa7ea2cae7b7566f9`; historical R3 remediation head `5fbee406f340211ba1a6208fdac4f9aa336dd088`, docs commits `a88a7a40496f470f09e29a1505adc3ce82932cc2` and `f1f9099d47caf961a8656ddaa7ea2cae7b7566f9`, **58 commits, 123 files** from base; earlier F2 validated product SHA `f4fe633581d6138139d14ba7ea2216e62388a886`, 43 commits / 115 files) · Validation date: 2026-12-18 (UTC for R3/R4/R5; phase-1/F2 2026-12-17). Phase-1 product SHA `67b92e30e05fbc29c812c8264416281f6a72a517` with phase-1 PR head `2b727542ec5ff13749ace32aaafb3d2280bf90dd` (25 commits / 88 files from base), plus the F2 queue-local environments follow-up in **18 commits / 75 files** (`2b72754..f4fe633`). Any later staging commit adds only documentation/matrix notes, with no product or test changes.

This matrix records actual results from the feature branch. R9 fixed DEF-2 (`TEST_ONLY` effective constraints) and DEF-3 (managed `SUBMIT` protocol flags), R10 aligned the I1 fixtures/tests with the R9 CR2 managed lifecycle, R11 implemented DEF-1 managed token-binding recovery (`b6dacca`), and R12 fixed the remaining integration fixture identity mismatches and added fail-closed and real-helper recovery coverage. DEF-1 is fixed; all Q03 phases pass for direct and mux. Historical defect details are in `artifacts/i1/defects.md`. L3 final validation at `543a8c5` re-ran the full suite, integration/e2e, wheel build/clean install and docs/config checks; all 32 IDs are PASSED, with recorded gaps in `artifacts/l3/gaps.md`. R14 resolved GAP-2 (range diff-check EOF blank lines) and GAP-3 (`computeMCP-mcp --help` empty output); GAP-1 remains recorded as an intermittent unchanged route test. Phase-1 final integrated validation at `67b92e3` re-ran the full suite, integration/e2e, range diff-check and console help with all passing.

R3 remediation (2026-12-18): independent review findings 01-12 (identity/SSH, scheduler binding/parsing/recovery, serialized state transitions, migration ownership, build manifest v2/release checks) are implemented in `c69f37a..5fbee40` and validated at final remediation head `5fbee406f340211ba1a6208fdac4f9aa336dd088` (11 commits / 74 files after reviewed head `c69f37a`; DEF-1 fixed at `5fbee40`) and covered by the R3 acceptance refresh appended below; R3 re-reviews are RV-A APPROVE and RV-B APPROVE WITH FIXES with documented non-blocking residuals; legacy 32-ID and QE01-QE23 rows are retained.

R4 follow-up (2026-12-18, historical): independent review findings A1/A2/B/C/D/E are implemented in `79ce767..65a6b3b` (8 commits / 50 files on top of `f1f9099`) and integrated at final R4 product/code head `65a6b3bb2792ab90cc5d54d6b8b327fdef24ffff`; the R4 independent review is APPROVE (high confidence, all six findings PASS, no blocker/high/medium findings, non-blocking deployed-manifest trust-boundary note). At R4 close, the R4 docs-only matrix/CHANGELOG commit `c2b2063` sat on top as branch history (67 commits / 125 files). Legacy 32-ID, QE01-QE23, R3 and R4 sections are retained as historical evidence; the R4 and R5 refreshes are appended below.

R5 follow-up (2026-12-18): independent review findings R5-A (Medium) and R5-B (Low) are implemented in `985efb43649f2365eee1b079d9acdfdbf5b2394c` (R5-A) and `f8447ff201ccb7069bf443e096185b45d622b692` (R5-B), 2 code commits / 5 files on top of `c2b2063` and 69 commits / 125 files from base `038151e` at code head `f8447ff`; the R5 independent review is APPROVE. This docs-only documentation commit sits on top as final branch history (70 commits / 125 files; R5 adds 3 commits / 10 files since `c2b2063`), with the exact final head SHA recorded in PR #52. The R5 refresh is appended below and supersedes R4 validation numbers for current statements.

F2 adds config v2 queue-local environments (QE01-QE23), the docs/config-example/skill/docs-contract sweep (`5e1569c`), G1F interface defect fixes by R-F2A (`1b045bf`), the QE integration/e2e suite (`be23619`), the leading-dash enrollment-id fix by R-F2B (`2111c0d`), R-F2C review polish (`a385f1e`) and EOF cleanup (`f4fe633`). F2 independent review verdicts: R1a **APPROVE** with two LOW fail-closed observations; R1b **PASS** with three polish nits fixed by R-F2C (`a385f1e`). Final integrated validation at `f4fe633` re-ran the full suite, integration/e2e at `be23619`, docs-contract and range diff-checks with all passing.

## Environment and validation runs

- **R5 final validation (2026-12-18, PR #52 branch `feat/policy-controlled-slurm-queues`, final R5 product/code head `f8447ff201ccb7069bf443e096185b45d622b692`, base `038151e`; 69 commits / 125 files at code head, this docs-only commit is final branch history, 70 commits / 125 files):** R5-A focused combined selection at `f8447ff` → **162 passed** (`artifacts/r5/r5-a.txt`, `r5-int.txt`); R5-B focused tests → **55 passed** (`artifacts/r5/r5-b.txt`); summary `artifacts/r5/r5-l3-summary.txt`. Local isolated clean seeded full suite (`env -u PYTHONPATH`, serialized, no reruns) → **2265 passed, 0 failed, 9 warnings** in 661.99 s; remote `hal` clean seeded full suite → **2265 passed, 9 warnings** in 369.82 s. T04 clean wheel `computemcp_gateway-0.2.0-py3-none-any.whl` → **646262 bytes**, sha256 `80bae5e047fa86b8dd848b17c66cd2f012f0f132546541ffdd8368d81789f113`; clean fresh-venv install, five console scripts `--help` OK; installed manifest ships parser version `computemcp-slurm-ops-parser-v3` (`squeue-delimited-v3`) and `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`, `environment_support` capabilities all true; **13 packaging tests passed**. `pytest -q tests/test_docs_contract.py` → **19 passed**; real-loader examples **2/5 loaded** (both primary examples load; 3 standalone fragments fail with expected missing-clients ConfigError). `git diff --check 038151e..HEAD` and `git diff --check c2b2063..HEAD` clean; all **69/69** commits in `038151e..f8447ff` carry author/committer `René Widera <r.widera@hzdr.de>` and one last-line bot trailer (this docs-only commit makes 70/70); worktree clean; secret/debris scan clean; no live cluster or Slurm contact. Prior R4 validation at `65a6b3b` is historical and superseded by these R5 numbers.
- **R4 final validation (2026-12-18, historical; R4 product/code head `65a6b3bb2792ab90cc5d54d6b8b327fdef24ffff`, base `038151e`; R4 docs commit `c2b2063` sat on top at R4 close, 67 commits / 125 files):** integration focused selection at `65a6b3b` → **842 passed, 0 failed** (`artifacts/r4/r4-int.txt`). Clean seeded local full suite: first run inherited `PYTHONPATH` (`src/computeMCP_gateway.egg-info` shadowing) and failed only `tests/e2e/test_wheel_install_smoke.py::test_t04_clean_venv_install_built_wheel_entry_points_help_packaged_helpers_revision` (**1 failed, 2262 passed, 9 warnings** in 855.34 s; environment/harness, not product); isolated T04 rerun with `env -u PYTHONPATH` → **1 passed** in 41.58 s; full isolated serialized rerun with `env -u PYTHONPATH python -m pytest -q -rs` → **2263 passed, 0 failed, 9 warnings** in 748.00 s (`artifacts/r4/l3/full-suite-rerun.log`). Remote `hal` clean seeded full suite → **2263 passed, 9 warnings** in 370.76 s (`artifacts/r4/l3/hal-pytest.log`). T04 clean wheel `computemcp_gateway-0.2.0-py3-none-any.whl` → 646064 bytes, sha256 `8faa38e7415c5f79791f22f633d1dd3e672a1b074807547868d9af0888066718`; clean fresh-venv install `pip check` clean; all five console scripts `--help` exit 0; installed manifest ships parser version `computemcp-slurm-ops-parser-v3` (`squeue-delimited-v3`) and `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`, `environment_support` capabilities; **14 unique packaging tests passed**. `pytest -q tests/test_docs_contract.py` → **19 passed**; real-loader examples **2/2 primary examples loaded** (`config.example.toml`, `examples/config-v2.example.toml`). `git diff --check 038151e..65a6b3b` and `git diff --check f1f9099..65a6b3b` clean; all **66/66** commits in `038151e..65a6b3b` carry author/committer `René Widera <r.widera@hzdr.de>` and one last-line bot trailer (this docs-only commit is the 67th); worktree clean; no live cluster or Slurm contact.
- **F2 final integrated validation (2026-12-17, PR #52 branch `feat/policy-controlled-slurm-queues`, final validated product SHA `f4fe633581d6138139d14ba7ea2216e62388a886`, base `038151e`):** `python -m pytest -q -rs` → **2127 passed, 0 failed, 0 skipped, 0 xfailed** in 402.76 s (`artifacts/f2/int-finalprep/full.log`). `pytest -q tests/integration tests/e2e` at `be23619` → **114 passed, 0 failed** (87 legacy + 27 new QE; QE01-QE23 all PASSED; `artifacts/f2/i1f/full-integration-e2e-run2.log`), with the R-F2B/R-F2C changes covered by the final full suite (`artifacts/f2/int-finalprep/focused.log`: **256 passed**). `pytest -q tests/test_docs_contract.py` → **16 passed** (R-F2D validation). `git diff --check 2b72754..HEAD` and `git diff --check 038151e..HEAD` both exit 0 (`artifacts/f2/int-finalprep/diff-check.log`). All **43/43** commits in `038151e..f4fe633` carry author/committer `René Widera <r.widera@hzdr.de>` and one last-line `Co-authored-by: psychocoderHPC-bot <330351933+psychocoderHPC-bot@users.noreply.github.com>` trailer. Remote `hal` clean-venv validation at the F2 final SHA `f4fe633581d6138139d14ba7ea2216e62388a886` → **2127 passed, 0 failed, 9 warnings** in 300.29 s (independent environment, Python 3.12.3 / pytest 9.2.0, `pip check` clean; no live cluster or Slurm contact).
- **F2 rework validation (2026-12-17):** R-F2A (`1b045bf`) focused jobs/gateway/config/auth suite → **559 passed** (`artifacts/f2/rf2a/validation.log`); R-F2B (`2111c0d`) focused control/enrollment/slurm_cli_v2 suite → **343 passed** (`artifacts/f2/rf2b/pytest.log`); R-F2C (`a385f1e`) focused migration/QE suite → **52 passed** (`artifacts/f2/rf2c/pytest.log`). Full coverage of these changes is included in the final `f4fe633` full-suite run above.
- **Phase-1 final integrated validation (2026-12-17, feature branch `feat/policy-controlled-slurm-queues`, SHA `67b92e30e05fbc29c812c8264416281f6a72a517`, base `038151ec481913c471556b248d0fe43c4937ab23`):** `python -m pytest -q` → **1831 passed, 0 failed, 0 skipped, 0 xfailed** in 324.91 s (`artifacts/int-r14/full-suite.log`); `pytest -q tests/integration tests/e2e` → **87 passed, 0 failed** in 85.27 s (`artifacts/int-r14/integration-e2e.log`); `git diff --check 038151e..HEAD` exits 0; all five console scripts `--help` exit 0 with non-empty stdout (`artifacts/int-r14/help-sizes.txt`). Earlier product-SHA runs apply to their own SHA: remote `hal` clean-venv run at product SHA `543a8c5cb8314bccb7453d5d53ab815c07b86466` → **1826 passed, 0 failed** (233.7 s); clean-wheel build/install plus packaging tests at product SHA `543a8c5` → **3 passed** (`artifacts/l3/packaging-tests.log`). All 24 commits in `038151e..67b92e3` carry author/committer `René Widera <r.widera@hzdr.de>` and the bot co-author trailer.
- **R14 gap rework (2026-12-17, branch `impl/r14-l3-gaps`, base `146877a9d1fbcfdba62731a86d7295159b33e806` on product `543a8c5`):** removed the four trailing blank lines (GAP-2) so `git diff --check 038151e..HEAD` and working-tree `git diff --check` both exit 0. Added minimal argparse handling to `computeMCP-mcp` (GAP-3): `build_parser()` defines usage, a stdio/gateway description and the 31 tool names; `-h/--help` exits 0 with non-empty help, unknown arguments exit 2, and normal no-argument `main()` still runs `mcp.run("stdio")` with unchanged client/gateway behavior. Focused suite `tests/test_mcp_server.py tests/test_slurm_cli.py tests/test_slurm_helper.py tests/test_slurm_draft.py tests/test_fake_slurm.py tests/test_docs_contract.py` → **220 passed** (5 new R14 tests; log `artifacts/r14/focused-tests.log`). All five console scripts exit 0 with non-empty usage after editable install: `computeMCP-gateway` 2226 bytes stdout (asyncssh deprecation warning on stderr), `computeMCP-gatewayctl` 3620, `computeMCP-handshake` 1427, `computeMCP-slurm` 936, `computeMCP-mcp` 1026 (`artifacts/r14/help-*.txt`); `computeMCP-mcp --bogus` exits 2 with `unrecognized arguments: --bogus`. R14 ran the focused suite only; the integrated full suite at `67b92e3` is recorded in the final integrated-validation entry.
- **L3 final validation (2026-12-17, SHA `543a8c5cb8314bccb7453d5d53ab815c07b86466`, branch `impl/l3-final-validation`):** fresh venv1 `/tmp/alpaka-orchestration/cm-slurm-20261217/venv-l3a` (`python3 -m venv`, `pip install --upgrade pip setuptools wheel` → pip 26.3.1, setuptools 84.2.1, wheel 0.48.0; `pip install -e '.[test]' setuptools wheel`; pytest 9.2.0, pytest-asyncio 1.5.0; `pip check` clean) and fresh venv2 `/tmp/alpaka-orchestration/cm-slurm-20261217/venv-l3b`. Serialized full suite run 1 `/tmp/.../venv-l3a/bin/python -m pytest -q -rs` → **1825 passed, 1 failed, 0 skipped, 0 xfailed** in 323.83 s (wall 326.98 s, `artifacts/l3/full-suite.log`); the single failure was the intermittent unchanged route test `tests/test_route_integration.py::test_dial_started_during_refresh_teardown_does_not_use_old_forward` (`assert login.state["max_channels"] == 1` → `2`), which passed 5/5 in isolation (`artifacts/l3/route-failure-rerun.log`) and 23/23 as a file (`artifacts/l3/route-file-rerun.log`). Full suite run 2 → **1826 passed, 0 failed, 0 skipped, 0 xfailed** in 316.04 s (wall 318.83 s, `artifacts/l3/full-suite-rerun.log`). Integration/e2e `pytest -q -rs tests/integration tests/e2e` → **87 passed, 0 failed, 0 skipped** in 84.94 s (wall 87.28 s, `artifacts/l3/integration-e2e.log`). Recorded gaps: `artifacts/l3/gaps.md` (GAP-1 intermittent route test; GAP-2 range diff-check EOF blank lines, resolved by R14; GAP-3 `computeMCP-mcp --help`, resolved by R14).
- **L3 wheel build and clean-install smoke (T04):** `python -m pip wheel --no-deps . -w dist` built `computemcp_gateway-0.2.0-py3-none-any.whl` (475552 bytes, sha256 `e13fd683ddf1c61e2f2f3ed48aa76baf7626da91fffdaadbf5ce28afeea41918`); installed into fresh `venv-l3b` with third-party dependencies resolved from the container pip cache/package index (`pip check` clean). All five console entry points exist; `computeMCP-gateway --help`, `computeMCP-gatewayctl --help`, `computeMCP-handshake --help` and `computeMCP-slurm --help` exit 0 with usage; `computeMCP-slurm sinfo --help` exits 0, unknown flags exit 2, and `sbatch`/`srun`/`salloc` are rejected with rc=2 and managed alternatives. **GAP at L3:** `computeMCP-mcp --help` exits 0 with empty stdout/stderr because `main()` had no argument parser and ran `mcp.run("stdio")` (unchanged from baseline `038151e`); resolved by R14, which adds argparse help/unknown-arg handling and keeps the stdio path unchanged; the entry point exists and the installed module exposes all managed MCP tools (T04 smoke passed). Installed package data contains all `compute_mcp/bundles/computemcp-slurm/*` helpers plus `bundle-manifest.json` (manifest `bundle_revision=1`, `helper_protocol=1`, `renderer_revision=computemcp-slurm-renderer-v1`, operations incl. `ATTACH`/`DETACH`, all manifest files present, helper source contains `RENDERER_REVISION = "computemcp-slurm-renderer-v1"` and `PROTOCOL_VERSION = 1`). Packaging tests → **3 passed** (`tests/test_slurm_helper.py::test_built_wheel_ships_typed_helper_and_manifest`, `tests/test_slurm_cli.py::test_t04_wheel_entry_points_manifest_package_data_and_help`, `tests/e2e/test_wheel_install_smoke.py::test_t04_clean_venv_install_built_wheel_entry_points_help_packaged_helpers_revision`; `artifacts/l3/packaging-tests.log`).
- **L3 docs/config/diff/attribution/scan (`543a8c5`, phase-1):** `load_config(config.example.toml)` parsed cleanly; `tests/test_docs_contract.py` → **10 passed** (the F2 docs contract now has 16 tests; see the F2 final integrated validation bullet) (all documented TOML/JSON snippets parse, complete policy example loads with the real loader, CLI/MCP/skill names and internal links resolve, C05 worked include renders); explicit C05 probe rendered one/two/four GPUs → (24 CPUs, 64000 MiB), (48, 128000), (96, 256000) with the documented sbatch/srun flags (`artifacts/l3/config-c05-probe.txt`); all 328 test nodeids referenced by the 32-ID matrix exist in the 1826-test collection and passed in run 2. `git diff --check 038151e..HEAD` exited 2 with four `new blank line at EOF` findings (GAP-2: `computemcp-slurm-ops.py:3507`, `slurm_draft.py:5600`, `tests/fakes/slurm_ops.py:2420`, `tests/test_slurm_helper.py:2566`); working-tree `git diff --check` exited 0. R14 removed those four trailing blank lines; `git diff --check 038151e..HEAD` now exits 0. 23/23 commits in `038151e..543a8c5` have author and committer `René Widera <r.widera@hzdr.de>` and one last-line `Co-authored-by: psychocoderHPC-bot <330351933+psychocoderHPC-bot@users.noreply.github.com>` trailer. Secret/stray-artifact scan: no tracked build dirs, `.venv`, logs, tokens, keys or high-signal credentials (only documented `REPLACE_WITH_*` placeholders and synthetic test literals); worktree clean (`git status --porcelain` empty).
- OS/Python: Linux x86_64, Python 3.12.3, pytest 9.2.0; R12 venv `/tmp/alpaka-orchestration/cm-slurm-20261217/venv-r12` (`pip install -e ".[test]" setuptools wheel`).
- Integration/e2e (R12 final run): `pytest -q tests/integration tests/e2e` → **87 passed, 0 failed** (`87.58 s`), log `artifacts/r12/integration-e2e.log`. Focused recovery/transport/e2e run → **47 passed** (`64.63 s`, `artifacts/r12/focused-tests.log`). R12 added 11 integration cases (nine binding mismatch/ambiguity fail-closed cases and two real bundled-helper `squeue`/`sacct` binding-recovery cases); the previous two DEF-1 failures now pass.
- R11 unit evidence (referenced, not rerun in R12): focused gateway/helper/transport/recovery suite → **357 passed** (`61.40 s`, `artifacts/r11/focused-tests.log`); baseline suite → **335 passed** (`93.31 s`, `artifacts/r11/baseline-tests.log`); docs/bundle suite → **36 passed** (`2.23 s`, `artifacts/r11/docs-bundle-tests.log`).
- R9 unit evidence: focused changed-area suite → **931 passed** (`artifacts/r9/focused-tests.log`); standalone helper/plan/transport/mux and gateway lifecycle coverage documented in `artifacts/r9/notes.md`.
- I1 baseline unit evidence (referenced files, not rerun in R10/R12): `pytest -q` on 24 unit files → **1125 passed** (61 s, `artifacts/i1/pytest-unit-referenced.log`); `tests/test_gateway.py tests/test_gateway_production.py` → **177 passed** (`artifacts/i1/pytest-gateway-extra.log`); `tests/test_gateway_e2e.py tests/test_gateway_multijob.py` → **33 passed**; `tests/test_fake_slurm.py` → **10 passed**. No referenced unit test failed or was skipped.
- Wheel smoke (T04): copied `src` + `pyproject.toml` to a temp dir, `pip wheel --no-deps --no-build-isolation`, installed into a fresh venv (dependencies resolved from the local pip cache/PyPI — environment prerequisite: populated pip cache or package index access), ran installed entry points and inspected installed bundle/manifest. PASSED (`test_t04_clean_venv_install_built_wheel_entry_points_help_packaged_helpers_revision`); R10 added explicit manifest `ATTACH`/`DETACH` operations and remote-cost assertions.
- All tests are fake Slurm / loopback SSH only: FakeSlurm, RecordingSlurmHelper, MuxTestHarness (R10 CR2-capable subclass), StubSlurmTransport, plus the real bundled `computemcp-slurm-ops.py` with a stub login provision script and an in-process AsyncSSH container. R11/R12 recovery tests exercise the real helper's fixed `squeue`/`sacct` binding projections against FakeSlurm (`%i|%T|%P|%j|%u|%k` and `JobID,State,Partition,Account,User,JobName,Comment`). Ephemeral localhost ports only; per-test `tmp_path` state; no live cluster/credentials contacted. The I1/F2 integration/e2e tests do not bind port 31000; the serialized full-suite constraint for the fixed-port-31000 `tests/test_tunnel.py` tests is recorded in the limitations below and applies to F2 full-suite runs as well.

## Per-ID evidence and results (32 IDs)

Final L3 verification at `543a8c5` (2026-12-17) covered the 1826-test collection (run 2: 1826 passed, 0 failed, 0 skipped, 0 xfailed); at that point 328 referenced test nodeids existed and passed. R14 added 5 tests for the GAP-2/GAP-3 rework and named the GAP-1 route test in the gaps section; the current collection has 1831 tests and the matrix references 334 unique test nodeids (328 L3 references plus 5 new R14 tests plus the GAP-1 route test), all present in the collection. Historical R9/R10/R11/R12 notes are retained for provenance.

### C01

- **Pass condition:** Load unchanged included, flat, Docker, direct and mux configs; run existing control/MCP calls; legacy plans, job limits, roots, shared behavior and response contracts unchanged.
- **Unit evidence:** `tests/test_config.py::test_c01_legacy_config_keeps_permissive_unknown_keys_and_behavior`; `tests/test_config.py::test_c01_policy_opt_in_switches_root_target_client_and_slurm_to_strict`; `tests/test_quota_config.py::test_c01_legacy_config_keeps_permissive_unknown_and_empty_grants`; `tests/test_jobs.py::test_c01_legacy_v1_record_backfills_charged_and_is_never_relabeled`; `tests/test_auth.py::test_c01_legacy_client_constructor_and_authenticator_unchanged`; `tests/test_config.py::test_back_compat_config_without_new_tables_loads`; `tests/test_config.py::test_config_example_loads_through_real_loader`; `tests/test_config.py::test_include_relative_path_resolves_against_including_file`; `tests/test_allocation.py::test_preview_and_execution_argv_parity_matrix`; `tests/test_gateway.py::test_reload_malformed_keeps_old_config`; `tests/test_gateway_multijob.py::test_non_multijob_direct_regression`; `tests/test_gateway_multijob.py::test_shared_reuse_and_conflict`; `tests/test_control.py::test_parser_accepts_all_commands`; `tests/test_control.py::test_control_target_sbatch_body`; `tests/test_mcp_server.py::test_job_tools_registered_with_schemas`; `tests/test_mcp_server.py::test_job_start_private_forwards_request_fields`; `tests/test_gateway_e2e.py::test_gateway_exec_and_files_200`
- **Integration/e2e evidence:** `tests/integration/test_legacy_regression.py::test_c01_legacy_flat_included_docker_direct_mux_control_mcp_http_unchanged (flat/included/docker/direct/mux)`; `tests/integration/test_legacy_regression.py::test_c01_legacy_job_limits_roots_shared_and_response_contracts_unchanged`
- **Result on this branch:** **PASSED**

### C02

- **Pass condition:** Merge main, discovery, tests and pool snippets; round-trip wizard, approval, token rotation, reload; no grant widening; duplicate keys, unresolved references and invalid reload rejected atomically.
- **Unit evidence:** `tests/test_slurm_policy.py::test_c02_missing_and_empty_grants_deny_named_queues_without_base_fallback`; `tests/test_slurm_policy.py::test_c02_shared_queue_omitted_disables_agent_shared_access`; `tests/test_slurm_policy.py::test_c02_unprofiled_pooled_target_keeps_legacy_plan_and_explicit_shared_rule`; `tests/test_config.py::test_c02_include_merge_policy_pool_discovery_tests_and_grants`; `tests/test_config.py::test_c02_append_client_persists_slurm_grants_roundtrip`; `tests/test_config.py::test_c02_append_client_invalid_grant_keeps_file_and_existing_grants`; `tests/test_enrollment.py::test_c02_approve_records_operator_slurm_grants`; `tests/test_enrollment.py::test_c02_approve_invalid_slurm_grants_fails_atomically`; `tests/test_enrollment.py::test_c02_multiple_pending_enrollments_are_independent`; `tests/test_enrollment.py::test_c02_approve_without_grants_keeps_legacy_empty_grant_shape`; `tests/test_setup.py::test_c02_wizard_policy_snippets_use_documented_schema_and_comments_only`; `tests/test_setup.py::test_c02_wizard_commented_policy_snippet_uncomments_as_valid_config`; `tests/test_setup.py::test_c02_wizard_active_policy_only_when_operator_supplies_and_exact_grants`; `tests/test_setup.py::test_c02_wizard_bootstrap_legacy_config_keeps_comments_only_policy`; `tests/test_setup.py::test_c02_add_target_preserves_existing_grants_and_policy`; `tests/test_quota_config.py::test_c02_wizard_policy_snippets_roundtrip_exact_grants`; `tests/test_quota_config.py::test_c02_merge_split_policy_includes_and_reject_duplicate_leaf`; `tests/test_quota_config.py::test_c02_approval_token_rotation_reload_preserves_grants`; `tests/test_auth.py::test_c02_authenticated_client_carries_exact_slurm_grants`; `tests/test_auth.py::test_c02_default_client_policy_denies_all_new_grants_and_is_per_instance`; `tests/test_enrollment.py::test_approve_delivers_token_once`; `tests/test_gateway.py::test_enroll_request_approve_delivers_token`; `tests/test_gateway.py::test_approve_rolls_back_token_when_config_append_fails`
- **Integration/e2e evidence:** `tests/integration/test_legacy_regression.py::test_c02_wizard_approval_token_rotation_reload_no_grant_widening`; `tests/integration/test_legacy_regression.py::test_c02_duplicate_keys_unresolved_refs_invalid_reload_rejected_atomically`
- **Result on this branch:** **PASSED**

### C03

- **Pass condition:** Missing default, missing grant, empty list, renamed queue, duplicate flags, invalid names/units, invalid site-default pair; fail closed before any RPC, valid old configuration remains active.
- **Unit evidence:** `tests/test_slurm_policy.py::test_c03_renamed_queue_fails_closed_no_rpc_and_valid_config_remains_active`; `tests/test_slurm_policy.py::test_c03_mode_override_on_named_queue_only_equals_configured_mode`; `tests/test_slurm_policy.py::test_c03_shared_fixed_queue_pinned_plan_and_explicit_grant`; `tests/test_slurm_policy.py::test_c03_test_mode_requires_physical_grant_pair_and_bounds`; `tests/test_slurm_policy.py::test_c03_site_default_queue_test_authorization_and_rendering`; `tests/test_slurm_policy.py::test_c03_site_default_test_still_requires_client_test_grant`; `tests/test_slurm_policy.py::test_c03_mismatched_site_default_pairs_denied_by_test_policy`; `tests/test_slurm_policy.py::test_c03_invalid_site_default_association_pairs_fail_closed`; `tests/test_slurm_policy.py::test_c03_unprofiled_implicit_site_default_still_denied_for_tests`; `tests/test_slurm_policy.py::test_c03_profile_rendering_matches_worked_gpu_values_and_cpu_replacement`; `tests/test_config.py::test_c03_config_rejects_missing_default_pool_cluster_and_bad_site_pairs`; `tests/test_config.py::test_c03_config_rejects_invalid_names_units_times_gpus_and_stage_aliases`; `tests/test_config.py::test_c03_new_tables_unknown_keys_bool_negative_overflow_and_references`; `tests/test_config.py::test_c03_discovery_test_grants_and_test_policies_validate`; `tests/test_config.py::test_c03_drafts_and_pagination_tables_strict_and_bounded`; `tests/test_setup.py::test_c03_wizard_policy_renderers_fail_closed_on_invalid_values`; `tests/test_quota_config.py::test_c03_invalid_reload_fails_closed_atomically`
- **Integration/e2e evidence:** `tests/integration/test_legacy_regression.py::test_c03_invalid_defaults_grants_names_units_site_pairs_fail_closed_no_rpc_old_config_active`
- **Result on this branch:** **PASSED**

### C04

- **Pass condition:** CPU replacement and alternate GPU stage maps, manual mem conflict and task mapping conflict; no GPU leakage; checked stage output, impossible combinations rejected.
- **Unit evidence:** `tests/test_slurm_plan.py::test_c04_cpu_replacement_has_no_gpu_flags_and_rejects_gpu_override`; `tests/test_slurm_plan.py::test_c04_cpu_replacement_never_inherits_gpu_mapping_or_manual_flags`; `tests/test_slurm_plan.py::test_c04_alternate_gpu_stage_maps_do_not_cross_leak`; `tests/test_slurm_plan.py::test_c04_manual_mem_and_task_mapping_conflicts_rejected`; `tests/test_slurm_plan.py::test_c04_managed_manual_resource_owner_rejected_for_every_family`; `tests/test_allocation.py::test_stages_checked_independently`; `tests/test_allocation.py::test_conflicts_between_mapping_and_manual_options`; `tests/test_allocation.py::test_validate_managed_stages_rejects_manual_resource_owners`
- **Integration/e2e evidence:** `tests/integration/test_legacy_regression.py::test_c04_cpu_replacement_alternate_gpu_maps_no_gpu_leakage_http_cli_mcp`
- **Result on this branch:** **PASSED**

### C05

- **Pass condition:** Load worked example through an include; render one, two and four GPUs; match worked CPU, GPU and memory values and step flags.
- **Unit evidence:** `tests/test_slurm_plan.py::test_c05_worked_example_from_include_renders_1_2_4_gpus`; `tests/test_config.py::test_c05_worked_example_loads_through_include_and_renders_1_2_4_gpus`; `tests/test_config.py::test_config_example_loads_through_real_loader`
- **Integration/e2e evidence:** `tests/integration/test_legacy_regression.py::test_c05_worked_example_include_preview_cli_mcp_renders_1_2_4_gpus`
- **Result on this branch:** **PASSED**
- **Note:** C05 uses the guide worked-example fixture; R9 updated `docs/slurm-managed-queues.md` and `docs/troubleshooting.md`, and E02 verifies the real parser/help/MCP tool registrations. L3 confirmed final docs/skill/config-example scope on the integrated branch at `543a8c5`: `tests/test_docs_contract.py` 10 passed and the explicit C05 render matches the documented 1/2/4-GPU values.

### P01

- **Pass condition:** Request exact bound then one over for every dimension, duration, node shape, full/exclusive, zero, booleans and huge numbers; correct effective cost or denial; no clipping or integer wrap.
- **Unit evidence:** `tests/test_slurm_policy.py::test_p01_exact_bound_accepted_long_queue`; `tests/test_slurm_policy.py::test_p01_one_over_denied_no_clipping`; `tests/test_slurm_policy.py::test_p01_short_queue_bounds_and_time_exact`; `tests/test_slurm_policy.py::test_p01_zero_bool_huge_lossy_and_forbidden_override_fail_closed`; `tests/test_slurm_policy.py::test_p01_cpu_queue_zero_gpu_capacity_and_gpu_denial`; `tests/test_slurm_policy.py::test_p01_full_and_exclusive_cost_full_shape_and_partial_override_rejected`; `tests/test_slurm_policy.py::test_p01_memory_and_time_units_normalize_exactly_without_rounding`; `tests/test_slurm_plan.py::test_p01_exact_bound_passes_every_dimension`; `tests/test_slurm_plan.py::test_p01_one_over_bound_denied_no_clipping`; `tests/test_slurm_plan.py::test_p01_cpu_shape_exact_and_one_over`; `tests/test_slurm_plan.py::test_p01_full_and_exclusive_charge_full_shape_and_reject_partial_overrides`; `tests/test_slurm_plan.py::test_p01_zero_bool_huge_lossy_values_fail_closed`; `tests/test_slurm_plan.py::test_p01_zero_gpu_only_where_policy_permits`; `tests/test_slurm_plan.py::test_p01_charged_resource_overflow_is_rejected_not_wrapped`; `tests/test_allocation.py::test_capacity_ceiling_rejects_request_above_capacity`; `tests/test_allocation.py::test_gpu_proportional_over_capacity_gpus_rejected`; `tests/test_allocation.py::test_override_parsing_rejects_unknown_key_and_bad_values`
- **Integration/e2e evidence:** `tests/integration/test_policy_http_enforcement.py::test_p01_exact_bound_and_one_over_http_preview_sbatch_cli_mcp_costs_zero_rpc`
- **Result on this branch:** **PASSED**

### P02

- **Pass condition:** Try shared create, connect/refresh, no-ID exec, PTY, file access and reused job after revocation; no implicit allocation or cross-queue access; allowed operator cleanup survives.
- **Unit evidence:** `tests/test_quota_config.py::test_p02_reduced_grants_take_effect_and_revoked_principal_is_denied`; `tests/test_auth.py::test_p02_revoked_and_rotated_tokens_cannot_reach_other_principal_cache`; `tests/test_jobs_hardening.py::test_p02_shared_job_is_charged_once_to_creator_and_obeys_pool_limits`; `tests/test_jobs_hardening.py::test_p02_shared_and_private_share_queue_limit_without_bypass`; `tests/test_jobs_hardening.py::test_p02_revoked_shared_grant_blocks_new_but_operator_cleanup_works`; `tests/test_jobs_hardening.py::test_p02_profiled_target_rejects_raw_parameters_in_job_request`; `tests/test_gateway_multijob.py::test_shared_reuse_and_conflict`; `tests/test_gateway_multijob.py::test_job_commands_require_live_route_without_opening`; `tests/test_gateway_multijob.py::test_two_clients_visibility_and_auth`; `tests/e2e/test_fixture_gaps.py::test_non_slurm_open_starts_nothing_and_sbatch_is_actionable`; `tests/e2e/test_fixture_gaps.py::test_job_id_authorization_foreign_equals_unknown`
- **Integration/e2e evidence:** `tests/integration/test_policy_http_enforcement.py::test_p02_shared_create_connect_refresh_no_id_exec_pty_file_after_revocation_no_cross_queue`; `tests/integration/test_principal_isolation.py::test_p02_revoked_and_rotated_credentials_cannot_reach_other_cache_or_jobs`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_managed_submit_attach_exec_pty_files_detach_cancel (foreign job/exec/files/detach 404, no implicit allocation)`
- **Result on this branch:** **PASSED**

### P03

- **Pass condition:** Two principals sharing one login; hidden alias, draft, job and cached inventory; no foreign record or metadata via lists, errors, pagination, status or logs.
- **Unit evidence:** `tests/test_slurm_policy.py::test_p03_hidden_queue_indistinguishable_from_unknown_and_not_in_capabilities`; `tests/test_slurm_policy.py::test_p03_default_and_grant_denials_do_not_name_hidden_queues`; `tests/test_slurm_policy.py::test_p03_plan_summary_is_sanitized_and_secret_free`; `tests/test_slurm_policy.py::test_p03_unauthorized_target_and_unknown_target_do_not_leak`; `tests/test_slurm_inspect.py::test_p03_hidden_queue_and_partition_identical_to_absent`; `tests/test_slurm_inspect.py::test_p03_jobs_accounting_diagnose_and_cursor_isolation`; `tests/test_slurm_cli.py::test_p03_foreign_and_unknown_responses_identical_no_leakage_across_cli_mcp_shim`; `tests/test_jobs_hardening.py::test_p03_foreign_request_id_is_owner_scoped_and_hidden_alias_denied`; `tests/test_gateway.py::test_session_isolation_between_clients`; `tests/test_gateway.py::test_discovery_hides_unauthorized_targets`; `tests/test_gateway_multijob.py::test_two_clients_visibility_and_auth`; `tests/e2e/test_fixture_gaps.py::test_job_id_authorization_foreign_equals_unknown`
- **Integration/e2e evidence:** `tests/integration/test_principal_isolation.py::test_p03_two_principals_shared_login_lists_errors_pagination_status_logs_cache_isolated`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_managed_submit_attach_exec_pty_files_detach_cancel (foreign private job/exec/files/detach indistinguishable 404)`
- **Result on this branch:** **PASSED**

### P04

- **Pass condition:** Direct HTTP bypasses shim with raw parameters, nested flags, conflicting aliases or unknown operation; same denial as MCP/CLI; fake launcher has zero calls.
- **Unit evidence:** `tests/test_slurm_plan.py::test_p04_plan_input_rejects_raw_parameters_and_forbidden_overrides`; `tests/test_slurm_plan.py::test_p04_conflicting_aliases_in_policy_stages_rejected`; `tests/test_slurm_plan.py::test_p04_resolver_is_pure_no_rpc_and_deterministic`; `tests/test_slurm_plan.py::test_p04_hidden_queue_denial_is_indistinguishable_for_direct_plan_calls`; `tests/test_slurm_cli.py::test_p04_raw_mixed_and_unknown_inputs_rejected_by_cli_mcp_shim_zero_launcher_calls`; `tests/test_control.py::test_control_target_sbatch_test_rejects_mixed_payload_before_gateway`; `tests/test_control.py::test_control_slurm_inspect_rejects_mixed_filters_before_gateway`; `tests/test_control.py::test_control_target_draft_site_default_and_rejects_conflicting_flags`; `tests/test_mcp_server.py::test_slurm_tool_forwards_closed_operations_and_rejects_mismatches`; `tests/test_mcp_server.py::test_target_draft_tool_forwards_body_and_rejects_raw_overrides`; `tests/test_mcp_server.py::test_job_test_tool_uses_dedicated_route_and_rejects_mixed_payload`; `tests/test_slurm_cli.py::test_shim_rejects_sbatch_srun_salloc_and_unknown_flags_no_fallback_shell`
- **Integration/e2e evidence:** `tests/integration/test_policy_http_enforcement.py::test_p04_direct_http_bypass_raw_nested_conflicting_unknown_zero_launcher_calls`; `tests/e2e/test_parity_e2e.py::test_e02_cli_http_mcp_same_fixture_plan_costs_denial_redaction_documented_commands (structured denial parity)`
- **Result on this branch:** **PASSED**

### P05

- **Pass condition:** Change policy during preview, dispatch, pending test, replay and draft export; stale operations rejected, no second dispatch, invalidated access cannot read cached result.
- **Unit evidence:** `tests/test_jobs_recovery.py::test_p05_policy_revision_change_during_dispatch_pending_and_replay`; `tests/test_slurm_policy.py::test_p05_policy_revision_is_deterministic_sha256_without_secrets`; `tests/test_slurm_policy.py::test_p05_reload_stale_revision_rejected_and_invalid_reload_keeps_old_snapshot`; `tests/test_slurm_policy.py::test_p05_intent_stable_across_default_change_but_plan_digest_changes`; `tests/test_slurm_plan.py::test_p05_policy_change_invalidates_old_plan_and_grant_without_leak`; `tests/test_slurm_plan.py::test_p05_rendered_plan_bound_to_plan_digest_and_renderer_revision`; `tests/test_auth.py::test_p05_token_rotation_preserves_grants_and_revokes_old_token`; `tests/test_auth.py::test_p05_replace_clients_invalid_input_keeps_old_credentials_active`; `tests/test_slurm_draft.py::test_d03_missing_grants_invalid_pair_and_policy_change_no_rpc`; `tests/test_slurm_draft.py::test_d03_edited_revision_expired_revoked_and_unsupported_site`; `tests/test_quota_config.py::test_c03_invalid_reload_fails_closed_atomically`
- **Integration/e2e evidence:** `tests/integration/test_policy_http_enforcement.py::test_p05_policy_change_preview_dispatch_pending_test_replay_draft_export_stale_rejected`
- **Result on this branch:** **PASSED**

### Q01

- **Pass condition:** Two processes on different target aliases compete for last pool slot using a barrier; exactly one durable charge and one scheduler submit; repeat across principals.
- **Unit evidence:** `tests/test_quota_concurrency.py::test_q01_pool_guard_is_single_cross_process_authority`; `tests/test_quota_concurrency.py::test_q01_two_processes_different_aliases_compete_for_last_pool_slot`; `tests/test_quota_concurrency.py::test_q01_two_principals_on_aliases_compete_for_last_pool_slot`; `tests/test_jobs_hardening.py::test_q01_pool_lock_is_released_before_scheduler_network_wait`
- **Integration/e2e evidence:** `tests/integration/test_pool_concurrency.py::test_q01_two_processes_aliases_barrier_one_charge_one_submit_repeat_principals_http`
- **Result on this branch:** **PASSED**

### Q02

- **Pass condition:** Race same request ID, change intent, retry after default change and gateway restart; one job only, changed intent conflicts, old result never relabeled.
- **Unit evidence:** `tests/test_jobs_recovery.py::test_q02_replay_after_default_change_never_relabels_or_resubmits`; `tests/test_quota_concurrency.py::test_q02_two_processes_same_request_id_reserve_and_submit_once`; `tests/test_jobs.py::test_request_id_returns_existing_job_without_resubmitting`; `tests/test_jobs.py::test_request_id_reuse_with_different_parameters_conflicts`
- **Integration/e2e evidence:** `tests/integration/test_pool_concurrency.py::test_q02_request_id_race_changed_intent_default_change_gateway_restart_http`
- **Result on this branch:** **PASSED**

### Q03

- **Pass condition:** Kill process before persistence, after durable intent, after scheduler acceptance and before acknowledgment; no uncharged submit or automatic duplicate; ambiguous state retains cost.
- **R3 unit evidence:** `tests/test_managed_binding_helpers.py`; `tests/test_r3_gateway.py::test_remediation_01_http_query_reconcile_cancel_exact_job_identity_restart[forward/reversed]`; `tests/test_r3_gateway.py::test_remediation_03_mismatched_recycled_duplicate_binding_and_cancel`; `tests/test_r3_gateway.py::test_remediation_03_old_helper_capability_fails_closed_without_numeric_cancel`; `tests/test_jobs_recovery.py::test_remediation_05_terminal_state_fixtures_requeue_delayed_accounting_release_once`
- **Unit evidence:** `tests/test_jobs_recovery.py::test_q03_crash_before_persistence_is_safe_to_retry`; `tests/test_jobs_recovery.py::test_q03_crash_after_durable_intent_holds_charge_and_never_auto_dispatches`; `tests/test_jobs_recovery.py::test_q03_crash_after_authorize_before_submit_never_redispatches`; `tests/test_jobs_recovery.py::test_q03_crash_after_scheduler_accept_before_ack_recovers_by_identity`; `tests/test_jobs_recovery.py::test_r11_reconcile_job_retries_binding_lookup_without_resubmit`; `tests/test_gateway_multijob.py::test_r11_managed_recovery_by_binding_direct_and_mux`; `tests/test_gateway_multijob.py::test_r11_no_match_ambiguity_and_retry_keep_charge_without_submit`; `tests/test_gateway_multijob.py::test_r11_mismatched_binding_evidence_never_binds_scheduler_id`; `tests/test_slurm_helper.py::test_observe_binding_recovers_unique_squeue_match_with_fixed_user_query`; `tests/test_slurm_helper.py::test_observe_binding_falls_back_to_bounded_own_user_sacct`; `tests/test_slurm_helper.py::test_observe_binding_zero_or_mismatched_matches_are_inconclusive`; `tests/test_slurm_helper.py::test_observe_binding_multiple_matches_fail_closed`; `tests/test_slurm_helper.py::test_observe_binding_validates_token_and_job_id_formats`; `tests/test_slurm_helper.py::test_observe_binding_scheduler_failure_is_unavailable_not_guessed`; `tests/test_slurm_transport.py::test_r11_observe_binding_direct_payload_is_additive_protocol1`; `tests/test_slurm_transport.py::test_r11_observe_binding_mux_stream_carries_token_and_returns_row`; `tests/test_slurm_transport.py::test_r11_observe_binding_rejects_missing_binding_and_v2_peer`; `tests/e2e/test_crash_matrix.py::test_submission_window_recovers_without_resubmit`; `tests/e2e/test_crash_matrix.py::test_ready_window_restores_endpoints_without_resubmit`
- **R3 integration evidence:** `tests/integration/test_r3_gateway_matrix.py::test_remediation_01_two_targets_terminal_history_http_cli_mcp_restart[forward/reversed]`; `tests/integration/test_r3_gateway_matrix.py::test_remediation_03_binding_mismatch_duplicate_stale_accounting_zero_cancel_positive_match`
- **Integration/e2e evidence:** `tests/integration/test_recovery_matrix.py::test_q03_managed_crash_windows_before_persist_after_intent_after_accept_before_ack (direct/mux; all four phases pass; after_accept recovers slurm_job_id 55555, retains charge, no duplicate submit)`; `tests/integration/test_recovery_matrix.py::test_q03_managed_recovery_mismatch_and_ambiguity_fail_closed (mismatched_partition, wrong_comment, missing_comment, wrong_job_name, missing_job_name, invalid_user, conflicting_user, multiple_rows, conflicting_state)`; `tests/integration/test_recovery_matrix.py::test_r11_real_helper_binding_recovery_squeue_and_sacct (squeue, sacct)`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_incomplete_binding_and_missing_settings_fail_closed`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_real_helper_insecure_settings_rejected_without_sbatch`
- **Result on this branch:** **PASSED**
- **R3 note:** known-ID query/reconcile/cancel resolve the exact managed record (target/cluster/id/name/comment/token); same numeric ID across two live targets plus older terminal history and reversed restart order never cross-dispatches. Mismatched/duplicate/stale-accounting rows retain charge with zero cancel; old helpers without `managed_binding_v1` fail closed without numeric fallback. Residual query-to-`scancel` TOCTOU is documented.
- **Defect:** DEF-1 (`artifacts/i1/defects.md`) fixed by R11 (`b6dacca`) and R12 fixture alignment. Gateway recovery verifies the persisted partition, canonical `computemcp-<job_id>` or managed job id, correlation-token comment, consistent user and a unique scheduler id; mismatched, missing, conflicting or multiple rows fail closed retaining the full charge with no binding, no resubmit and no cancel. R9 fixed DEF-2/DEF-3 and R10 aligned fixtures/hooks; incomplete binding/settings still fail closed (409/422) with zero legacy attach or duplicate submit.

### Q04

- **Pass condition:** Pending, running, suspended, requeued, cancelled, detached, accounting delay, terminal repeated twice; full charge through uncertainty, one release only on authoritative evidence.
- **R3 unit evidence:** `tests/test_jobs_recovery.py::test_remediation_05_terminal_state_fixtures_requeue_delayed_accounting_release_once`; `tests/test_r3_gateway.py::test_remediation_05_terminal_states_unavailable_codes_release_once_next_slot`; `tests/test_r3_gateway.py::test_remediation_06_poll_stop_attach_barriers_never_revert_or_publish`; `tests/test_jobs_hardening.py::test_remediation_06_*`; `tests/test_slurm_helper.py::test_remediation_05_purged_missing_id_bounded_sacct_fallback_and_failure_codes_distinct`; `tests/test_slurm_helper.py::test_remediation_12_runner_warning_before_and_after_valid_id_multiple_ids_noisy_stderr_backpressure_timeout_single_sbatch`
- **Unit evidence:** `tests/test_jobs_recovery.py::test_q04_suspended_requeued_detached_delayed_and_terminal_charge_once`; `tests/test_jobs_hardening.py::test_counted_state_holds_the_slot_until_a_definitive_release`; `tests/test_jobs_hardening.py::test_cancelling_holds_the_slot_until_terminal_is_confirmed`; `tests/test_jobs_hardening.py::test_route_loss_restart_and_unknown_reply_never_release`
- **R3 integration evidence:** `tests/integration/test_r3_helper_gateway.py::test_remediation_05_real_helper_missing_id_sacct_fallback_states_requeue_failure_release_next_slot`; `tests/integration/test_r3_gateway_matrix.py::test_remediation_06_barrier_poll_stop_terminal_attach_no_revert_counters_exact`
- **Integration/e2e evidence:** `tests/integration/test_recovery_matrix.py::test_q04_pending_running_suspended_requeued_cancelled_detached_delay_terminal_twice`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_managed_submit_attach_exec_pty_files_detach_cancel`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_managed_restart_reattaches_via_persisted_binding`
- **Result on this branch:** **PASSED**
- **R9/R10 note:** typed `ATTACH`/`DETACH`, attach-on-poll readiness and explicit detach keep the full charge without `scancel`; terminal observation releases once.
- **R3 note:** purged missing-ID squeue nonzero falls back to bounded sacct; `CANCELLED by <uid>`, `DEADLINE`, `BOOT_FAIL`, requeue, delayed accounting and controller failure stay charged until definitive evidence; release happens once and the next slot is claimable. Deterministic poll/stop/attach/terminal barriers never revert cancellation or publish stale endpoints.

### Q05

- **Pass condition:** Corrupt snapshot, disk full, old live records, concurrent reload lowering caps; fail closed for new work; reconcile or drain legacy jobs; no hidden quota reset.
- **R3 unit evidence:** `tests/test_jobs_v2.py::test_remediation_11_store_snapshot_missing_malformed_unreadable_and_concurrent_terminal_transition`
- **Unit evidence:** `tests/test_jobs_recovery.py::test_q05_corrupt_snapshot_fails_closed_but_reconcile_and_drain_work`; `tests/test_jobs_recovery.py::test_q05_disk_full_and_write_failure_fail_closed_without_charge`; `tests/test_jobs_recovery.py::test_q05_legacy_active_record_on_pool_target_fails_closed_until_drained`; `tests/test_jobs_recovery.py::test_q05_reload_lowering_caps_fails_closed_for_new_work_without_reset`; `tests/test_gateway.py::test_reload_malformed_keeps_old_config`; `tests/test_quota_config.py::test_c03_invalid_reload_fails_closed_atomically`
- **R3 integration evidence:** `tests/integration/test_qe_lifecycle_quota.py::test_remediation_11_preview_status_unavailable_not_zero_usage_and_admission_blocked`; `tests/integration/test_r3_gateway_matrix.py::test_remediation_11_cli_mcp_preview_status_unavailable_admission_blocked`
- **Integration/e2e evidence:** `tests/integration/test_recovery_matrix.py::test_q05_corrupt_snapshot_disk_full_legacy_live_record_reload_lowering_caps`
- **Result on this branch:** **PASSED**

- **R3 note:** missing/malformed/unreadable records produce `state_corrupt` unavailable shapes for preview/status (HTTP/CLI/MCP) with no numeric zero counters; admission stays blocked until reconciled. Concurrent terminal transition yields one coherent snapshot.

### Q06

- **Pass condition:** Repeated new drafts, denied attempts, multiple credentials, service restart and rate-window boundary; limits persist and operator cleanup remains possible.
- **Unit evidence:** `tests/test_quota_concurrency.py::test_q06_rate_limiter_rolling_window_boundaries_and_restart`; `tests/test_quota_concurrency.py::test_q06_rate_limiter_multiple_principals_and_denied_attempts_preserve_limits`; `tests/test_quota_concurrency.py::test_q06_rate_limiter_operator_reserve_is_independent`; `tests/test_quota_concurrency.py::test_q06_rate_limiter_race_across_processes_charges_once`; `tests/test_slurm_draft.py::test_d04_rate_limiter_min_interval_and_queue_attempt_bounds`; `tests/test_slurm_draft.py::test_draft_store_bounds_revisions_expiry_ownership_permissions`; `tests/test_slurm_inspect.py::test_i04_rate_limiter_required_fail_closed_and_retry_after`
- **Integration/e2e evidence:** `tests/integration/test_pool_concurrency.py::test_q06_repeated_drafts_denied_multiple_credentials_restart_rate_window_operator_cleanup`
- **Result on this branch:** **PASSED**

### I01

- **Pass condition:** Idle, mixed, allocated, down, draining, duplicate node rows and partitions sharing nodes; stable deduplicated counts, unavailable precedence, no promise of runnable capacity.
- **Unit evidence:** `tests/test_slurm_inspect.py::test_i01_partitions_deduplicate_nodes_unavailable_precedence`; `tests/test_slurm_inspect.py::test_i01_zero_capacity_is_distinct_from_unavailable`; `tests/test_fake_slurm.py::test_sinfo_reports_one_partition_and_reset_clears`
- **Integration/e2e evidence:** `tests/integration/test_inspection_http.py::test_i01_partitions_mixed_states_duplicates_shared_nodes_unavailable_precedence_http (direct/mux)`
- **Result on this branch:** **PASSED**

### I02

- **Pass condition:** Heterogeneous GPUs, CPU-only, SMT, missing memory, multiple valid projects, unavailable sacctmgr; no fabricated shape or billing choice; ask for missing data.
- **Unit evidence:** `tests/test_slurm_inspect.py::test_i02_heterogeneous_gpus_cpu_only_smt_missing_memory`; `tests/test_slurm_inspect.py::test_i02_multiple_projects_and_unavailable_sacctmgr`; `tests/test_slurm_draft.py::test_i02_heterogeneous_missing_memory_no_combined_shape_or_billing`; `tests/test_slurm_draft.py::test_i02_ambiguous_and_unavailable_associations_ask_operator`
- **Integration/e2e evidence:** `tests/integration/test_inspection_http.py::test_i02_heterogeneous_gpus_cpu_smt_missing_memory_projects_unavailable_sacctmgr_http`
- **Result on this branch:** **PASSED**

### I03

- **Pass condition:** Recycled job ID, same UID, private accounting, missing start estimate and unknown reason; verified bindings only, diagnostics do not imply start or cancellation.
- **R3 unit evidence:** `tests/test_r3_inspect.py::test_r3_03_jobs_inventory_binding_identity_comment_and_redaction`; `tests/test_r3_inspect.py::test_r3_08_accounting_identity_timezone_dst_unknown_and_parity`; `tests/test_r3_inspect.py::test_r3_04_projection_real_helper_rows_nodelist_states_and_arrays`; `tests/test_r3_inspect.py::test_r3_05_state_normalization_and_diagnose_accounting_outputs`; `tests/test_slurm_helper.py::test_remediation_04_real_squeue_rows_pending_reason_multinode_ranges_running_completing_and_unrelated_arrays`; `tests/test_slurm_helper.py::test_remediation_08_accounting_emits_explicit_utc_iso_submit_identity_and_unknown_modes`; `tests/test_slurm_helper.py::test_remediation_03_known_id_observe_and_cancel_verify_name_token_partition_user_and_refuse_mismatch`
- **Unit evidence:** `tests/test_slurm_inspect.py::test_i03_accounting_recycled_ids_and_verified_bindings`; `tests/test_slurm_inspect.py::test_i03_same_uid_jobs_and_private_rows_are_isolated`; `tests/test_slurm_inspect.py::test_i03_diagnose_missing_estimate_unknown_reason_no_implying_action`; `tests/test_slurm_helper.py::test_inspect_diagnose_requires_scheduler_id_and_uses_squeue_only`; `tests/test_slurm_helper.py::test_inspect_accounting_requires_binding_and_filters_own_user`
- **R4 unit evidence:** `tests/test_slurm_helper.py::test_r4_c_squeue_comment_schema_is_bounded_and_versioned`; `tests/test_slurm_helper.py::test_r4_c_inspect_jobs_and_diagnose_return_bounded_comment`; `tests/test_slurm_inspect.py::test_i03_jobs_and_diagnose_reject_recycled_id_without_comment`; `tests/test_slurm_helper.py::test_inspect_jobs_scopes_to_own_user_and_fixed_argv`; `tests/test_slurm_helper.py::test_remediation_04_real_squeue_rows_pending_reason_multinode_ranges_running_completing_and_unrelated_arrays`
- **R3 integration evidence:** `tests/integration/test_r3_gateway_matrix.py::test_remediation_08_timezone_unknown_cancelled_before_start_lifecycle_inspection_parity`; `tests/integration/test_r3_helper_gateway.py::test_remediation_04_real_helper_rows_projection_arrays_and_managed_attach`
- **Integration/e2e evidence:** `tests/integration/test_inspection_http.py::test_i03_recycled_ids_same_uid_private_accounting_missing_estimate_unknown_reason_http`
- **Result on this branch:** **PASSED**

- **R3 note:** real formatted squeue rows include separate reason/node-list fields (multi-node ranges/commas, `RUNNING`/`COMPLETING`) and unrelated arrays are excluded; shared binding verification rejects mismatched name/comment/user/partition/cluster and stale accounting. Non-UTC explicit offsets, DST-boundary unit fixtures, zone-less/unknown timestamps, reused IDs and cancelled-before-start give matching lifecycle/inspection decisions; public projections drop comments/tokens.
- **R4 note:** squeue parser v3 appends bounded `%k` comment and requires 12 fields (`parser_version=computemcp-slurm-ops-parser-v3`, `parser_versions.squeue=squeue-delimited-v3`); inspection `jobs`/`diagnose` always use the shared strict verifier and require the exact durable comment/token with no no-comment fallback, so recycled-ID spoofs with spoofed managed name/partition fail closed in both jobs and diagnose. Comments are bounded to 256 characters; control characters and extra `|` delimiters fail closed with parser errors, and public projections redact comments/tokens. Old v2 helper output (no comment column) fails closed and requires a bundle redeploy. The earlier I03 comment-binding residual is removed.

### I04

- **Pass condition:** Stale cache, malformed/delimited/JSON output, control characters, huge stderr and timeout; no poisoned cache, leakage, unbounded memory or orphan remote process.
- **Unit evidence:** `tests/test_slurm_inspect.py::test_i04_failure_modes_fail_closed_without_poisoning_cache`; `tests/test_slurm_inspect.py::test_i04_stale_cache_ttl_window_and_accounting_no_stale`; `tests/test_slurm_inspect.py::test_i04_cache_is_bounded_by_entry_count`; `tests/test_slurm_inspect.py::test_i04_pagination_cursor_bounds_binding_and_expiry`; `tests/test_slurm_inspect.py::test_i04_concurrency_limits_route_and_principal`; `tests/test_slurm_inspect.py::test_i04_rate_limiter_required_fail_closed_and_retry_after`; `tests/test_slurm_inspect.py::test_i04_missing_capability_registry_and_field_grant_fail_closed`; `tests/test_slurm_transport.py::test_i04_malformed_truncated_oversize_fail_closed_without_cache`; `tests/test_slurm_transport.py::test_i04_timeout_cancel_and_oversize_process_cleanup`; `tests/test_slurm_transport.py::test_i04_transport_maps_timeout_and_no_cache_across_clients`; `tests/test_slurm_helper.py::test_inspect_malformed_json_control_and_non_utf8_output_fail_closed`; `tests/test_slurm_helper.py::test_inspect_truncation_and_huge_stderr_are_bounded`; `tests/test_slurm_helper.py::test_inspect_timeout_kills_process_group`; `tests/test_slurm_helper.py::test_inspect_sigterm_cancellation_kills_child_group`; `tests/test_mux_helper.py::test_typed_timeout_and_response_oversize_fail_closed_isolated`
- **Integration/e2e evidence:** `tests/integration/test_inspection_http.py::test_i04_stale_cache_malformed_delimited_json_control_huge_stderr_timeout_http_no_poison`
- **Result on this branch:** **PASSED**

### D01

- **Pass condition:** Source open with no allocation, discover-only permission, new destination without profile; draft generated offline, no scheduler test or submit; second client denied.
- **Unit evidence:** `tests/test_slurm_draft.py::test_d01_discovery_only_source_draft_offline_second_client_denied`; `tests/test_slurm_draft.py::test_d01_invalid_source_conflicting_target_and_bad_inputs_no_rpc`; `tests/test_slurm_inspect.py::test_d01_discovery_only_source_without_profile_and_grants`; `tests/test_control.py::test_control_target_draft_posts_closed_body`
- **Integration/e2e evidence:** `tests/integration/test_draft_testonly_http.py::test_d01_discover_only_source_offline_draft_no_test_submit_second_client_denied_http_cli_mcp`
- **Result on this branch:** **PASSED**

### D02

- **Pass condition:** Reject first GPU representation; accept second under approved pair; exact final TOML round-trip and tested digest; bounded attempts, zero submissions.
- **Unit evidence:** `tests/test_slurm_draft.py::test_d02_gpu_representation_rejected_then_second_revision_passes_round_trip`; `tests/test_slurm_draft.py::test_d02_attempt_budget_shared_across_revisions_zero_submissions`; `tests/test_slurm_transport.py::test_renderer_revision_alignment_and_rendered_test_only_validates`
- **Integration/e2e evidence:** `tests/integration/test_draft_testonly_http.py::test_d02_reject_first_gpu_accept_second_roundtrip_digest_zero_submissions`; `tests/integration/test_transport_direct_mux.py::test_t01_real_helper_test_only_constraints_effective_plan`; `tests/integration/test_transport_direct_mux.py::test_t01_real_helper_submit_protocol_flags_effective_argv`
- **Result on this branch:** **PASSED (fake helper + real bundled helper TEST_ONLY/SUBMIT)**
- **R9/R10 note:** DEF-2/DEF-3 fixed by R9; R10 aligned per-test `container.storage-root` and bundle fixtures so the real-helper path passes with zero submissions on TEST_ONLY.

### D03

- **Pass condition:** Missing test grant, revoked account, invalid pair, edited revision, expired draft or unsupported site; no unsafe fallback, stale success invalidated, narrowed policy takes effect.
- **Unit evidence:** `tests/test_slurm_draft.py::test_d03_missing_grants_invalid_pair_and_policy_change_no_rpc`; `tests/test_slurm_draft.py::test_d03_edited_revision_expired_revoked_and_unsupported_site`; `tests/test_slurm_draft.py::test_d03_site_default_draft_uses_plan_flags_without_fabrication`; `tests/test_slurm_policy.py::test_c03_test_mode_requires_physical_grant_pair_and_bounds`; `tests/test_slurm_draft.py::test_e02_precondition_errors_and_result_serialization_deterministic`
- **Integration/e2e evidence:** `tests/integration/test_draft_testonly_http.py::test_d03_missing_test_grant_revoked_account_invalid_pair_edited_expired_unsupported_no_fallback`
- **Result on this branch:** **PASSED**

### D04

- **Pass condition:** Test a configured queue and a draft via gatewayctl and MCP; try mixed payload; only dedicated TEST_ONLY path; tests never enter JobManager.submit or create jobs.
- **Unit evidence:** `tests/test_slurm_draft.py::test_d04_dedicated_test_only_for_configured_queue_and_draft`; `tests/test_slurm_draft.py::test_d04_test_plan_path_and_mixed_payload_rejection`; `tests/test_slurm_draft.py::test_d04_rate_limiter_min_interval_and_queue_attempt_bounds`; `tests/test_slurm_transport.py::test_d04_test_only_path_never_touches_job_manager_or_submits`; `tests/test_slurm_cli.py::test_d04_configured_and_draft_tests_only_dedicated_route_no_job_manager`; `tests/test_mcp_server.py::test_job_test_tool_uses_dedicated_route_and_rejects_mixed_payload`; `tests/test_control.py::test_control_target_sbatch_test_selector_body_and_exit_codes`; `tests/test_control.py::test_control_target_sbatch_test_rejects_mixed_payload_before_gateway`
- **Integration/e2e evidence:** `tests/integration/test_draft_testonly_http.py::test_d04_configured_queue_and_draft_gatewayctl_mcp_only_test_only_mixed_rejected_no_job (direct/mux)`; `tests/integration/test_transport_direct_mux.py::test_t01_real_helper_test_only_constraints_effective_plan`; `tests/integration/test_transport_direct_mux.py::test_t01_real_helper_submit_protocol_flags_effective_argv`
- **Result on this branch:** **PASSED (fake helper + real bundled helper TEST_ONLY)**
- **R9/R10 note:** R9 fixed DEF-2/DEF-3; TEST_ONLY remains zero-submit and never requires managed settings/prepare, and never enters JobManager/JobStore admission.

### D05

- **Pass condition:** Root fingerprint redaction, invalid include path, symlink, conflicting target, installer interrupted or rerun; no secret export; preview leaves config unchanged; recovery and idempotent install.
- **Unit evidence:** `tests/test_slurm_draft.py::test_d05_root_fingerprint_redaction_and_no_secret_export`; `tests/test_slurm_installer.py::test_d05_installer_preview_is_read_only_and_redacted`; `tests/test_slurm_installer.py::test_d05_installer_apply_atomic_idempotent_and_no_acl_write`; `tests/test_slurm_installer.py::test_d05_installer_recovers_interrupted_stage_and_rolls_back`; `tests/test_slurm_installer.py::test_d05_installer_rejects_symlink_traversal_duplicate_and_unsafe`; `tests/test_slurm_installer.py::test_d05_staged_installer_script_preview_and_apply_gating`; `tests/test_control.py::test_installer_preview_and_apply_local_commands`; `tests/test_control.py::test_draft_export_command_surfaces_structured_not_found`; `tests/test_slurm_cli.py::test_draft_export_writes_operator_artifacts_and_refuses_overwrite`; `tests/test_config.py::test_include_missing_file_rejected`; `tests/test_config.py::test_include_cycle_rejected`; `tests/test_config.py::test_include_duplicate_leaf_names_both_files`
- **Integration/e2e evidence:** `tests/integration/test_draft_testonly_http.py::test_d05_installer_preview_apply_redaction_invalid_include_symlink_conflict_interrupted_rerun`; `tests/e2e/test_installer_workflow_e2e.py::test_d05_operator_preview_apply_through_cli_and_real_loader_config_unchanged_and_idempotent`
- **Result on this branch:** **PASSED**

### T01

- **Pass condition:** Fake executables record exact argv, stdin and environment across tests and inspection; no shell interpolation, arbitrary scripts, hostile env, injected flags, host bash or raw command.
- **Unit evidence:** `tests/test_slurm_transport.py::test_t01_direct_transport_invokes_fixed_helper_with_clean_env_and_typed_stdin`; `tests/test_slurm_transport.py::test_t01_helper_environment_rejects_hostile_overrides`; `tests/test_ssh_backend.py::test_t01_run_helper_fixed_argv_clean_env_and_bounded_io`; `tests/test_slurm_helper.py::test_test_only_invokes_fixed_sbatch_records_exact_argv_stdin_env`; `tests/test_slurm_helper.py::test_inspect_partitions_uses_fixed_sinfo_template_and_clean_env`; `tests/test_slurm_helper.py::test_submit_runs_fixed_parsable_sbatch_and_returns_binding`; `tests/test_slurm_helper.py::test_helper_rejects_arbitrary_argv_without_executing`
- **Integration/e2e evidence:** `tests/integration/test_transport_direct_mux.py::test_t01_fake_executables_exact_argv_stdin_env_direct_and_mux_no_shell_hostile_env`; `tests/integration/test_transport_direct_mux.py::test_t01_real_helper_test_only_constraints_effective_plan`; `tests/integration/test_transport_direct_mux.py::test_t01_real_helper_submit_protocol_flags_effective_argv`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_real_helper_submit_prepare_settings_attach_files_detach_cancel`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_real_helper_insecure_settings_rejected_without_sbatch`
- **Result on this branch:** **PASSED**
- **R9/R10 note:** real bundled helper validates `--comment=<correlation_token>`, `--job-name=computemcp-<job_id>` and `--parsable`, runs `prepare` before `sbatch`, writes the protected settings file (0600/header), rejects insecure settings without invoking `sbatch`, and keeps TEST_ONLY zero-submit with clean fixed argv/env; DEF-2/DEF-3 fixed by R9, fixtures aligned by R10.

### T02

- **Pass condition:** Direct and MaxSessions=1 mux with live PTY, inspect, test, submit, observe, cancel and disconnect; no second session, deadlock, starvation, leaked stream or duplicate command.
- **Unit evidence:** `tests/test_slurm_transport.py::test_t02_mux_max_sessions_one_full_lifecycle_with_live_pty`; `tests/test_slurm_transport.py::test_t02_direct_max_sessions_one_never_opens_second_session`; `tests/test_slurm_transport.py::test_t02_transport_client_uses_v3_mux_typed_streams_end_to_end`; `tests/test_slurm_transport.py::test_t02_real_bundled_mux_helper_max_sessions_one_lifecycle_with_live_pty`; `tests/test_mux_protocol.py::test_v3_negotiation_and_typed_stream_exchange`; `tests/test_mux_protocol.py::test_fair_round_robin_across_streams`; `tests/test_mux_protocol.py::test_typed_stream_timeout_cancel_oversize_and_fair_scheduling`; `tests/test_mux_helper.py::test_v3_typed_operations_dispatch_to_fixed_sibling_helper_with_clean_env`; `tests/test_mux_helper.py::test_typed_cancel_kills_only_target_child_and_other_streams_continue`; `tests/test_mux_helper.py::test_typed_timeout_and_response_oversize_fail_closed_isolated`
- **Integration/e2e evidence:** `tests/integration/test_transport_direct_mux.py::test_t02_gateway_direct_and_max_sessions_one_mux_full_lifecycle_with_pty (direct/mux; observe RUNNING -> typed ATTACH -> ready -> cancel -> DETACH)`; `tests/e2e/test_managed_lifecycle_e2e.py::test_t02_direct_and_maxsessions1_mux_managed_lifecycle_live_pty_disconnect (direct/mux)`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_managed_submit_attach_exec_pty_files_detach_cancel (direct/mux)`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_managed_restart_reattaches_via_persisted_binding (direct/mux)`
- **Result on this branch:** **PASSED**
- **R9/R10 note:** direct+mux managed submit/attach/exec/PTY/files/detach/cancel and restart/reattach via the persisted binding are covered with one submission, no second session, no leaked resources, and no duplicate frames.

### T03

- **Pass condition:** Old helper/gateway/client combinations, downgrade, unknown frame, bad version, cancellation and timeout; legacy operations remain usable; new operations explicitly unsupported, never downgraded to live submit.
- **Unit evidence:** `tests/test_slurm_transport.py::test_t03_v2_session_returns_unsupported_without_remote_commands`; `tests/test_slurm_transport.py::test_t03_direct_old_helper_capability_returns_unsupported_without_call`; `tests/test_slurm_transport.py::test_t03_test_only_missing_flag_or_mixed_op_never_downgrades_to_submit`; `tests/test_slurm_transport.py::test_t03_transport_client_v2_mux_peer_returns_unsupported_no_frames`; `tests/test_slurm_transport.py::test_t03_real_v2_mux_helper_negotiates_legacy_and_refuses_typed`; `tests/test_ssh_backend.py::test_t03_run_helper_channel_refusal_is_unavailable_without_redial`; `tests/test_slurm_helper.py::test_bad_frames_and_versions_are_graceful_and_run_nothing`; `tests/test_slurm_helper.py::test_missing_or_overlong_request_is_rejected_without_execution`; `tests/test_mux_protocol.py::test_bad_frame_version_is_fatal_after_emitting_reset`; `tests/test_mux_protocol.py::test_version_mismatch_fails_handshake`; `tests/test_mux_protocol.py::test_v2_peer_negotiates_legacy_relay_only_and_sends_no_v3_fields`; `tests/test_mux_protocol.py::test_v3_unknown_kind_and_missing_capability_return_open_err_and_keep_link`; `tests/test_mux_protocol.py::test_v2_peer_open_with_v3_kind_is_rejected_as_unsupported_protocol`; `tests/test_mux_helper.py::test_v3_gateway_with_v2_helper_negotiates_legacy_only`; `tests/test_mux_helper.py::test_v2_gateway_with_v3_helper_negotiates_legacy_only`; `tests/test_mux_helper.py::test_helper_bad_version_unknown_frame_and_bad_caps_fail_closed`
- **Integration/e2e evidence:** `tests/integration/test_transport_direct_mux.py::test_t03_old_helper_v2_new_ops_unsupported_legacy_works_never_downgrade_to_submit (direct/mux)`; `tests/integration/test_transport_direct_mux.py::test_t03_v2_gateway_v3_helper_bad_version_unknown_frame_timeout_cancel`; `tests/e2e/test_managed_lifecycle_e2e.py::test_t03_old_helper_v2_new_ops_unsupported_legacy_pty_never_submit`
- **Result on this branch:** **PASSED**

### T04

- **Pass condition:** Install built wheel in a clean environment and inspect packaged helpers, entry points and help; matching bundle revision and all declared interfaces present.
- **Unit evidence:** `tests/test_bundle.py::test_t04_bundle_ships_typed_helper_manifest_revision_and_modes`; `tests/test_bundle.py::test_t04_load_bundle_rejects_missing_or_mismatched_manifest`; `tests/test_slurm_transport.py::test_t04_bundle_manifest_revision_and_fixed_helper_path`; `tests/test_slurm_transport.py::test_t04_manifest_validation_rejects_revision_and_file_mismatch`; `tests/test_slurm_transport.py::test_t04_bundled_mux_helper_is_v3_python38_and_in_manifest`; `tests/test_slurm_cli.py::test_t04_wheel_entry_points_manifest_package_data_and_help`; `tests/test_slurm_cli.py::test_t04_console_scripts_help_non_empty`; `tests/test_slurm_cli.py::test_t04_mcp_help_entry_point_unknown_args_fail_clearly`; `tests/test_mcp_server.py::test_mcp_cli_help_lists_tools_and_rejects_unknown_args`; `tests/test_mcp_server.py::test_mcp_help_lists_every_registered_tool`; `tests/test_mcp_server.py::test_mcp_main_runs_stdio_serving_when_no_help_requested`; `tests/test_slurm_helper.py::test_bundle_manifest_matches_helper_capabilities_and_files`; `tests/test_slurm_helper.py::test_bundle_loader_includes_helper_and_manifest_with_legacy_files`; `tests/test_slurm_helper.py::test_built_wheel_ships_typed_helper_and_manifest`; `tests/test_bundle.py::test_package_data_ships_mux_helper_in_built_wheel`
- **Integration/e2e evidence:** `tests/e2e/test_wheel_install_smoke.py::test_t04_clean_venv_install_built_wheel_entry_points_help_packaged_helpers_revision`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_manifest_and_capabilities_expose_attach_detach`
- **Result on this branch:** **PASSED**
- **R9/R10/R14 note (historical R3 and earlier):** bundle manifest revision 1 declares `ATTACH`/`DETACH` (remote cost 1 each); installed wheel and gateway capabilities expose both. R14 added `computeMCP-mcp` argparse help/unknown-arg handling and verified all five console scripts exit 0 with non-empty `--help` output (including the MCP bridge's stdio description and tool list) while the normal stdio serving path is unchanged. L3-R3 final clean-wheel validation at `5fbee40` (historical): `python -m pip wheel --no-deps . -w dist` built `computemcp_gateway-0.2.0-py3-none-any.whl` (641053 bytes, sha256 `424ce0c33b629c46f46910f91fcae8d9e986af91e651d7fc256499d1679b5419`); clean install into fresh seeded `venv-l3-r3b` passed `pip check`, all five console scripts exited 0 with non-empty help (gateway 2226, mcp 1026, gatewayctl 3895, handshake 1427, slurm 1000 bytes), specified packaging tests 2 passed (29.80 s) plus 4 T04 packaging-data tests passed, and the installed manifest ships R3-era v2 capability/build fields (historical `parser_version=computemcp-slurm-ops-parser-v2`, `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`, `parser_versions`). The current R5 clean-wheel validation at code head `f8447ff` ships parser v3 and is recorded in the R5 section below (historical R4 clean-wheel validation at `65a6b3b` also shipped parser v3).

### E01

- **Pass condition:** End-to-end three identities: operator, A and B; A tests long then gets separate approval; B restricted to short; before approval no live grant; after approval A submits once; B cannot list or cancel it.
- **Unit evidence:** `tests/test_slurm_draft.py::test_e01_precondition_draft_and_test_do_not_grant_or_install`; `tests/test_enrollment.py::test_e01_pending_enrollment_creates_no_authority_or_grants`; `tests/test_enrollment.py::test_e01_denial_is_terminal_and_discards_undelivered_token`; `tests/test_enrollment.py::test_e01_denied_request_persists_across_lookup_and_cannot_be_approved`; `tests/test_slurm_transport.py::test_e01_transport_clients_do_not_share_results_or_submission_state`; `tests/test_enrollment.py::test_approve_delivers_token_once`; `tests/test_enrollment.py::test_c02_approve_records_operator_slurm_grants`; `tests/test_auth.py::test_c02_authenticated_client_carries_exact_slurm_grants`; `tests/test_gateway_multijob.py::test_two_clients_visibility_and_auth`
- **Integration/e2e evidence:** `tests/e2e/test_three_identity_workflow.py::test_e01_operator_a_b_enrollment_draft_test_approval_submit_once_b_isolation`
- **Result on this branch:** **PASSED**

### E02

- **Pass condition:** CLI, HTTP and MCP request same fixture plan and observe same diagnostic error; same normalized options, costs, denial and redaction; all documented commands parse.
- **Unit evidence:** `tests/test_slurm_draft.py::test_e02_precondition_errors_and_result_serialization_deterministic`; `tests/test_slurm_cli.py::test_e02_cli_http_mcp_same_request_and_diagnostic_error`; `tests/test_slurm_cli.py::test_e02_all_documented_commands_parse_with_help`; `tests/test_control.py::test_parser_accepts_slurm_interface_commands`; `tests/test_control.py::test_parser_help_documents_new_commands_and_flags`; `tests/test_control.py::test_control_slurm_inspect_posts_closed_operation_bodies`; `tests/test_control.py::test_control_target_draft_posts_closed_body`; `tests/test_control.py::test_control_target_sbatch_queue_walltime_body_and_offline_dry_run`; `tests/test_control.py::test_control_target_sbatch_test_selector_body_and_exit_codes`; `tests/test_control.py::test_control_job_diagnose_posts_diagnose_and_renders`; `tests/test_mcp_server.py::test_slurm_tools_registered_with_closed_schemas`; `tests/test_mcp_server.py::test_job_start_forwards_queue_walltime_and_preserves_legacy_body`; `tests/test_mcp_server.py::test_job_preview_forwards_closed_body_and_rejects_unknown_kind`; `tests/test_mcp_server.py::test_slurm_tool_forwards_closed_operations_and_rejects_mismatches`; `tests/test_mcp_server.py::test_target_draft_tool_forwards_body_and_rejects_raw_overrides`; `tests/test_mcp_server.py::test_job_test_tool_uses_dedicated_route_and_rejects_mixed_payload`; `tests/test_mcp_server.py::test_job_diagnose_tool_route_and_structured_error_mapping`; `tests/test_mcp_server.py::test_status_passthrough_includes_slurm_capabilities`
- **Integration/e2e evidence:** `tests/e2e/test_parity_e2e.py::test_e02_cli_http_mcp_same_fixture_plan_costs_denial_redaction_documented_commands`
- **Result on this branch:** **PASSED**
- **Note:** C05 uses the guide worked-example fixture; R9 updated `docs/slurm-managed-queues.md` and `docs/troubleshooting.md`, and E02 verifies the real parser/help/MCP tool registrations. L3 confirmed final docs/skill/config-example scope on the integrated branch at `543a8c5`: `tests/test_docs_contract.py` 10 passed and the explicit C05 render matches the documented 1/2/4-GPU values.

### E03

- **Pass condition:** Audit records for success, rejection, timeout, malformed output and rate-limit denial; no secrets, full scripts, raw scheduler output or unrelated IDs in client-facing artifacts.
- **Unit evidence:** none
- **Integration/e2e evidence:** `tests/integration/test_audit_redaction.py::test_e03_audit_success_rejection_timeout_malformed_rate_limit_no_secrets_scripts_raw_output_foreign_ids`
- **Result on this branch:** **PASSED**

## R9 CR2 / R10 alignment / R11 recovery / R12 fixture coverage

R9 (`993b4eb`) implemented the CR2 managed lifecycle: canonical bound SUBMIT rendering (`--comment`, `--job-name`, `--parsable`, protected settings path), schema-v2 frozen binding/settings persisted before dispatch, helper protocol 1 `prepare` before `sbatch` plus typed `ATTACH`/`DETACH`, mux v3 operation caps, gateway attach-on-poll/restart reattach via persisted binding, `POST /v1/jobs/{job_id}/detach`, and fail-closed missing/incomplete bindings/settings.

R10 aligned the I1 acceptance suite to that contract:

- `managed_raw()` now carries a valid `container` block with an absolute shell-safe per-test `tmp_path` `storage-root`; every I1 caller and `open_managed` pass per-test state paths; `reserve_intent` spies forward `settings_factory` without bypassing fail-closed admission.
- An R9-capable fake helper/harness adds typed `ATTACH`/`DETACH` recording while preserving TEST_ONLY validation, clean-env/zero-real-submission invariants and MaxSessions accounting.
- New `tests/integration/test_managed_lifecycle_cr2.py` covers direct+mux managed submit/attach/exec/PTY/files/detach/cancel (loopback AsyncSSH container), restart/reattach via persisted binding (generation increment, no resubmit, legacy provisioner never called), incomplete binding and missing/invalid `storage-root` fail closed (409/422, no legacy attach, no duplicate submit, charge retained), manifest/capability `ATTACH`/`DETACH`, real bundled helper submit/prepare/settings 0600/attach/files/detach/cancel, and insecure-settings rejection without `sbatch`.
- Existing T01/T02/e2e T02 and T04 wheel-smoke assertions were strengthened for CR2 protocol flags, settings/binding, attach/detach and manifest operations; pre-existing legacy e2e files were left untouched.

R11 (`b6dacca`) implemented DEF-1 managed token-binding recovery: additive helper protocol-1 `OBSERVE` binding path over fixed own-user `squeue`/`sacct` templates, typed transport/direct+mux payloads, gateway verification of persisted partition/name/token/user, and retryable fail-closed uncertainty with one terminal release.

R12 (`impl/r12-recovery-fixture`) aligned integration fixtures to that contract:

- `managed_binding_row()` builds canonical scheduler observation rows from the persisted record (`partition`, `computemcp-<job_id>`, correlation-token `comment`, consistent `user`, `managed_job_id`); the default managed OBSERVE fixture uses the persisted `gpu-debug` partition.
- Q03 `after_accept` recovery now observes the canonical binding row and asserts recovered `slurm_job_id` `55555`, `PENDING`, retained charge, cleared uncertainty, replay id and one typed binding OBSERVE request with no duplicate submit.
- Added fail-closed integration coverage for mismatched partition, wrong/missing comment, wrong/missing job name, invalid/conflicting user, multiple rows and conflicting state; all retain uncertainty and charge, attempt no resubmit/cancel and still block the pool slot.
- Added real bundled-helper recovery tests forcing the fixed `squeue` (`%i|%T|%P|%j|%u|%k`) and `sacct` (`JobID,State,Partition,Account,User,JobName,Comment`) binding projections against FakeSlurm, with no second `sbatch`.

## L3 recorded gaps and scope boundaries

- **GAP-1 (intermittent route test):** full-suite run 1 failed once in `tests/test_route_integration.py::test_dial_started_during_refresh_teardown_does_not_use_old_forward` (`assert login.state["max_channels"] == 1` → `2`). The test file is unchanged from baseline `038151e`, passed 5/5 in isolation and 23/23 as a file, and full-suite run 2 passed 1826/1826. Reported in `artifacts/l3/gaps.md`.
- **GAP-2 (`git diff --check 038151e..HEAD`):** **RESOLVED by R14.** At L3 it exited 2 with four `new blank line at EOF` findings: `src/compute_mcp/bundles/computemcp-slurm/computemcp-slurm-ops.py:3507`, `src/compute_mcp/slurm_draft.py:5600`, `tests/fakes/slurm_ops.py:2420`, `tests/test_slurm_helper.py:2566`. R14 removed the trailing blank lines so each file ends with a single newline; `git diff --check 038151e..HEAD` and working-tree `git diff --check` both exit 0.
- **GAP-3 (`computeMCP-mcp --help`):** **RESOLVED by R14.** At L3 it exited 0 with empty stdout/stderr because `src/compute_mcp/mcp_server.py:main()` had no argument parser and ran `mcp.run("stdio")` (unchanged from baseline `038151e`). R14 added a minimal `build_parser()`/`main(argv)` using argparse: `-h/--help` prints usage, the stdio/gateway description and all 31 tool names and exits 0; unknown arguments exit 2 with a clear argparse error; a normal no-argument invocation still runs `mcp.run("stdio")` with unchanged client environment handling and cleanup. Verified by `tests/test_mcp_server.py::test_mcp_cli_help_lists_tools_and_rejects_unknown_args`, `tests/test_mcp_server.py::test_mcp_help_lists_every_registered_tool`, `tests/test_mcp_server.py::test_mcp_main_runs_stdio_serving_when_no_help_requested`, `tests/test_slurm_cli.py::test_t04_console_scripts_help_non_empty` and `tests/test_slurm_cli.py::test_t04_mcp_help_entry_point_unknown_args_fail_clearly`.
- **Scope boundary:** `plan.md` and `HANDOFF.md` define 32 acceptance IDs (the sections above). The implementation guide's extra IDs C06/C07, H01-H04, M01-M03 and R01-R03 (named presets, queue-local environment bindings, queue provisioning hooks) have no named tests in this branch; the F2 queue-environments follow-up (QE01-QE23, `computeMCP-queue-environments-follow-up.md`) is covered in the F2 section below.

## Site-dependent / unverified limitations

- Real Slurm scheduler/version behavior: exact `sinfo`/`squeue`/`sacct`/`sacctmgr` formats, private accounting, site plugins for `sbatch --test-only`, association/billing visibility, and scheduler-side account/QoS enforcement were not exercised; R11/R12 binding recovery was verified against FakeSlurm's fixed projections, not a live scheduler.
- Real login-node provisioning: R9/R10/R11/R12 exercise the shipped helper with a stub `computemcp-provision.sh` and fixed fake Slurm tools; real `prepare`/`attach`/`detach` hooks, container runtime (`apptainer`/`docker`), protected settings permissions, `--export=NONE`, and runtime endpoint probes on site hardware remain operator checks.
- Real SSH MaxSessions=1/sshd behavior for managed typed direct/mux: R10 uses F1 `MuxTestHarness` for transport accounting and an in-process AsyncSSH loopback container for exec/PTY/SFTP; the managed typed path was not run against a real sshd.
- Site isolation prerequisites (untrusted container cannot authenticate to Slurm, reach sockets, modify trusted helpers/credentials) and operator-only production bundle deployment/auto-deploy remain site checks.
- Interactive/MFA route opening and real remote-home expansion were not tested; `open_target` used the route-opener test seam.
- Final documentation/skill/config-example/doc-contract sweep was completed by L3 at `543a8c5` (`config.example.toml` loads, `tests/test_docs_contract.py` 10 passed, worked C05 renders 1/2/4 GPUs); live site values and the operator-only site checklist review remain operator checks.
- The F2 queue-environments follow-up (QE01-QE23) was out of scope for the L3 phase-1 branch; it is covered by the F2 section appended below on the stacked F2 branch.
- Clean-wheel T04 install in the fresh L3 `venv-l3b` succeeded using the container's populated pip cache/package index for third-party dependencies (asyncssh, aiohttp, mcp, tomlkit); a populated cache or package index remains an environment prerequisite (not faked), and wheel contents/entry points/package data/manifest were independently verified.
- Existing fixed-port-31000 `tests/test_tunnel.py` tests were not part of the I1 suite; L3 ran them in the serialized full-suite runs and they passed (run 2: 1826 passed, 0 failed). Concurrent pytest runs or an externally occupied port 31000 remain an environmental constraint; serialize full-suite runs.

---

# F2 queue-local environments acceptance matrix (QE01-QE23)

This section covers the config v2 / queue-local environments follow-up
(`computeMCP-queue-environments-follow-up.md`) on the stacked F2 branch. The
phase-1 32-ID evidence above (C01-C05, P01-P05, Q01-Q06, I01-I04, D01-D05,
T01-T04, E01-E03) remains mapped and is exercised unchanged by the legacy
suite (`tests/integration/test_legacy_regression.py` plus the existing
integration/e2e files).

All QE integration/e2e tests use real TOML config/include/token files passed
through `load_config`, a real `Gateway` behind an in-process aiohttp
`TestServer` on an ephemeral port, real `computeMCP-gatewayctl` /
`computeMCP-slurm` subprocesses and the in-process MCP server. Scheduler,
SSH, container runtime and bundled shell helpers are fakes executed inside
per-test temporary roots; no live cluster, network host or secret is used.

| ID | Integration/e2e evidence (branch tests) | Result |
|---|---|---|
| QE01 | `tests/integration/test_qe_config_env.py::test_qe01_examples_a_d_load_two_queues_three_deployments_recipe_precedence_no_synthetic_targets` | PASSED |
| QE02 | `tests/integration/test_qe_config_env.py::test_qe02_environment_default_implicit_failure_no_fallback_http_cli_mcp` | PASSED |
| QE03 | `tests/integration/test_qe_config_env.py::test_qe03_example_e_table_cpu_only_over_cap_full_node_conflicts_cli_http_mcp_no_submit` | PASSED |
| QE04 | `tests/integration/test_qe_access_isolation.py::test_qe04_two_users_inherited_dotted_wildcard_cache_pagination_no_disclosure` | PASSED |
| QE05 | `tests/integration/test_qe_config_env.py::test_qe05_privileged_local_keys_injected_params_mixed_schema_atomic_reload` | PASSED |
| QE06 | `tests/integration/test_qe_lifecycle_quota.py::test_qe06_concurrent_envs_last_queue_slot_one_dispatch_bucket_after_restart` | PASSED |
| QE07 | `tests/integration/test_qe_deployment.py::test_qe07_same_recipe_two_queues_pin_rotation_generation_reattach_direct_mux[direct]` and `[mux]` (fake typed transport on direct/mux managed route; isolated env dirs, pin rotation, stale generation, frozen reattach, no duplicate submit); `tests/integration/test_r3_release_matrix.py::test_remediation_10_build_stage_generation_runtime_rules_preview_http_cli_mcp`; `tests/test_r3_build.py::test_remediation_10_login_build_manifest_v2_second_client_rebuild_and_old_generation` | PASSED |
| QE08 | `tests/integration/test_qe_deployment.py::test_qe08_login_compute_hooks_build_paths_preview_test_never_runs_hooks`; `tests/integration/test_r3_release_matrix.py::test_remediation_10_build_stage_generation_runtime_rules_preview_http_cli_mcp`; `tests/integration/test_r3_release_matrix.py::test_remediation_release_real_shell_manifest_v2_host_key_interrupted_module` | PASSED |
| QE09 | `tests/integration/test_qe_stubs.py::test_qe09_discoverable_non_submittable_draft_canonical_pending_trust_no_install_grants` | PASSED |
| QE10 | `tests/integration/test_qe_migration.py::test_qe10_offline_migration_single_binding_include_grants_preserves_effective_no_live_writes`; `tests/integration/test_r3_release_matrix.py::test_remediation_09_migration_cli_modes_and_two_writer_candidate_preserved`; `tests/test_slurm_migrate.py::test_concurrent_migration_writers_publish_exactly_once`, `test_migration_permission_failure_preserves_modes_and_cleans_staging`, `test_migration_short_write_failure_cleans_staging_and_preserves_modes`, `test_migration_validation_failure_removes_only_owned_candidate` | PASSED |
| QE11 | `tests/integration/test_qe_migration.py::test_qe11_multi_preset_single_deployment_implicit_base_unresolved_blocking` | PASSED |
| QE12 | `tests/integration/test_qe_migration.py::test_qe12_legacy_cli_mcp_preset_canonical_unsupported_gateway_explicit_failure` | PASSED |
| QE13 | `tests/integration/test_qe_lifecycle_quota.py::test_qe13_replay_reload_lost_ack_revoked_cleanup_and_rollback`; `test_qe13_pending_preupgrade_migration_unsupported_history_and_cleanup`; `tests/e2e/test_qe_workflow_e2e.py::test_qe_workflow_config_http_cli_mcp_submit_shell_deploy_reattach`; R3 remediation: `tests/integration/test_r3_gateway_matrix.py::test_remediation_01_two_targets_terminal_history_http_cli_mcp_restart[forward/reversed]`, `test_remediation_03_binding_mismatch_duplicate_stale_accounting_zero_cancel_positive_match`, `test_remediation_06_barrier_poll_stop_terminal_attach_no_revert_counters_exact`, `test_remediation_11_cli_mcp_preview_status_unavailable_admission_blocked`; `tests/integration/test_r3_helper_gateway.py::test_remediation_05_real_helper_missing_id_sacct_fallback_states_requeue_failure_release_next_slot`, `test_remediation_12_real_helper_stdout_stderr_separation_ack_estimate_timeout`, `test_remediation_12_submit_timeout_is_unknown_single_invocation`; `tests/integration/test_qe_lifecycle_quota.py::test_remediation_11_preview_status_unavailable_not_zero_usage_and_admission_blocked` | PASSED (R3-W4B-DEF-1 exposed at `a4c7c6d` and fixed at `5fbee40`; integration test passes, see R3 section) |
| QE14 | `tests/integration/test_qe_parity.py::test_qe14_cli_http_mcp_equal_plans_costs_errors_inventory_help_docs`; `tests/e2e/test_qe_workflow_e2e.py::test_qe_workflow_config_http_cli_mcp_submit_shell_deploy_reattach`; `tests/test_slurm_cli_v2.py::test_qe14_*`; multi-node wording: `tests/integration/test_r3_release_matrix.py::test_release_multi_node_scope_wording_cli_mcp` | PASSED |
| QE15 | `tests/integration/test_qe_legacy_inclusion.py::test_qe15_legacy_loader_unprofiled_environment_docker_shared_unchanged`; legacy 32-ID suite (`tests/integration/test_legacy_regression.py`, 87 existing integration/e2e tests) | PASSED |
| QE16 | `tests/integration/test_qe_deployment.py::test_qe16_container_account_precedence_two_accounts_route_unchanged_fail_closed`; `tests/integration/test_qe_deployment.py::test_remediation_02_job_dial_target_captures_final_ssh_username_direct_mux_reload_evict_reconnect`; `tests/integration/test_qe_deployment.py::test_qe16_pending_trust_job_refused_then_operator_binds_once_direct_mux_restart`; `tests/integration/test_qe_deployment.py::test_remediation_07_pending_pin_binding_exact_generation_stale_conflict_rejected` | PASSED |
| QE17 | `tests/integration/test_qe_deployment.py::test_qe17_home_base_clean_home_shared_clean_home_traversal_rebuild` | PASSED |
| QE18 | `tests/integration/test_qe_deployment.py::test_qe18_clean_fakeroot_override_digest_immutable_isolation_concurrency`; `tests/e2e/test_qe_workflow_e2e.py::test_qe_workflow_config_http_cli_mcp_submit_shell_deploy_reattach`; `tests/integration/test_r3_release_matrix.py::test_remediation_release_real_shell_manifest_v2_host_key_interrupted_module`; `tests/test_r3_build.py::test_remediation_release_container_host_key_outside_writable_sandbox_and_fail_closed`, `test_remediation_release_module_setup_preflight_and_explicit_init`, `test_remediation_release_compute_cold_cache_second_client_home_and_interrupted` | PASSED (fake Apptainer only) |
| QE19 | `tests/integration/test_qe_stubs.py::test_qe19_empty_stub_with_without_client_entry_no_allocation_test_implicit_env` | PASSED |
| QE20 | `tests/integration/test_qe_stubs.py::test_qe20_stub_test_grant_missing_pair_hidden_assoc_activation_no_submit_grant` | PASSED |
| QE21 | `tests/integration/test_qe_lifecycle_quota.py::test_qe21_race_v100_envs_h100_caps_restart_lower_caps_inherit_zero` | PASSED |
| QE22 | `tests/integration/test_qe_migration.py::test_qe22_split_includes_credentials_legacy_quotas_dotted_wildcard_aliases_unpriced`; `tests/integration/test_r3_release_matrix.py::test_remediation_09_migration_cli_modes_and_two_writer_candidate_preserved`; `tests/test_slurm_migrate.py::test_concurrent_migration_writers_publish_exactly_once` | PASSED |
| QE23 | `tests/integration/test_qe_config_env.py::test_qe23_complete_v2_loader_approval_ui_cli_reload_mixed_acl_stub_typo_legacy`; `tests/integration/test_qe_legacy_inclusion.py::test_qe23_legacy_parser_and_acceptance_matrix_legacy_ids_intact` | PASSED |

Additional focused unit evidence on the F2 branch: `tests/test_config_v2.py`,
`test_slurm_policy_v2.py`, `test_slurm_plan_v2.py`, `test_jobs_v2.py`,
`test_environment_deployment.py`, `test_slurm_inspect_v2.py`,
`test_slurm_draft_v2.py`, `test_slurm_migrate.py`, `test_auth.py`,
`test_enrollment.py`, `test_setup.py`, `test_gateway_v2.py`,
`test_slurm_cli_v2.py`, `test_bundle_v2.py` (328 passed in the I1F baseline
collection; later R-F2A/R-F2B/R-F2C additions and the final suite at
`f4fe633` are recorded above).

## F2 defects, rework and review closure

- **DEF-F2-I1F-1 (pre-existing intermittent `gatewayctl approve` leading-dash
  enrollment id) — CLOSED by R-F2B (`2111c0de1fd231339a3925a2a4eebf2a1dc36b19`).**
  Enrollment request-id generation now re-rolls an id whose first character
  is `-` (and collisions) while keeping the `new_token(9)` format/length;
  `approve`/`deny` accept leading-dash ids positionally, via `--request-id`/
  `--request-id=ID`, and after a literal `--`, rejecting conflicting
  positional+flag sources. Regression tests cover generator re-roll/collision,
  parser forms, CLI approve/deny paths with grant flags, legacy leading-dash
  ids and unchanged error text (`tests/test_control.py`,
  `tests/test_enrollment.py`, `tests/test_slurm_cli_v2.py`); focused suite
  **343 passed** (`artifacts/f2/rf2b/pytest.log`). The previously intermittent
  legacy e2e `test_e01`/`test_c02` failure no longer applies.
- **G1F interface defects — fixed by R-F2A (`1b045bf4d27b53300d0e0b764b1a96a1701d9f9c`, focused suite 559 passed, `artifacts/f2/rf2a/validation.log`):**
  1. **Multi-line compute provision hook:** `COMPUTEMCP_COMPUTE_PROVISION_ENV`
     is in the managed multi-line settings allowlist, consistently across
     `JobRecord`, `_settings_bytes`, `reserve_intent` and the D1F
     bundle/helper allowlist, so newline-separated compute hooks are accepted
     while non-allowlisted newline keys are still rejected before dispatch.
  2. **Explicit v2 admin identity:** v2-only `[clients.<id>] admin = true`
     (boolean, default false) authorizes admin/operator routes without setting
     `allow_all`, without wildcard target access and without queue/environment/
     quota grant widening. Implicit legacy admin bypasses require `allow_all`;
     legacy v1 admin is unchanged; `/v1/clients` adds an additive `admin`
     boolean.
  3. **Queue/environment-scoped accept-new pin write-back + operator enrollment
     API:** canonical v2 accept-new requires an explicit valid runnable queue
     and local environment with authorization, writes only the single local
     `[targets.T.queues.Q.environments.E]` table via
     `pin_queue_environment_host_key`/atomic `apply_config`, leaves recipe,
     target-table and sibling queue/environment tables untouched, and fails
     closed on missing, ambiguous, unknown, stub, recipe-only, unauthorized or
     non-accept-new contexts. `Gateway.enroll_environment_host_key(...)`
     provides explicit operator enrollment; canonical job connections apply the
     frozen deployment pin and fail closed until enrollment (no implicit
     target pin); legacy v1 accept-new write-back is unchanged.
- **R-F2C polish (`a385f1ea04ba53b9d305c4c74a236a613fdacbd5`, focused suite 52 passed, `artifacts/f2/rf2c/pytest.log`):** fixed three review nits — added `--access-queue-shared-use` to the v2 approval example in `docs/config-v2.md`, distinguished MCP queue-alias filters from physical-partition inventory wording in `mcp_server.py`, and accepted equivalent preset-rejection wording in the QE12 assertion.
- **EOF cleanup (`f4fe633581d6138139d14ba7ea2216e62388a886`):** removed trailing blank lines at EOF in `src/compute_mcp/slurm_migrate.py` and `tests/test_slurm_draft_v2.py`; both range diff-checks exit 0.
- **F2 review verdicts:** R1a **APPROVE** (two LOW fail-closed observations); R1b **PASS** (three polish nits fixed by R-F2C, `a385f1e`).

## F2 decisions recorded by I1F

- **Presets/bindings absent on actual base:** the actual v1 base has no
  `Q.bindings`/`Q.presets`/`Q.default-preset` or provisioning hooks. v2
  rejects those keys with migration hints; the offline migration reports
  synthetic/legacy preset-binding inputs as blocking unresolved conversions.
  QE10 validates a single explicit environment/legacy dotted binding through a
  split include graph; QE11 verifies multi-preset/multi-alias/implicit-base/
  unresolved-alias variants block without splitting identities or cloning keys.
- **Discovery/test placement:** `T.slurm.inspect.fields` and queue-local
  `Q.test` are authoritative. v2 rejects `T.slurm.discovery`, `T.slurm.tests`,
  `T.slurm.queues` and legacy client grant lists atomically.
- **Version and include semantics:** absent `config-version` keeps the legacy
  parser unchanged; `config-version = 2` is entry-only (include files may not
  declare it); unsupported/mixed schemas fail closed and never fall back to a
  legacy parser. Old helpers advertise `environment_support = false` and
  canonical environment submit fails with stable `unsupported`.
- **Admin identity:** v2 uses explicit `[clients.<id>] admin = true` (boolean,
  default false). It authorizes operator/admin routes only and never sets
  `allow_all`, wildcard targets, queue/environment grants or quota widening.
  Legacy v1 admin remains `targets = ["*"]` (`allow_all`).
- **Pins:** local `Q.environments.<name>.host_key_sha256` owns deployment
  trust; target recipes cannot set pins and target pins are not inherited.
  Write-back edits only the single declaring queue-local env table
  (`pin_queue_environment_host_key` / context-aware accept-new) and fails
  closed on ambiguous or unauthorized context. Explicit operator enrollment is
  available through `Gateway.enroll_environment_host_key(...)`/config; no HTTP
  route or `gatewayctl` subcommand for queue-local pin enrollment exists yet,
  so operator enrollment remains a config/API step.
- **Multi-node accounting/rendering:** Example E table values are per node;
  gateway `resources` reports total `nodes * per-node` while rendered argv
  carries per-node flags. Multi-node full/exclusive requests clear inherited
  partial environment defaults and reject explicit partial overrides before
  any remote submission.
- **Shared jobs:** v2 shared use/create is separate from displayed private
  max-jobs and charged once physically on pool/partition; legacy v1 shared
  queue-limit behavior is preserved unchanged.
- **Drafts:** v2 include fragments omit `config-version` (entry-only), carry
  no clients/credentials/pins/hooks/protected paths, use a separate ACL patch,
  mark `trust_status: pending`, and stub drafts emit no installer artifact and
  no grants. Pending trust does not block a complete-fragment installer
  apply, but a canonical environment without a pin fails closed at
  connection/attach until operator pin enrollment.
- **Migration safety:** candidate output is a single offline
  `gateway.v2.toml` (0700 dir / 0600 file); report-only default never writes;
  destination overwrite/symlink/unsafe path blocks; path relocation is
  reported for operator review; inputs and legacy active config remain
  untouched until an explicit operator switch.

## F2 site-dependent / unverified limitations and follow-ups

- Real Slurm scheduler versions/projections, `sbatch --test-only` site plugin
  behavior, Apptainer/clean SIF account/UID/GID verification, host filesystem
  permissions and login-node module hooks are exercised only against fake
  executors, loopback/fake transport helpers and temporary roots. Site
  validation remains an operator check.
- The pre-existing intermittent `gatewayctl approve` leading-dash enrollment-id
  defect (`DEF-F2-I1F-1`, previously seen in `test_e01`/`test_c02`) is
  **CLOSED by R-F2B (`2111c0d`)**; it is retained here for provenance. See
  `artifacts/f2/i1f/defects.md` and the F2 defects section above.
- **Operator pin-enrollment route/CLI absent:** `Gateway.enroll_environment_host_key`
  and `config.pin_queue_environment_host_key` exist, but no HTTP route or
  `gatewayctl` subcommand is exposed for queue-local pin enrollment; operator
  enrollment is a config/API step. Pending-trust drafts do not block
  complete-fragment installer apply, but a canonical environment without a pin
  fails closed at connection/attach until operator pin enrollment; automatic
  first-key exchange during managed connect is not wired.
- **Intermittent unchanged route test (GAP-1):** the full-suite intermittent
  failure of `tests/test_route_integration.py::test_dial_started_during_refresh_teardown_does_not_use_old_forward`
  can recur (unchanged from baseline); it passed in the final `f4fe633` full
  suite. Re-run the test in isolation if it recurs.
- **Fixed port 31000 serialization:** `tests/test_tunnel.py` binds fixed TCP
  port 31000; serialize full-suite runs (never concurrent pytest runs or an
  occupied port 31000). The final `f4fe633` full suite was run serialized.
- **No CI workflow:** the repository has no `.github` CI workflow; validation
  is manual serialized commands (full suite, integration/e2e, docs-contract,
  diff-checks), as recorded above.
- S1F completed `config.example.toml`, `examples/**`, docs/skill/CHANGELOG
  updates and `tests/test_docs_contract.py` v2 assertions at `5e1569c`
  (`tests/test_docs_contract.py`: 16 passed); QE14 also asserts the packaged
  CLI/MCP/shim help surface, the existing `config.example.toml` real-loader
  check and both legacy/QE matrix mappings.
- No live cluster or production secret was exercised; the operator
  pin-enrollment HTTP/CLI route remains absent. F2 validation is the serialized
  full suite at `f4fe633` (local **2127 passed, 0 failed**; remote `hal`
  clean-venv **2127 passed, 0 failed, 9 warnings** in 300.29 s at the same SHA,
  no live cluster/Slurm contact) and the serialized `pytest -q tests/integration
  tests/e2e` run at `be23619` (phase-1 L3 wheel/clean-venv packaging evidence
  and remote `hal` run at `543a8c5` are retained above).


---

# R3 remediation acceptance refresh (review findings 01-12 + release checks)

Review source: `computeMCP-PR-52-review.md` (2026-12-18). Product remediation head
remains `5fbee406f340211ba1a6208fdac4f9aa336dd088` (`c69f37a..5fbee40`: findings 01-12 from
W1A/W1B/W1C/W2A/W2B/W3A/cfg, W4B integration/e2e acceptance, cfg `a4c7c6d`, docs `5379f71`,
tests `90e78c3`, and DEF-1 fix `5fbee40`); docs commit
`a88a7a40496f470f09e29a1505adc3ce82932cc2` records R3 final validation on the
product-identical tree and final branch-head
`f1f9099d47caf961a8656ddaa7ea2cae7b7566f9` incorporates the R3 rerun, remote `hal` and
matrix2 documentation evidence without changing product or tests. Legacy 32-ID and QE01-QE23
rows above are retained; this section records the
remediation mapping and validation.

## Validation at final remediation head 5fbee40 (L3-R3, seeded `venv-l3-r3a`; historical)

- Environment: Linux x86_64, CPython 3.12.3, fresh seeded venv
  `/tmp/alpaka-orchestration/cm-slurm-20261217/venv-l3-r3a`
  (`python3 -m venv`; `pip install --upgrade pip setuptools wheel` -> pip 26.3.1,
  setuptools 84.2.1, wheel 0.48.0; `pip install -e '.[test]'`; pytest 9.2.0,
  pytest-asyncio 1.5.0, asyncssh 2.24.2, aiohttp 3.14.5, tomlkit 0.15.3; `pip check`:
  No broken requirements found). No other local pytest active; all pytest runs serialized.
- First clean seeded local full run at product `5fbee40` (venv seeded
  pip/setuptools/wheel, pytest 9.2.0; `python -m pytest -q -rs`, serialized):
  **2240 passed, 1 failed, 0 skipped, 0 xfailed, 9 warnings** in 815.39 s (wall 819.48 s;
  `artifacts/r3/l3/full-suite.log`). The single failure was
  `tests/test_mux_helper.py::test_typed_timeout_and_response_oversize_fail_closed_isolated`
  (`assert len(calls) == 1` got 0: load-sensitive timing flake where the 0.2 s in-process
  helper timeout fires before the stub call-log write). Targeted reruns passed 6/6 in
  isolation (single + 5x; `artifacts/r3/l3/mux-timeout-rerun.log`) and 26/26 as the whole
  file. Reported without hiding; no unresolved product failure.
- Isolated serialized full-suite rerun at product-identical matrix/docs commit
  `a88a7a4` (no concurrent pytest; exit 0; `artifacts/r3/l3/pytest-rerun.log`):
  **2241 passed, 0 failed, 0 skipped, 0 xfailed, 9 warnings** in 608.66 s.
- Remote `hal` clean seeded full suite at product `5fbee40` (fresh tar + fresh seeded
  venv; exit 0): **2241 passed, 9 warnings** in 365.93 s.
- Targeted remediation selection (task-5) at `5fbee40`: **57 passed**.
- Integration/e2e at `5fbee40` (`pytest -q -rs tests/integration tests/e2e`) ->
  **135 passed, 0 failed, 0 skipped** in 246.76 s (wall 249.90 s;
  `artifacts/r3/l3/integration-e2e.log`). All QE01-QE23 and R3 HTTP/CLI/MCP/helper
  regressions pass, including DEF-1's
  `tests/integration/test_r3_helper_gateway.py::test_remediation_12_test_only_estimate_gateway_propagation`.
- T04 clean-wheel at `5fbee40`: `python -m pip wheel --no-deps . -w dist` built
  `computemcp_gateway-0.2.0-py3-none-any.whl` (641053 bytes, sha256
  `424ce0c33b629c46f46910f91fcae8d9e986af91e651d7fc256499d1679b5419`;
  `artifacts/r3/l3/wheel-build.log`). Fresh venv
  `/tmp/alpaka-orchestration/cm-slurm-20261217/venv-l3-r3b` (pip 26.3.1, setuptools 84.2.1,
  wheel 0.48.0) installed the built wheel with third-party dependencies resolved from the
  container pip cache/index and pytest/pytest-asyncio (`artifacts/r3/l3/clean-install.log`);
  `pip check`: No broken requirements found; `compute_mcp` resolves to
  `venv-l3-r3b/lib/python3.12/site-packages/compute_mcp/__init__.py` (not the source tree).
  All five console scripts exit 0 with non-empty help: `computeMCP-gateway` 2226 B,
  `computeMCP-mcp` 1026 B, `computeMCP-gatewayctl` 3895 B,
  `computeMCP-handshake` 1427 B, `computeMCP-slurm` 1000 B (`artifacts/r3/l3/help/`).
  Specified packaging tests (`tests/e2e/test_wheel_install_smoke.py` and
  `tests/test_slurm_helper.py::test_built_wheel_ships_typed_helper_and_manifest`):
  **2 passed** in 29.80 s (wall 32.74 s); additional T04 packaging-data tests
  (`test_package_data_ships_mux_helper_in_built_wheel`,
  `test_t04_wheel_entry_points_manifest_package_data_and_help`,
  `test_t04_bundle_ships_typed_helper_manifest_revision_and_modes`,
  `test_remediation_10_manifest_v2_fields_and_mutable_tag_no_false_verification`):
  **4 passed** in 4.56 s (`artifacts/r3/l3/packaging-tests.log`). Installed
  `bundle-manifest.json` ships `bundle_revision=1`, `helper_protocol=1`,
  `renderer_revision=computemcp-slurm-renderer-v1`,
  historical `parser_version=computemcp-slurm-ops-parser-v2` (current parser contract is
  `computemcp-slurm-ops-parser-v3`), `operations` incl. `ATTACH`/`DETACH`,
  capability flags `environment_support`, `managed_binding_v1`, `stdout_stderr_separated`,
  `test_only_estimate`, `build_manifest_v2`, and `parser_versions` (historical
  squeue/sacct/binding v2); build manifest v2 records `build_manifest_version`, `source_identity_verified`,
  `recipe_build_revision` and `build_revision` with `source_identity_verified=false` for
  mutable tags.
- Docs/config checks at `5fbee40`: `pytest -q tests/test_docs_contract.py` ->
  **19 passed** in 9.88 s (`artifacts/r3/l3/docs-contract.log`; includes real-loader
  `test_config_v2_example_loads_with_real_loader`, documented TOML/JSON snippet parsing,
  CLI/MCP/skill sync and internal-link resolution). Explicit probe
  `load_config("examples/config-v2.example.toml", token_file=...)` loaded v2 schema
  (`config_version=2`, policy target `rosi`) and `load_config("config.example.toml")`
  loaded legacy targets (`artifacts/r3/l3/config-loader-probe.log`).
- Range diff-checks and attribution: `git diff --check 038151e..HEAD` and
  `git diff --check c69f37a..HEAD` both exit 0
  (`artifacts/r3/l3/diff-check-attribution.log`). All **58/58** commits in
  `038151e..f1f9099` (56 product commits through `5fbee40` plus docs commits
  `a88a7a4` and `f1f9099`) have author and committer `René Widera <r.widera@hzdr.de>` and
  exactly one last-line trailer
  `Co-authored-by: psychocoderHPC-bot <330351933+psychocoderHPC-bot@users.noreply.github.com>`
  with no trailing blank line. Worktree clean (`git status --porcelain` empty).
  Secret/debris scan over the tracked tree and added lines: no high-signal secrets,
  private keys, embedded-credential URLs or credential assignments; no tracked build
  directories, virtualenvs, logs, `.pyc` files or oversized binaries (only historical
  validation records mention `/tmp/...` paths) (`artifacts/r3/l3/secret-debris-scan.log`).
- Earlier W4B validation at `a4c7c6d` (seeded `venv-w4b`, retained as history):
  integration/e2e **134 passed, 1 failed** in 242.37 s; the failure was
  `test_remediation_12_test_only_estimate_gateway_propagation`, exposing R3-W4B-DEF-1
  (fixed at `5fbee40`); docs-contract **16 passed**; focused R3 unit selection
  **232 passed**. Baseline before W4B fixture updates was **112 passed, 8 failed** (all
  integration/e2e fixture mismatches, fixed test-side without weakening assertions).

## Review findings 01-12 mapping

| Finding | Unit evidence (selected) | Integration/e2e evidence through gateway (TestServer/CLI/MCP or real helper) | Result |
|---|---|---|---|
| 01 exact managed ID through query/cancel/reconcile | `tests/test_r3_gateway.py::test_remediation_01_http_query_reconcile_cancel_exact_job_identity_restart[forward/reversed]` | `tests/integration/test_r3_gateway_matrix.py::test_remediation_01_two_targets_terminal_history_http_cli_mcp_restart[forward/reversed]` (two live targets + older terminal record same numeric ID; HTTP GET, MCP/CLI `job-status`, reconcile, HTTP cancel only hit second transport; other job/charges unchanged; reversed creation order/restart) | PASSED |
| 02 dial frozen container account/pin | W2A gateway/ssh focused tests; `tests/test_gateway_v2.py::test_qe16_qe18_gateway_account_precedence_clean_fakeroot_and_reattach` | `tests/integration/test_qe_deployment.py::test_remediation_02_job_dial_target_captures_final_ssh_username_direct_mux_reload_evict_reconnect` (captures final SSH connector username/pin for dev/benchmark direct+mux, cache eviction/reconnect, reload old/new, restart) | PASSED |
| 03 known-ID binding verification | `tests/test_r3_gateway.py::test_remediation_03_mismatched_recycled_duplicate_binding_and_cancel`; `...old_helper_capability...`; `tests/test_slurm_helper.py::test_remediation_03_known_id_observe_and_cancel_verify_name_token_partition_user_and_refuse_mismatch`; `tests/test_slurm_transport.py::test_remediation_03_transport_observe_cancel_binding_fields_and_legacy_fail_closed`; R4-C inspection comment verification: `tests/test_slurm_helper.py::test_r4_c_squeue_comment_schema_is_bounded_and_versioned`, `tests/test_slurm_helper.py::test_r4_c_inspect_jobs_and_diagnose_return_bounded_comment`, `tests/test_slurm_inspect.py::test_i03_jobs_and_diagnose_reject_recycled_id_without_comment` | `tests/integration/test_r3_gateway_matrix.py::test_remediation_03_binding_mismatch_duplicate_stale_accounting_zero_cancel_positive_match` (same id/user/partition foreign name/comment, duplicate contradictory rows, stale accounting -> no metadata/terminal/release and zero cancel; positive matching cancel; old helper fail-closed); R4-C inspection jobs/diagnose require the exact durable `%k` comment/token with no fallback (`tests/test_r3_inspect.py`, `tests/integration/test_inspection_http.py::test_i03_recycled_ids_same_uid_private_accounting_missing_estimate_unknown_reason_http`) | PASSED (R3; R4-C inspection comment binding added) |
| 04 real node lists/arrays | `tests/test_slurm_helper.py::test_remediation_04_real_squeue_rows_pending_reason_multinode_ranges_running_completing_and_unrelated_arrays`; `tests/test_r3_inspect.py::test_r3_04_projection_real_helper_rows_nodelist_states_and_arrays`; `tests/test_slurm_transport.py::test_remediation_04_transport_capabilities_and_v2_nodelist_rows` | `tests/integration/test_r3_helper_gateway.py::test_remediation_04_real_helper_rows_projection_arrays_and_managed_attach` (real helper -> projection -> gateway HTTP `jobs` with pending reason, `gpu[01-02,06]`, `COMPLETING`, `gpu[01-02],gpu06`, unrelated arrays; managed job progresses through OBSERVE to ATTACH/READY) | PASSED |
| 05 purged/cancelled/requeue accounting | `tests/test_slurm_helper.py::test_remediation_05_purged_missing_id_bounded_sacct_fallback_and_failure_codes_distinct`; `tests/test_jobs_recovery.py::test_remediation_05_terminal_state_fixtures_requeue_delayed_accounting_release_once`; `tests/test_r3_gateway.py::test_remediation_05_terminal_states_unavailable_codes_release_once_next_slot` | `tests/integration/test_r3_helper_gateway.py::test_remediation_05_real_helper_missing_id_sacct_fallback_states_requeue_failure_release_next_slot` (missing-ID squeue nonzero -> sacct fallback; `CANCELLED by 1000`/`DEADLINE`/`BOOT_FAIL`, requeue, delayed accounting, controller failure; release once, next slot claims, no scancel) | PASSED |
| 06 serialized transitions | `tests/test_jobs_hardening.py::test_remediation_06_*`; `tests/test_r3_gateway.py::test_remediation_06_poll_stop_attach_barriers_never_revert_or_publish` | `tests/integration/test_r3_gateway_matrix.py::test_remediation_06_barrier_poll_stop_terminal_attach_no_revert_counters_exact` (deterministic barriers over HTTP status/cancel; poll-vs-stop, attach-vs-stop, poll-vs-terminal; cancellation never reverts, no stale endpoint, usage counters exact) | PASSED |
| 07 pending-trust bootstrap | `tests/test_jobs_v2.py::test_remediation_07_identity_binding_digest_revision_and_one_time_flag` | `tests/integration/test_qe_deployment.py::test_qe16_pending_trust_job_refused_then_operator_binds_once_direct_mux_restart`; `test_remediation_07_pending_pin_binding_exact_generation_stale_conflict_rejected` (refused pending-trust, operator bind fingerprint, same job dials without resubmit, direct+mux, restart, stale/conflicting generation, admin-only local API) | PASSED |
| 08 timezone/accounting evidence | `tests/test_r3_inspect.py::test_r3_08_accounting_identity_timezone_dst_unknown_and_parity`; `tests/test_slurm_helper.py::test_remediation_08_accounting_emits_explicit_utc_iso_submit_identity_and_unknown_modes`; `tests/test_managed_binding_helpers.py::test_parse_scheduler_timestamp_explicit_timezone_epoch_and_dst` | `tests/integration/test_r3_gateway_matrix.py::test_remediation_08_timezone_unknown_cancelled_before_start_lifecycle_inspection_parity` (non-UTC offsets, cancelled-before-start, Unknown/zone-less times, reused-ID foreign comment; lifecycle vs inspection parity; DST boundary in unit helpers) | PASSED |
| 09 migration writer ownership | `tests/test_slurm_migrate.py::test_concurrent_migration_writers_publish_exactly_once`; `test_migration_permission_failure_preserves_modes_and_cleans_staging`; `test_migration_short_write_failure_cleans_staging_and_preserves_modes`; `test_migration_validation_failure_removes_only_owned_candidate` | `tests/integration/test_r3_release_matrix.py::test_remediation_09_migration_cli_modes_and_two_writer_candidate_preserved` (CLI existing-dir mode preservation + 0600 candidate; synchronized two-writer API race: one success, winner bytes intact, loser owns nothing, dir/input modes unchanged) | PASSED |
| 10 build manifest/generation | `tests/test_r3_build.py::test_remediation_10_login_build_manifest_v2_second_client_rebuild_and_old_generation`, `test_remediation_release_*`; `tests/test_slurm_policy_v2.py::test_remediation_10_*`; `tests/test_bundle_v2.py::test_remediation_10_manifest_v2_fields_and_mutable_tag_no_false_verification` | `tests/integration/test_r3_release_matrix.py::test_remediation_10_build_stage_generation_runtime_rules_preview_http_cli_mcp`; `test_remediation_release_real_shell_manifest_v2_host_key_interrupted_module` (login vs compute selected setup generation, runtime-only hooks, running job original image, manifest v2 fields/capability, protected host key bind/fail-closed, interrupted staging, module preflight login+compute) | PASSED (fake Apptainer/shell tools) |
| 11 snapshot unavailable | `tests/test_jobs_v2.py::test_remediation_11_store_snapshot_missing_malformed_unreadable_and_concurrent_terminal_transition` | `tests/integration/test_qe_lifecycle_quota.py::test_remediation_11_preview_status_unavailable_not_zero_usage_and_admission_blocked`; `tests/integration/test_r3_gateway_matrix.py::test_remediation_11_cli_mcp_preview_status_unavailable_admission_blocked` (missing/malformed/unreadable -> HTTP/CLI/MCP preview/status `unavailable` not zero; admission blocked; coherent concurrent terminal snapshot) | PASSED |
| 12 stdout/stderr separation/ack/estimate | `tests/test_slurm_helper.py::test_remediation_12_runner_warning_before_and_after_valid_id_multiple_ids_noisy_stderr_backpressure_timeout_single_sbatch`, `test_remediation_12_inspection_warning_success_and_malformed_ack_no_retry`, `test_remediation_12_test_only_estimate_parsed_absent_unparseable_and_diagnostics`; `tests/test_slurm_transport.py::test_remediation_12_transport_estimate_diagnostics_and_stdout_only_ack` | `tests/integration/test_r3_helper_gateway.py::test_remediation_12_real_helper_stdout_stderr_separation_ack_estimate_timeout` (warnings before/after id, multiple ids, malformed ack, noisy stderr, inspection warning, single sbatch/count/no retry); `test_remediation_12_submit_timeout_is_unknown_single_invocation`; `test_remediation_12_test_only_estimate_gateway_propagation` | PASSED at `5fbee40`: `test_remediation_12_test_only_estimate_gateway_propagation` exposed R3-W4B-DEF-1 at `a4c7c6d` (`slurm_draft.py` 10**9 cap dropped the current-era estimate; see `artifacts/r3/w4b/defects.md`) and passes after the `5fbee40` fix; all other finding-12 tests PASSED |

## Additional release checks

| Check | Evidence | Result / boundary |
|---|---|---|
| Writable container identity / host key protection | `tests/test_r3_build.py::test_remediation_release_container_host_key_outside_writable_sandbox_and_fail_closed`, `test_remediation_release_compute_cold_cache_second_client_home_and_interrupted`; `tests/integration/test_r3_release_matrix.py::test_remediation_release_real_shell_manifest_v2_host_key_interrupted_module` | PASSED against fake Apptainer: key generated per generation outside template/writable sandbox (`<image_dir>/identity`, 0700/0600), bind `:/computemcp-identity:ro`, sandbox copy/wrong mode/symlink/broad dir fail closed. Real Apptainer mount/mode enforcement remains operator canary. |
| Module setup in non-interactive trusted stages | `tests/test_r3_build.py::test_remediation_release_module_setup_preflight_and_explicit_init`; `tests/integration/test_r3_release_matrix.py::test_remediation_release_real_shell_manifest_v2_host_key_interrupted_module` | PASSED: bare `module` without initialized function fails closed before build/start in login prepare and compute `job.sh`, with actionable site-init guidance; explicit init fixture passes. Site init line remains operator-documented. |
| Pin/image lifecycle, cold compute build, home/account, interrupted publication | `tests/test_r3_build.py::test_remediation_release_compute_cold_cache_second_client_home_and_interrupted`; `tests/integration/test_r3_release_matrix.py::test_remediation_release_real_shell_manifest_v2_host_key_interrupted_module` | PASSED (fake runtime): cold compute-node build, second client reuse, non-root home usable, interrupted `.staging-*` ignored/not reused, incomplete generation/v1 manifest fail closed, old generation retained. Real Apptainer/SIF/account checks remain operator canary. |
| Operational scope: multi-node admission vs first-node launch | `tests/integration/test_r3_release_matrix.py::test_release_multi_node_scope_wording_cli_mcp`; `tests/test_control.py::test_release_multi_node_scope_in_preview_and_submit_confirmation`; `tests/test_mcp_server.py::test_release_multi_node_scope_in_mcp_preview_and_start`; `tests/test_slurm_cli_v2.py::test_release_multi_node_scope_rendering_helper_and_cli_outputs` | PASSED: CLI preview/job-status and MCP preview/start report "reserves N nodes; container and relay launch on first allocated node only"; single-node output unchanged. |
| Fixture/contract alignment | This branch updates `tests/integration/i1_helpers.py`, `qe_helpers.py`, `test_managed_lifecycle_cr2.py`, `test_managed_lifecycle_e2e.py`, `test_inspection_http.py` for complete binding rows, `managed_binding_v1` and R3-era parser v2 capabilities, test-only estimate/diagnostics fields, readiness fields and cluster alignment | PASSED (8 baseline integration/e2e fixture failures fixed without weakening assertions; R4 advances the deployed parser contract to v3) |

## R3 re-review verdicts

- **R3-RV-A: APPROVE.**
- **R3-RV-B: APPROVE WITH FIXES.** Accepted non-blocking, documented residuals:
  - Inherent Slurm verify-to-`scancel` TOCTOU: the helper verifies one unique binding row
    as close to cancel as Slurm permits; numeric IDs can be recycled between query and
    cancel because Slurm has no atomic verify-and-cancel token. Documented in
    `docs/slurm-managed-queues.md`; site canary must review cancellation/accounting.
  - Multi-node admission reserves/charges N nodes while container and relay launch on the
    first allocated node only; disclosed in CLI/MCP wording and docs.
  - Pre-existing LOW `recipe_build_revision_for` fallback swallow remains recorded;
    canonical environments delegate to the shared builder and the fallback emits the same
    v2 payload.
- R3-W4B-DEF-1 was found by W4B at `a4c7c6d` and fixed at `5fbee40`; no other remediation
  defects remain open.

## Site assumptions, operator checks and honest limitations

- No live Slurm, SSH login, site accounting, credentials, GPU or Apptainer runtime was used.
  Exact site missing-job stderr/exit codes, `sacct` timezone/format behavior, site `squeue`
  `%r`/`%N` wrapper output and accounting visibility still require captured sanitized
  scheduler fixtures from a supported site; only after explicit operator approval run a
  bounded canary covering bootstrap, first SSH connection, multi-node state reporting,
  cancellation, accounting and recovery with all counters returning to baseline.
- Writable-container host-key protection and `--bind :ro`/Dropbear runtime path were exercised
  only with fake Apptainer/shell helpers; a controlled deployment must verify the 0700/0600
  operator-only identity and that agent workloads cannot read or mutate it. Sites unable to
  guarantee protected storage/bind must disable fakeroot writable container provisioning;
  clean mode uses the immutable SIF identity.
- Module initialization is site-specific: a bare `module load` is rejected when `module` is
  not a shell function (the helpers fail closed); the shipped examples include a trusted
  initialization line (`source /etc/profile.d/modules.sh`) before `module load`, and
  operators must supply their site's equivalent in each trusted hook stage. The full login
  environment is not inherited as a workaround.
- Pending-trust first-pin enrollment for an already-submitted job uses the operator-only local
  `Gateway.adopt_pending_job_host_key(...)` API (admin/operator client, atomic one-time bind,
  config pin write, job-cache invalidation without `scancel`, stale/conflicting generation
  rejected); no agent HTTP/CLI route exposes it. Readiness exposes scheduler-running,
  endpoint-published and authenticated-ready phases separately.
- Residual TOCTOU: the helper verifies one unique binding row as close to `scancel` as Slurm
  permits, but Slurm has no atomic verify+scancel token; numeric IDs could be recycled between
  query and cancel. Review the site's cancellation/accounting behavior during canary.
- Build inputs are hashed in versioned manifest v2 with explicit `build-revision` for mutable
  tags; `source_identity_verified=false` for mutable OCI tags is intentional and does not claim
  content verification. `build-revision` is accepted in v2 TOML recipes/local environments by
  the cfg commit at this head.
- R3-W4B-DEF-1 (exposed at `a4c7c6d`, fixed at `5fbee40`): the gateway draft sanitizer
  accepts the full non-negative epoch range for `estimated_start`, so current-era parsed
  estimates are preserved; `test_remediation_12_test_only_estimate_gateway_propagation`
  passes at `5fbee40`. No remediation defects remain open; accepted non-blocking residuals
  are listed under "R3 re-review verdicts".
- Fixed port 31000 (`tests/test_tunnel.py`) requires serialized pytest runs. At validation
  time the container had an unrelated leftover stub process from an earlier W3A pytest temp
  dir (port 48293, not 31000); the fresh-clone full suite ran serialized with port 31000
  free. L3-R3 observed one load-sensitive timing flake in
  `tests/test_mux_helper.py::test_typed_timeout_and_response_oversize_fail_closed_isolated`
  (stub call log not yet written when the 0.2 s in-process timeout fired); targeted reruns
  passed 6/6 in isolation and 26/26 as a file, and the isolated serialized full-suite rerun
  at product-identical `a88a7a4` passed **2241/2241** in 608.66 s; remote `hal` passed
  **2241 passed, 9 warnings** in 365.93 s at `5fbee40`.

---

# R4 follow-up acceptance refresh (findings A1/A2/B/C/D/E; historical)

R4 closes the six follow-up findings from the PR #52 review: TEST_ONLY
`estimate_status` propagation (A1), non-JSON unavailable status/preview
rendering (A2), route-cluster adoption/dial/attach guards (B), squeue parser v3
with strict durable comment binding for inspection (C), deployed-manifest
capability and parser-version gates (D), and explicit module initialization in
examples and wizard snippets (E). R4 commits are `79ce767`, `04fa65c`,
`9744d9c`, `2000a72`, `2d06df8`, `a9ad617`, `9dfd54a`, `65a6b3b` (8 commits /
50 files on top of `f1f9099`; 66 commits / 125 files from base `038151e`). The
integrated R4 product/code head is
`65a6b3bb2792ab90cc5d54d6b8b327fdef24ffff`. At R4 close, this docs-only
matrix/CHANGELOG commit sat on top as branch history (67 commits / 125 files);
R5 follows in the next section, and PR #52 head carries the exact final SHA.
Historical R3 and phase evidence above is retained unchanged.

## R4 findings A1/A2/B/C/D/E mapping

| Finding | Fix summary | Evidence (selected) | Result |
|---|---|---|---|
| A1 TEST_ONLY estimate status | Closed `EstimateStatus` enum `parsed`/`absent`/`unparseable`/`unknown` on `SchedulerTestResult` with consistency validation (`parsed` requires a non-null 32-bit epoch; `absent`/`unparseable` require null); public draft/HTTP/MCP/CLI JSON and CLI test-only text expose `estimate_status`; legacy missing or malformed/unrecognized status normalizes to `unknown` (valid epoch preserved) and raw helper strings are never echoed. | `tests/test_slurm_draft.py::test_r3_fix2_estimated_start_epoch_bounds_and_warning_diagnostics`, `test_r3_fix2_scheduler_test_result_estimated_start_bound`, `test_r3_fix2_test_only_estimate_reaches_scheduler_test_result`; `tests/integration/test_r3_helper_gateway.py::test_r3_a1_test_only_estimate_status_gateway_http_cli`, `test_remediation_12_test_only_estimate_gateway_propagation`; `tests/test_slurm_cli.py::test_e02_cli_http_mcp_same_request_and_diagnostic_error`, `test_d04_configured_and_draft_tests_only_dedicated_route_no_job_manager`; `tests/test_mcp_server.py::test_job_test_tool_uses_dedicated_route_and_rejects_mixed_payload`; `tests/integration/test_draft_testonly_http.py::test_d02_reject_first_gpu_accept_second_roundtrip_digest_zero_submissions` | PASSED |
| A2 non-JSON status/preview unavailable | Non-JSON status renders `usage (<target>):` with `unavailable: true code=<sanitized code>` only when usage lines exist; non-JSON preview renders `quota_remaining: unavailable code=<code>; admission blocked (fail closed until state is reconciled)`; reason tokens sanitized; JSON schema unchanged. | `tests/test_control.py::test_control_preview_renders_fail_closed_quota_unavailable`; `tests/test_slurm_cli_v2.py::test_control_effective_rights_and_status_output_is_sanitized`; `tests/integration/test_r3_gateway_matrix.py::test_remediation_11_cli_mcp_preview_status_unavailable_admission_blocked`; `tests/integration/test_qe_lifecycle_quota.py::test_remediation_11_preview_status_unavailable_not_zero_usage_and_admission_blocked` | PASSED |
| B route-cluster adoption/dial/attach guards | Strict mismatch only when configured/non-None route `cluster_id` differs from non-None `record.cluster`; adoption rejects with `ManagedBindingError cluster_mismatch` and no config/pin/record writes; per-job dial and exec raise `JobNotReady(..., "cluster_mismatch")` (HTTP 409) and managed attach as well as legacy poll/reattach attach refuse without dial, forward, run, attach or transport; unset/None route cluster or None record cluster stays allowed; existing bound jobs block on route drift until matching context is restored; R5-A extends the same guard to non-canonical/v1 targets with no config/record mutation and restore recovery. | `tests/test_jobs_v2.py::test_remediation_07_identity_binding_digest_revision_and_one_time_flag`; `tests/integration/test_qe_deployment.py::test_remediation_pending_adoption_rejects_stale_record_cluster_without_writes`, `test_remediation_pending_adoption_matching_or_absent_record_cluster_succeeds`, `test_remediation_pending_adoption_route_cluster_stale_and_conflict_intact`, `test_remediation_route_cluster_drift_fails_closed_on_dial_and_attach`, `test_qe16_pending_trust_job_refused_then_operator_binds_once_direct_mux_restart`, `test_remediation_07_pending_pin_binding_exact_generation_stale_conflict_rejected`; `tests/integration/test_managed_lifecycle_cr2.py::test_r10_incomplete_binding_and_missing_settings_fail_closed`; `tests/test_gateway_multijob.py::test_r5a_v1_route_cluster_drift_fails_closed_on_dial_and_exec`; `tests/test_docs_contract.py::test_pending_trust_adoption_is_operator_api_only` | PASSED (R4; R5-A v1 non-canonical guard added) |
| C I03 durable comment binding / squeue parser v3 | Squeue parser v3 appends bounded `%k` comment and requires 12 fields (`parser_version=computemcp-slurm-ops-parser-v3`, `parser_versions.squeue=squeue-delimited-v3`); inspection jobs/diagnose always use the shared strict verifier with exact durable comment/token (no no-comment fallback), rejecting spoofed/recycled same-id rows; comments bounded to 256 characters, control characters and extra `|` rejected; tokens/comments redacted; old v2 helper output fails closed and requires bundle redeploy. | `tests/test_slurm_helper.py::test_r4_c_squeue_comment_schema_is_bounded_and_versioned`, `test_r4_c_inspect_jobs_and_diagnose_return_bounded_comment`, `test_inspect_jobs_scopes_to_own_user_and_fixed_argv`, `test_inspect_diagnose_requires_scheduler_id_and_uses_squeue_only`, `test_remediation_04_real_squeue_rows_pending_reason_multinode_ranges_running_completing_and_unrelated_arrays`; `tests/test_slurm_inspect.py::test_i03_jobs_and_diagnose_reject_recycled_id_without_comment`, `test_i03_accounting_recycled_ids_and_verified_bindings`, `test_i03_same_uid_jobs_and_private_rows_are_isolated`, `test_i03_diagnose_missing_estimate_unknown_reason_no_implying_action`; `tests/test_r3_inspect.py`; `tests/integration/test_inspection_http.py::test_i03_recycled_ids_same_uid_private_accounting_missing_estimate_unknown_reason_http`; `tests/integration/test_r3_helper_gateway.py::test_remediation_04_real_helper_rows_projection_arrays_and_managed_attach` | PASSED |
| D deployed-manifest capability/parser gates | Deployed bundle manifest read bounded over the route before mux starts with a fixed remote `head -c 262145 -- <quoted path>` read (one byte past the 256 KiB helper response bound; R5-B), cached per connection and compared to the shipped parser contract; missing, non-zero, empty or oversized manifests fail closed with injection-safe quoting and unchanged manifest validation; per-operation gates require `available` and explicit `True` for `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2` and `environment_support`; `parser_version`/`parser_versions` must match and response `parser_version` is enforced for inspection, TEST_ONLY and managed OBSERVE; `--capabilities` is an operator diagnostic; old pre-manifest deploy dirs fail closed `unsupported_capability` when auto-deploy=false; legacy frozen v1 settings without `COMPUTEMCP_BUILD_*` bypass the build gate for v1 reattach. | `tests/test_r4d_capability_gates.py` (11 tests: `test_old_deployed_manifest_missing_or_false_capability_rejected[...]`, `test_deployed_manifest_remote_read_bounds_oversized_payload`, `test_deployed_manifest_remote_read_and_valid_new_helper_accepted`, `test_old_deployed_manifest_blocks_new_build_and_test_only[...]`, `test_deployed_manifest_parser_version_mismatch_fails_closed`, `test_old_deployed_manifest_blocks_stdout_stderr_gate[...]`, `test_deployed_manifest_parser_versions_mismatch_fails_closed`, `test_test_only_result_parser_version_mismatch_is_unsupported`); `tests/test_slurm_inspect.py::test_r4d_inspection_requires_capability_and_parser_version` | PASSED (R4; R5-B bounded read added) |
| E module init and matrix counts | `config.example.toml`, `examples/slurm-gpu-apptainer.toml`, setup wizard snippets and prompt use explicit `source /etc/profile.d/modules.sh` before `module load apptainer`; guards fail closed when `module` is undefined; matrix head/count references aligned and stale bare module-load wording removed; no `COMPUTEMCP_MODULE_INIT` config exists. | `tests/test_setup.py::test_wizard_module_init_example_is_explicit_and_generated_config_loads`, `test_c02_wizard_policy_snippets_use_documented_schema_and_comments_only`, `test_c02_wizard_commented_policy_snippet_uncomments_as_valid_config`; `tests/test_docs_contract.py` (19 passed) | PASSED |

## R4 validation and evidence

| Check | Evidence | Result |
|---|---|---|
| Independent review | R4 findings A1/A2/B/C/D/E | **APPROVE**, high confidence; all six findings PASS; no blocker/high/medium findings; non-blocking deployed-manifest trust-boundary note |
| Focused integration | R4 integration focused selection at `65a6b3bb2792ab90cc5d54d6b8b327fdef24ffff` | **842 passed, 0 failed** (`artifacts/r4/r4-int.txt`) |
| Worker focused tests | `artifacts/r4/r4-a.txt`, `r4-b.txt`, `r4-c.txt`, `r4-d.txt`, `r4-e.txt`, `r4-docs1.txt` | PASS: A 128 focused tests; B 12 targeted plus 1 docs-contract; C 25 focused tests; D 14 focused batches (577 invocations, including 10 new capability-gate tests); E 93 setup/docs tests; docs-contract 19 passed |
| Clean seeded local full suite | serialized `env -u PYTHONPATH python -m pytest -q -rs` in seeded `venv-r4-l3a` at `65a6b3b` | **2263 passed, 0 failed, 9 warnings** in 748.00 s (`artifacts/r4/l3/full-suite-rerun.log`). First run with inherited `PYTHONPATH` failed only the T04 wheel-install harness test (`egg-info` shadowing, not product; 1 failed, 2262 passed, 9 warnings in 855.34 s); isolated T04 rerun with `env -u PYTHONPATH` passed in 41.58 s (`artifacts/r4/l3/t04-isolated.log`) |
| Remote `hal` full suite | clean seeded `hal` run at `65a6b3b` | **2263 passed, 9 warnings** in 370.76 s (`artifacts/r4/l3/hal-pytest.log`) |
| T04 wheel and clean install | `python -m pip wheel --no-deps . -w dist`; fresh seeded `venv-r4-l3b` install | wheel `computemcp_gateway-0.2.0-py3-none-any.whl` 646064 bytes, sha256 `8faa38e7415c5f79791f22f633d1dd3e672a1b074807547868d9af0888066718`; `pip check` clean; five console scripts `--help` exit 0; installed manifest parser v3 / `squeue-delimited-v3` and `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`, `environment_support` capabilities; **14 unique packaging tests passed** |
| Docs and examples | `tests/test_docs_contract.py`; real-loader example check | **19 passed**; **2/2 primary examples loaded** (`config.example.toml`, `examples/config-v2.example.toml`); 3 standalone fragments fail with expected missing clients by design |
| Diff-checks, attribution, worktree | `git diff --check 038151e..65a6b3b`; `git diff --check f1f9099..65a6b3b`; attribution scan; `git status --porcelain` | both diff-checks clean; **66/66** commits in `038151e..65a6b3b` carry author/committer `René Widera <r.widera@hzdr.de>` and exactly one last-line `Co-authored-by: psychocoderHPC-bot <330351933+psychocoderHPC-bot@users.noreply.github.com>` trailer; worktree clean; this docs-only commit is the 67th |

## R4 residuals and limitations

- Inherent Slurm verify-to-`scancel` TOCTOU remains: the helper verifies one
  unique binding row as close to cancel as Slurm permits; numeric IDs can be
  recycled between query and cancel because Slurm has no atomic
  verify-and-cancel token. Documented in `docs/slurm-managed-queues.md`; the
  site canary must review cancellation and accounting.
- Multi-node admission reserves and charges N nodes while the container and
  relay launch on the first allocated node only; disclosed in CLI/MCP
  `multi_node_scope` wording and docs. Per-node container steps and system MPI
  remain deferred.
- Deployed-manifest trust boundary: the gateway reads and validates the
  deployed `bundle-manifest.json` over the route connection before mux starts
  and trusts its capability/parser claims for operator-controlled deploy
  paths; it does not introspect helper code or query helper `--capabilities`
  at runtime (that flag is an operator diagnostic). A mismatched
  manifest/helper pair that lies about capabilities is caught only when the
  helper rejects request fields at dispatch. Old pre-manifest deploy
  directories fail closed with `unsupported_capability` when auto-deploy is
  off.
- Route-cluster drift intentionally blocks existing bound jobs on dial and
  attach (HTTP 409 `job ... is not ready (state cluster_mismatch)`; managed
  attach refused without transport) until the operator restores matching route
  cluster/record context; there is no silent rebind. Route cluster unset/None
  or record cluster None remains allowed. Adoption rejects a mismatch with
  `ManagedBindingError cluster_mismatch` and no config/pin/record writes.
- Pre-existing LOW `recipe_build_revision_for` fallback swallow remains
  recorded; canonical environments delegate to the shared builder and the
  fallback emits the same v2 payload.
- Serialized pytest requirement: `tests/test_tunnel.py` binds fixed port
  31000; never run concurrent pytest or with an occupied port 31000. The
  pre-existing intermittent unchanged route test
  `tests/test_route_integration.py::test_dial_started_during_refresh_teardown_does_not_use_old_forward`
  passed in the final R4 full runs; re-run it in isolation if it recurs.
- I03 durable comment-binding residual: **removed** in R4-C. Inspection
  jobs/diagnose require the exact durable `%k` comment/token through the shared
  strict verifier with no no-comment fallback; old v2 helper output fails
  closed and requires a bundle redeploy before enabling R4 inspection paths.
- Site canaries remain operator checks: real Slurm `%k` comment output and
  12-field `|`-delimited site wrappers, deployed manifest reads over real
  routes, route cluster identifiers, real Apptainer/SSH/module initialization
  and protected host identity. R4 tests use fakes, loopback/in-process
  transports and the real bundled helper with fake tools only. No live
  cluster, credentials or production deployment were contacted.

---

# R5 follow-up acceptance refresh (findings R5-A/R5-B)

R5 closes the two follow-up findings from the PR #52 review:
non-canonical/v1 route-cluster drift at dial/exec and legacy attach refusal
(R5-A, Medium), and bounded deployed-manifest remote read before buffering
(R5-B, Low). R5 code commits are `985efb4` (R5-A) and `f8447ff` (R5-B), 2
commits / 5 files on top of R4 docs commit `c2b2063`; at code head `f8447ff`
the branch has 69 commits / 125 files from base `038151e` (shortstat 125 files,
`+143138/-1406`). The integrated R5 product/code head is
`f8447ff201ccb7069bf443e096185b45d622b692`. This docs-only documentation
commit sits on top as final branch history (70 commits / 125 files; R5 adds 3
commits / 10 files since `c2b2063`, 5 code/test files plus 5 documentation
files); PR #52 head carries the exact final SHA.
Prior R4 evidence at `65a6b3b` is historical; the R5 numbers below supersede it
for current validation statements.

## R5 findings R5-A/R5-B mapping

| Finding | Fix summary | Evidence (selected) | Result |
|---|---|---|---|
| R5-A non-canonical/v1 route-cluster dial/exec guard | `_job_dial_target` checks `_route_cluster_mismatch(record, base)` before the non-canonical/v1 early return; `_job_connection` and `_job_connection_provider` always resolve via `_job_dial_target`; `_reattach_ready_jobs` and `_poll_one_locked` legacy attach also refuse on drift. All recorded jobs fail closed with `JobNotReady(cluster_mismatch)` / HTTP 409 with no dial, forward, run or attach and no config/record mutation; restoring the matching cluster recovers. Semantics unchanged: reject only configured/non-None route cluster versus non-None differing `record.cluster`; `None`/unset stays allowed. | `tests/test_gateway_multijob.py::test_r5a_v1_route_cluster_drift_fails_closed_on_dial_and_exec`; focused combined selection **162 passed** at `f8447ff` (`artifacts/r5/r5-a.txt`, `artifacts/r5/r5-int.txt`) | PASSED |
| R5-B bounded deployed-manifest remote read | Deployed-manifest read uses a fixed bounded remote `head -c 262145 -- <shlex.quote(path)>` command before buffering (`_DEPLOYED_MANIFEST_READ_BYTES = MAX_HELPER_RESPONSE_BYTES + 1`); absolute-path/no-NUL/newline checks, non-zero/empty/oversized fail closed, manifest validation unchanged; injection-safe quoting. | `tests/test_r4d_capability_gates.py` now **11 tests** including `test_deployed_manifest_remote_read_bounds_oversized_payload` (route fakes updated in `tests/test_gateway_job_wiring.py`); focused R5-B tests **55 passed** (`artifacts/r5/r5-b.txt`) | PASSED |

## R5 validation and evidence

| Check | Evidence | Result |
|---|---|---|
| Independent review | R5 findings R5-A (Medium), R5-B (Low) | **APPROVE** |
| Worker focused tests | `artifacts/r5/r5-a.txt`, `r5-b.txt`, `r5-int.txt`, `r5-int-tests.log`, `r5-l3-summary.txt` | R5-A combined **162 passed** at `f8447ff`; R5-B focused **55 passed**; capability-gate tests **11** |
| Clean seeded local full suite | isolated serialized `env -u PYTHONPATH` full suite at `f8447ff` | **2265 passed, 0 failed, 9 warnings** in 661.99 s (no reruns) |
| Remote `hal` full suite | clean seeded `hal` run at `f8447ff` | **2265 passed, 9 warnings** in 369.82 s |
| T04 wheel and clean install | `python -m pip wheel --no-deps . -w dist`; fresh clean venv install | wheel `computemcp_gateway-0.2.0-py3-none-any.whl` **646262 bytes**, sha256 `80bae5e047fa86b8dd848b17c66cd2f012f0f132546541ffdd8368d81789f113`; clean venv install, five console scripts `--help` OK; installed manifest parser v3 / `squeue-delimited-v3` and `managed_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`, `environment_support` all true; **13 packaging tests passed** |
| Docs and examples | `tests/test_docs_contract.py`; real-loader example check | **19 passed**; **2/5 examples loaded** (both primary examples load; 3 standalone fragments fail with expected missing-clients ConfigError) |
| Diff-checks, attribution, worktree | `git diff --check 038151e..HEAD`; `git diff --check c2b2063..HEAD`; attribution scan; `git status --porcelain`; secret/debris scan | both diff-checks clean; **69/69** commits in `038151e..f8447ff` carry author/committer `René Widera <r.widera@hzdr.de>` and exactly one last-line `Co-authored-by: psychocoderHPC-bot <330351933+psychocoderHPC-bot@users.noreply.github.com>` trailer (this docs-only commit makes **70/70**); worktree clean; scan clean |

## R5 residuals and limitations

- Remote `head -c`/`--` support is assumed on route login nodes (GNU or
  busybox expected); `resolve_remote_dir` `printf HOME` remains uncapped as a
  minor residual and is not a file read. Deployed-manifest trust boundary and
  route-cluster drift blocking remain as documented in the R4 residuals, with
  no silent rebind and no runtime `--capabilities` probing.
- No live Slurm, SSH login, site accounting, credentials, GPU or Apptainer
  runtime was used; R5 tests use fakes, stubs and the bundled helper with fake
  tools only. Site canaries and live cluster checks remain operator steps.
