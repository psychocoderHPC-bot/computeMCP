# Typing and boundary validation

computeMCP uses Pydantic v2 models at external boundaries and static typing
contracts for backend capabilities. Pyright is staged: the boundary schema,
adapter and contract scope is checked in `strict` mode, while existing runtime
modules remain outside the strict scope until migrated. The repository is not
fully strict. The per-boundary inventory is in
[docs/boundary-inventory.md](boundary-inventory.md).

## Boundary models

Place request, response, record and settings models under
`src/compute_mcp/schemas/`:

- `base.py`: shared base models and error mapping. `ClosedRequest`
  (`extra="forbid"`, `strict=True`, `validate_default=True`, `frozen=True`),
  `ParsedTextRequest` (`extra="forbid"`, `strict=False`,
  `validate_default=True`, `frozen=True`), `ForwardResponse` (`extra="ignore"`,
  `validate_default=True`, `frozen=True`), `BoundaryError(boundary, issues)`,
  `FieldIssue(loc, type, msg)`, `field_issues`, `to_issue`, `parse_closed` and
  `parse_text`, with `MAX_ISSUES = 50`.
- `mcp.py`: one closed request model per public MCP tool (42
  `<ToolCamel>Request` models from `TargetsRequest` through
  `FileChmodRequest`). `TargetsRequest.detail` is a `minimal`/`full` literal
  defaulting to `full`. `JobArtifactsRequest` and
  `JobArtifactDownloadRequest` validate recorded mount selectors, relative
  POSIX paths and canonical artifact cursors; `JobLogsRequest` adds optional
  raw-byte paging `offset`/`limit` with `limit` requiring `offset`. Discriminated unions cover `job_start` and `job_preview`
  (private versus shared), `slurm` (six inspection operations) and `job_test`
  (draft versus queue selectors). Helper models are `Workspace`,
  `PreservedOverrides`, `DraftOverrides`, `TestOverrides`,
  `AssociationSelector` and `PreviousDraftRef`.
- `gateway.py`: gateway HTTP body models. Closed models cover wired routes
  (`GatewaySlurmRequest`, `DraftRevokeRequest`, `DraftConfirmRequest`,
  `JobDiagnoseRequest`, `JobReleaseRequest`, `ClientRevokeRequest`);
  `_LegacyRequest` models preserve ignored unknown keys and historical coercions
  for `ExecRequest`, session models and file models. Models exist for routes not wired yet
  (`ConnectRequest`, `TargetOpenRequest`, `RefreshRequest`,
  `TargetSharedRequest`, `TargetSbatchRequest`, `PreviewRequest`,
  `StopRequest`, `DraftCreateRequest`, `SbatchTestRequest`,
  `JobCancelRequest`, `JobDetachRequest`, `ReloadRequest`,
  `EnrollCreateRequest`, `EnrollApproveRequest`, `EnrollDenyRequest`) plus
  `ManagedOverrides`, `ManagedParameters` and `WorkspaceMount`. `TargetsListQuery`
  validates the `GET /v1/targets` query `detail` literal (`minimal`/`full`,
  default `full`).
- `settings.py`: pure text parsers for environment variables and CLI option
  text: `GatewaySettings`, `McpServerSettings`, `ConfigPaths`,
  `ContainerUserSettings`, `ControlSettings`, `HandshakeSettings`,
  `SlurmCliSettings`, `SetupSettings`; parsers `parse_gateway_settings`,
  `parse_mcp_server_settings`, `parse_config_paths`,
  `parse_container_user_settings`, `parse_control_settings`,
  `parse_handshake_settings`, `parse_slurm_cli_settings`,
  `parse_setup_settings`; and `parse_text_bool`. The TOML loader in
  `config.py` (`load_config`, `_parse_config_v2`) stays the authoritative file
  configuration parser and is not migrated.
- `records.py`: persisted job record and sidecar models:
  `JobRecordV3`, `JobRecordV4`, `JobRecordV5` and `JobRecordModel`,
  `ResourcePayload`, `load_record_model`, `load_envelope`,
  `dump_record_model`, and sidecar models `SubmissionSidecar`,
  `SchedulerSidecar`, `ReadySidecar`, `RelaySidecar`, `TerminalSidecar` with
  `load_submission_model`, `load_scheduler_model`, `load_ready_model`,
  `load_relay_model` and `load_terminal_model`.
- `responses.py`: forward-compatible receiving models for gateway envelopes and
  views: `GatewaySuccessEnvelope`, `GatewayErrorEnvelope`,
  `GatewayNestedErrorEnvelope`, `GATEWAY_ERROR_CODES`, `is_known_error_code`,
  `parse_response`, `parse_success_envelope`, `parse_gateway_error_envelope`;
  `TargetItem`/`TargetListResponse` for full target rows and
  `TargetMinimalItem`/`TargetMinimalListResponse` for `detail=minimal` rows;
  `JobView`/`JobListItem`/`JobListResponse`
  with `JobReadinessView`, `JobResourcesView`, `JobWorkspaceView`; session
  views `SessionView`/`SessionReadView` with optional cleaned `text`; Slurm
  inspection rows (`SinfoPartitionRow`, `SinfoNodeShapeRow`, `GpuEntry`,
  `SqueueJobRow`, `SacctJobRow`, `SacctmgrAssociationRow`, `SlurmDiagnoseRow`,
  `SlurmInspectPage`); and file views `FileStatEntry`, `FileListEntry`,
  `FileListResponse`.

Model rules:

- Use strict, closed models for structured JSON/HTTP input
  (`ClosedRequest`): reject unknown keys and coercions such as strings for
  integers or booleans. Use alias-aware base classes when wire keys are
  hyphenated (`gpus-per-node`, `use-site-account`). Closed request models with
  aliased wire keys set `validate_by_alias=True` and `validate_by_name=False`,
  so underscore Python field names are rejected at external boundaries and only
  published wire names validate.
- `_merge_union_schema` in `schemas/mcp.py` publishes one flattened object
  schema per union with the common required set, so the schema is intentionally
  permissive about variant-specific combinations (for example
  `operation="partitions"` with `job_id`); runtime validation rejects those.
- For `job_start`, `job_preview`, `slurm`, `target_draft` and `job_test`, the
  MCP handlers build gateway payloads from validated model fields (nested models
  via `model_dump(exclude_unset=True, by_alias=True)`), so the model is the
  source of truth. The builder functions keep their own validation because the
  CLI shim (`slurm_cli.py`) and `control.py` call them directly, and those
  checks receive identical model-validated values.
- Choose the base deliberately:
  - `ClosedRequest`: structured input (MCP tool arguments, closed gateway JSON
    bodies) that must reject unknown fields and strict type mismatches.
  - `ParsedTextRequest`: text input (CLI arguments and environment variables)
    parsed explicitly by `parse_*` functions before canonical constraints are
    applied. Do not rely on implicit Pydantic coercion for CLI or env values;
    keep errors mapped to dotted `loc` values naming the source variable or
    option.
  - `ForwardResponse`: the documented forward-compatible base pattern
    (`extra="ignore"`, frozen, defaults validated) used by persisted records
    and sidecars; `schemas/responses.py` models derive from their own local
    `_ResponseModel` base with the same policy, not from `ForwardResponse`.
  - `_LegacyRequest`: only where an existing handler deliberately ignores
    unknown top-level keys; keep its documented coercions (for example exec
    timeout null/empty/number and env string coercion, session read wait
    null/empty/int, file chmod opaque mode passed to `files.parse_mode`).
- Keep validators pure: no filesystem, network, environment read or credential
  access. Remote paths, hosts, ids and scheduler resource strings remain opaque
  data. Identifiers, collections and lengths are bounded only where the
  boundary contract requires it.
- For persisted records, preserve historical coercions and default filling
  (`JobRecord.from_dict`) and reject unsupported schema versions explicitly.
  Sidecars validate only that the top-level payload is a JSON object.

computeMCP declares `pydantic>=2.12,<3` as a direct runtime dependency.
`mcp>=2,<3` already requires `pydantic>=2.12` on supported Pythons, so the
direct dependency adds no new resolution step for deployments that already
install `mcp`. Pyright is available only through the `typecheck` optional
dependency group (`pyright==1.1.414`) and is never a runtime dependency.

## Backend contracts

Add or extend backend capability contracts in
`src/compute_mcp/contracts.py` as `typing.Protocol` and `TypedDict` types:

- `SchedulerContract` with optional `TokenLookupScheduler` and
  `RecordIdentityScheduler` capabilities, plus `SchedulerObservationData`.
- `JobTransport` and `TransportCapabilityFlags` for direct helper, injected
  session and mux transports; capability differences are data flags, not
  different method sets. `MuxTransportContract` is separate so non-mux
  transports are not forced to expose mux negotiation.
- `RemoteExecutor` for the narrow SSH command, PTY and SFTP surface, and
  `SshAliasConfig` for resolver keys.
- `ContainerRuntimeCapabilities` and `container_runtime_capabilities` for
  static differences of Apptainer, Docker and Podman.

The boundary and contracts modules define no NewTypes; `slurm_policy.PolicyRevision`
is an existing identifier NewType that stays.

Prefer static protocol conformance over runtime `isinstance` checks. Prove a
backend by assigning a concrete implementation to its Protocol type in
`tests/test_contracts.py` (`_assert_gateway_scheduler`,
`_assert_gateway_token_lookup`, `_assert_gateway_record_identity`,
`_assert_slurm_ops_transport`, `_assert_mux_multiplexer`,
`_assert_ssh_backend`). The Protocols are marked `runtime_checkable` for cheap
smoke checks, but `isinstance` cannot verify signatures, async-ness or return
types and is not the conformance proof. A changed backend must still satisfy
its Protocol and pass Pyright.

## Validation errors and redaction

Map validation failures to `BoundaryError`/`FieldIssue` records with dotted
field paths. Format Pydantic errors with
`errors(include_input=False, include_url=False, include_context=False)`; keep
at most `MAX_ISSUES` (50) issues, cap `loc` at `MAX_LOC_LENGTH` (200) and `msg`
at `MAX_MSG_LENGTH` (500) characters, and replace Pydantic's discriminated-union
tag error message with the static text `Input is not one of the allowed
variants`. `to_issue` also redacts a message that embeds the submitted value or
its `repr`. Project validators raise static messages and never interpolate
submitted values, credentials, tokens or secrets in error messages, logs or
audit payloads.

MCP tools map `BoundaryError` in `mcp_server._boundary_tool_error` to
`GatewayToolError("invalid_request", ...)` with field location and message
only, a 500-character cap and no submitted values; validation runs at the
handler top before any gateway call. Gateway routes map `BoundaryError` in
`validation.parse_gateway_request` and `boundary_to_policy_error` to the
existing flat `{"code": "invalid_request", "message": ...}` envelope with HTTP
400 and middleware `correlation_id`; `boundary_error_message` includes at most
8 field issues, caps each rendered part at 256 characters and the complete
gateway error message at 1000 characters, and never echoes input.
Authentication still runs first.

## Pyright scope and local checks

`pyrightconfig.json` is the single authoritative configuration. It uses
`pythonVersion` 3.11, `pythonPlatform` Linux, `typeCheckingMode` `strict`, and
includes only the migrated strict boundary scope:

- `src/compute_mcp/schemas`
- `src/compute_mcp/contracts.py`
- `src/compute_mcp/validation.py`
- `src/compute_mcp/data_paths.py`
- `tests/test_schemas_mcp.py`
- `tests/test_schemas_records.py`
- `tests/test_schemas_gateway.py`
- `tests/test_schemas_settings.py`
- `tests/test_validation_boundaries.py`
- `tests/test_contracts.py`
- `tests/test_mcp_boundary.py`

Keep only paths that exist in the include list at each commit. Pyright 1.1.414
reports 0 errors and 0 warnings over this 18-file strict scope (the 8-file
schemas package including `__init__.py`, `contracts.py`, `validation.py`,
`data_paths.py` and seven boundary test modules), verified in the local venv
and on the compute targets `hal` and `rosi` (fresh archive, Python 3.12.3 venv,
`pip install -e ".[test,typecheck]"`). `data_paths.py` is a pure validation
module; its runtime type and shape checks remain explicit and strict checking
passes without adding suppressions or casts.
Pyright resolves installed packages from the active Python environment, so run
it inside the venv (`python -m pyright` after activating the venv); on `hal`
it additionally worked with `--pythonpath <venv>/bin/python`.

The strict scope has exactly two test-only suppressions:
`tests/test_validation_boundaries.py:30` imports the legacy untyped
`compute_mcp.config.parse_config` with `# pyright: ignore[reportUnknownVariableType]`,
and `tests/test_contracts.py:28` imports the private `_GatewayScheduler` adapter
with `# pyright: ignore[reportPrivateUsage]` for the static conformance proof.
Each suppresses one diagnostic at a legacy or private seam the strict tests
must cross. Beyond those two test-only ignores, the strict scope has no
suppression comments, no `model_construct` and no bare `Any`. The non-strict
`tests/test_data_paths.py` keeps four `# type: ignore[arg-type]` comments on
intentional invalid-type runtime calls; they sit outside the strict include.
Three narrowing
casts (`cast(Mapping[object, object], value)` at `schemas/gateway.py:162`,
`schemas/records.py:168` and `schemas/responses.py:51`) each follow an
`isinstance(..., Mapping)` check and do not bypass validation.

The measured baseline at the base commit in `basic` mode over `src`, `scripts`,
`tests` and `tests_live` was 173 files and 3241 errors (`reportArgumentType`
1822, `reportOptionalMemberAccess` 677, `reportAttributeAccessIssue` 341,
`reportOptionalSubscript` 108, `reportIndexIssue` 92), with 123 files carrying
diagnostics. Top files by error count: `tests/test_setup.py` 440,
`src/compute_mcp/bundle.py` 202, `tests/test_jobs_recovery.py` 184,
`tests/test_config_v2.py` 141, `src/compute_mcp/slurm_policy.py` 127,
`tests/test_ssh_backend.py` 106, `tests/test_config.py` 100,
`tests/test_slurm_policy_v2.py` 95, `tests/test_jobs_v2.py` 84,
`tests/test_gateway_reconciliation.py` 80, `tests/test_jobs_hardening.py` 80
and `tests/test_tunnel.py` 76. These paths remain outside the strict scope with
that recorded reason:

- `src/compute_mcp/` legacy runtime modules: `__init__.py`, `allocation.py`,
  `auth.py`, `bundle.py`, `config.py`, `control.py`, `enrollment.py`,
  `factor.py`, `files.py`, `gateway.py`, `handshake.py`, `jobs.py`,
  `mcp_server.py`, `mux.py`, `presets.py`, `sessions.py`, `setup.py`,
  `slurm_cli.py`, `slurm_draft.py`, `slurm_inspect.py`, `slurm_policy.py`,
  `ssh_auth.py`, `ssh_backend.py`, `tar_stream.py`, `tunnel.py`.
- `src/compute_mcp/bundles/` helper Python modules: `__init__.py`,
  `computemcp-slurm/computemcp-mux.py`,
  `computemcp-slurm/computemcp-relay.py` and
  `computemcp-slurm/computemcp-slurm-ops.py`.
- `scripts/`: `bench_mux.py` and `ci/live_stack/` Python helpers
  (`prebuild_runtime.py`, `redact_tokens.py`, `render_config.py`).
- `tests/`: all existing tests, fakes, integration and end-to-end modules
  except the strict boundary tests listed above.
- `tests_live/`: `conftest.py`, `live_helpers.py`, `test_mcp_surface.py` and
  `test_workflows.py`.

Install the development extras and run the checks from the repository root:

```bash
pip install -e ".[test,typecheck]"
python -m pyright
python -m pytest -q tests/test_schemas_mcp.py tests/test_schemas_records.py tests/test_schemas_gateway.py tests/test_schemas_settings.py tests/test_validation_boundaries.py tests/test_mcp_boundary.py tests/test_contracts.py
```

Add the existing `tests/test_mcp_server.py` and gateway/auth/control/
sessions/files suites when validating runtime wiring. CI runs a `typecheck`
job (Python 3.12, `python -m pyright`) and a `boundary-tests` job (Python 3.11,
3.12 and 3.14) that runs the seven boundary test modules.

## Compatibility and remaining migration work

Adding validation must not change end-user workflows. Preserved behavior is
recorded per boundary in the inventory:

- MCP tool requests preserve omission versus explicit null where contracts
  distinguish them, preserve override values for lock-aware gateway checks, and
  validate raw arguments once at the handler top. The MCP SDK still performs
  its per-parameter lax argument pass first; the closed model is authoritative
  and the wire schema is generated from it.
- Closed gateway routes (`/v1/targets/{target}/slurm`, draft revoke and
  confirm, job diagnose and release) already rejected unknown keys in the base
  commit with 400 `invalid_request` (`request has unknown fields`). The models
  keep that behavior and status; the one observable difference for invalid
  requests is that the `message` text now names the offending field paths,
  while accepted payloads are unchanged. Exec, session and file models are
  `_LegacyRequest` and keep ignoring unknown top-level keys and their historical
  coercions.
- Preserved behavior: MCP `exec` timeout accepts any finite number including 0
  and negative values; `chmod` mode is a plain string validated by
  `files.parse_mode` at the gateway (existing 502 mapping); target names use the
  original `TARGET_NAME_RE` grammar (leading alphanumeric, 1-64 chars).
- Preserved gateway ordering: `h_exec` and `h_session_create` validate selector
  fields against the base rules first, then authorize target/alias/job (403/404
  answers win), then validate the full request model, then open a connection or
  create the session. Session write/read/resize and file routes validate their
  body fields before session/job authorization because the base commit did the
  same. `h_release_job` initializes the job store and authorizes the record
  before body parsing, while `h_diagnose` parses the body before
  `_authorized_job`; both orders keep foreign and unknown job ids identical
  (hidden 404).
- Exec and session creation validate the full body before any SSH connection or
  PTY side effect is opened. All 20 verbatim documented MCP payloads in
  `tests/test_schemas_mcp.py` and the gateway fixtures in
  `tests/test_schemas_gateway.py`, `tests/test_validation_boundaries.py`,
  `tests/test_schemas_records.py` and `tests/test_mcp_boundary.py` were verified
  unchanged.

Boundary schemas are introduced alongside existing call sites. Until legacy
modules migrate, adapters and
[docs/boundary-inventory.md](boundary-inventory.md) record which interfaces are
validated and which still use existing hand-written checks. When a legacy
helper is replaced by a schema model, keep the public wire, CLI and HTTP
contract stable and update the adapter, boundary tests and inventory together.
Open items are tracked in
[Remaining work](boundary-inventory.md#remaining-work): unwired gateway routes,
the TOML configuration loader, the MCP SDK double pass, the legacy strict-typing
gap, untyped bundle Python, missing runtime protocol membership checks and
runtime wiring of the record, response and settings models. Grow the Pyright
strict scope file by file as modules are migrated; do not add legacy paths to
`include` without fixing their reported errors or recording a scoped baseline.
