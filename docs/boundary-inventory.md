# Boundary inventory

This inventory records where input enters computeMCP, what validates it today,
which model or parser owns the contract, and what remains outside the typed
boundary. Handler and parser anchors refer to the current checkout and should
be rechecked when files move.

## MCP tool calls

The MCP SDK (`mcp` 2.4.0) still builds a per-parameter argument model from the
Python tool signature (lax scalar parsing, unknown per-parameter keys ignored)
before the tool function runs. The authoritative closed and strict validation
is the handler-side `_parse_tool_request` call once at the top of each tool
handler before any gateway request or local side effect. `_install_presence_tracking`
(`src/compute_mcp/mcp_server.py:741`) keeps the raw argument mapping and the
caller's supplied-key set so explicit JSON null stays distinguishable from an
omitted field. `_install_request_schemas` (`:798`) and `_close_tool_schemas`
(`:809`) publish each model's JSON schema as the tool wire schema with
`additionalProperties: false`. The double pass is a known cost and is listed
under [Remaining work](#remaining-work).

All MCP rows use `ClosedRequest` semantics: unknown keys rejected, strict
scalar types, defaults validated, frozen models, and pure validators with no
filesystem, network, environment or credential access. Closed request models
with aliased wire keys set `validate_by_alias=True` and `validate_by_name=False`
in `schemas/mcp.py` and `schemas/gateway.py`, so underscore Python field names
are rejected at external boundaries and only published wire names validate.
`_merge_union_schema` in `schemas/mcp.py` publishes one flattened object schema
per union with the common required set, so the schema is intentionally
permissive about variant-specific combinations (for example
`operation="partitions"` with `job_id`); runtime validation rejects those.
For `job_start`, `job_preview`, `slurm`, `target_draft` and `job_test`, the
handlers build gateway payloads from validated model fields (nested models via
`model_dump(exclude_unset=True, by_alias=True)`), so the model is the source of
truth. The builder functions keep their own validation because the CLI shim
(`slurm_cli.py`) and `control.py` call them directly, and those checks now
receive identical model-validated values. Shared job preview forwards an
explicit `clean_home: null` to the gateway exactly as the base did
(`tests/test_mcp_server.py` pins it), while `job_start` strips it as before; no
payload change.

Common tests are
`tests/test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload`,
`test_round_trip_and_closed_unknown_field_rejection`,
`test_wire_field_names_and_closed_json_schemas`,
`test_aliased_mcp_models_reject_python_field_names_on_the_wire`,
`test_aliased_mcp_model_schemas_publish_only_wire_names`,
`test_error_mapping_dotted_locs_type_codes_and_secret_redaction`,
`test_field_issues_cap_long_locations_and_messages`,
`test_validation_performs_no_filesystem_or_network_io`, and
`tests/test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`,
`test_closed_schemas_match_pre_change_required_optional_sets`,
`test_boundary_validated_once_per_request`,
`test_builders_receive_model_validated_values`,
`test_boundary_error_does_not_echo_secret_input`.

| Entry point | Input source | Current validation | Chosen model / parser | Internal typed representation | Compatibility considerations | Tests |
| --- | --- | --- | --- | --- | --- | --- |
| `computeMCP_targets` (`src/compute_mcp/mcp_server.py`) | MCP tool arguments (optional `detail`) | `_parse_tool_request` before `GET /v1/targets` | `schemas.mcp.TargetsRequest` | `detail`: literal `minimal`/`full`, default `full`; default/full forwards no query, `minimal` forwards `detail=minimal` | Unknown keys and invalid `detail` literals rejected; full/default wire payload stays byte-compatible and sends `params=None`; closed schema publishes `detail` enum/default with `additionalProperties: false` | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`, `test_closed_schemas_match_pre_change_required_optional_sets`, `test_targets_detail_minimal_forwards_query`, `test_boundary_validated_once_per_request`; `test_schemas_mcp.py::test_targets_request_detail_selector`, `test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_status` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `GET /v1/targets/{target}` | `schemas.mcp.StatusRequest` | `target: str` validated as target or granted alias | Target grammar enforced; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`, `test_invalid_requests_return_error_payload_without_gateway_calls`; `test_schemas_mcp.py::test_invalid_enum_literals_and_identifiers` |
| `computeMCP_exec` (`mcp_server.py`) | MCP arguments | `_parse_tool_request`; payload omits unset fields | `schemas.mcp.ExecRequest` | `target`, `command`, optional `cwd`, finite `timeout`, `env`, `stdin`, `job_id`; HTTP timeout adds 30 s padding for every explicit timeout | `FiniteTimeout` accepts any finite JSON number as seconds; 0 and negative values accepted as before (gateway decides); bool, numeric strings, NaN and infinity rejected; path strings opaque; omitted `timeout` stays omitted; `POST /v1/exec` still uses direct `client.request`, so gateway errors including timeout HTTP 502 propagate unchanged as opaque MCP tool failures rather than structured MCP errors | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_bool_and_numeric_string_never_satisfy_json_numeric_fields`, `test_resource_ranges_and_finite_timeouts`; `test_mcp_server.py::test_exec_omitted_timeout_leaves_bound_to_gateway`, `test_exec_non_positive_timeout_forwarded_and_client_deadline_computed`, `test_exec_timeout_error_propagates_as_unstructured_tool_failure`; `test_gateway.py::test_exec_explicit_timeout_reaches_backend`, `test_exec_timeout_returns_502_without_partial_output`, `test_mcp_exec_boundary_explicit_small_timeout_success`, `test_mcp_exec_boundary_timeout_fails_without_result_fields`; `test_ssh_backend.py::test_run_timeout_maps_to_ssherror_without_result` |
| `computeMCP_job_start` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` with `JobStartRequest`; shared selector rejects non-null shared-only exclusions | `schemas.mcp.JobStartRequest` root union of `PrivateJobStartRequest` and `SharedJobStartRequest` (discriminator `kind`, default `private`) | Union root with `kind`, `target`, overrides, queue/environment/walltime, run/workspace fields; `PreservedOverrides` keeps known override values as `JsonValue` for lock-aware gateway validation; optional `data_handles` normalizes to sorted unique `data_...` handles (<= 32; null/empty/omitted = no selection); gateway payload built from validated model fields | Explicit null vs omission preserved for preset locks; `PreservedOverrides` rejects unknown keys but preserves boolean/null/float values; headless fields require `run_mode="headless"`; shared `clean_home`/`request_id` accept null only; the model rejects an empty `command` argv list, while empty, NUL or CR argv entries are rejected later by job record validation in `jobs.py`; builders keep own checks for CLI callers; invalid/duplicate/oversize handles reject locally before any gateway call | `test_schemas_mcp.py::test_job_start_and_preview_private_shared_and_run_modes`, `test_private_explicit_nulls_are_preserved_while_omissions_are_not`, `test_documented_and_existing_mcp_payloads_remain_valid`; `test_mcp_boundary.py::test_invalid_requests_return_error_payload_without_gateway_calls`, `test_builders_receive_model_validated_values` |
| `computeMCP_job_preview` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` with `JobPreviewRequest` | `schemas.mcp.JobPreviewRequest` root union of `PrivateJobPreviewRequest` and `SharedJobPreviewRequest` | Same selector/run/workspace shape as start without `request_id`, plus optional normalized `data_handles`; gateway payload built from validated model fields | Explicit null vs omission preserved; shared preview rejects run/workspace fields; explicit `clean_home: null` is forwarded for shared preview; headless command validation matches start; builders keep own checks for CLI callers; preview never reserves, opens, probes or mutates grants | `test_schemas_mcp.py::test_job_start_and_preview_private_shared_and_run_modes`, `test_private_explicit_nulls_are_preserved_while_omissions_are_not`; `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`, `test_shared_preview_forwards_explicit_null_clean_home`, `test_builders_receive_model_validated_values` |
| `computeMCP_data_request` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `POST /v1/data/requests`; no filesystem/route/job side effect | `schemas.mcp.DataRequestCreateRequest` (shared shape with `schemas.data.DataRequestCreateRequest`) | `target`, `path` (bind-safe native path), `access` (`ro`/`rw`), `reason`, optional `label`, `request_id` idempotency key 1..128; payload forwards only present optional fields | Unknown keys rejected; explicit `access` required; returns pending request promptly; `request_id` is idempotency key not issued request id; foreign/unknown responses map to structured `data_not_found` without secret echo | `test_data_mcp.py::test_data_tools_registered_with_closed_schemas`, `test_data_tool_argument_validation`, `test_data_tool_http_contract_and_structured_responses`, `test_data_tool_gateway_error_mapping`; `test_schemas_mcp.py` boundary checks |
| `computeMCP_data_requests` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `GET /v1/data/requests` | `schemas.mcp.DataRequestsListRequest` | Optional `target`, `status` default `pending` (`pending`/`approved`/`denied`/`cancelled`/`all`), `cursor`, `limit` 1..200 | Own requests only; structured `{"items","next_cursor"}`; closed schema `additionalProperties: false`; no other client's data | `test_data_mcp.py::test_data_tools_registered_with_closed_schemas`, `test_data_tool_http_contract_and_structured_responses`, `test_data_tool_argument_validation` |
| `computeMCP_data_request_status` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `GET /v1/data/requests/{quoted id}` | `schemas.mcp.DataRequestStatusRequest` | `request_id` (strict `dreq_` grammar, URL-quoted single segment) | Shows decision and linked grant metadata; foreign and unknown requests return the same `data_not_found` | `test_data_mcp.py::test_data_tools_registered_with_closed_schemas`, `test_data_tool_http_contract_and_structured_responses`, `test_data_tool_argument_validation` |
| `computeMCP_data_request_cancel` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `POST /v1/data/requests/{quoted id}/cancel` | `schemas.mcp.DataRequestCancelRequest` | `request_id` (`dreq_`), optional `reason`; empty body when reason omitted | Pending only; approved returns `request_state_conflict`; unknown/foreign same `data_not_found`; unknown keys rejected | `test_data_mcp.py::test_data_tool_http_contract_and_structured_responses`, `test_data_tool_argument_validation` |
| `computeMCP_data_list` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `GET /v1/data/resources` | `schemas.mcp.DataListRequest` | `target`, optional exact native `path`, `cursor`, `limit` 1..200 | Active accessible resources only with native/container paths, effective access, handle, grant ID and revisions; structured `items`/`next_cursor`; no host filesystem read | `test_data_mcp.py::test_data_tool_argument_validation`, `test_data_tool_http_contract_and_structured_responses` |
| `computeMCP_data_resolve` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `POST /v1/data/resolve` | `schemas.mcp.DataResolveRequest` | `target`, native `path` (lexical root allowed), `access` (`ro`/`rw`) explicit | Component-boundary lexical lookup, no host realpath/read; explicit `matched:false` with `ambiguous`/`no_match` and choices; `rw` cannot match `ro` | `test_data_mcp.py::test_data_tools_registered_with_closed_schemas`, `test_data_tool_argument_validation`, `test_data_tool_http_contract_and_structured_responses` |
| `computeMCP_data_release` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` before `POST /v1/data/grants/{quoted id}/revoke` | `schemas.mcp.DataReleaseRequest` | `grant_id` (`dgrant_`), optional `reason`; empty body when reason omitted | Relinquishes caller's own grant idempotently; returns `grant`, `affected` queued/in-flight/running job IDs, running-job `notice` and `closed_shared_sessions`; unknown/foreign same `data_not_found`; no data deletion or remount | `test_data_mcp.py::test_data_tool_argument_validation`, `test_data_tool_http_contract_and_structured_responses`, `test_data_tool_gateway_error_mapping` |
| `computeMCP_slurm` (`mcp_server.py`) | MCP arguments | `_parse_tool_request`; explicit null filters dropped before union validation | `schemas.mcp.SlurmRequest` root union of six operation models (`partitions`, `jobs`, `accounting`, `diagnose`, `discover_partitions`, `own_associations`) | Operation discriminated union with operation-specific filters (`queue`, `environment`, `job_id`, `partition`, `cursor`); gateway payload built from validated model fields | Null values for optional filters are treated as omitted; target uses `TargetName` grammar (leading alphanumeric, 1-64 chars, original `TARGET_NAME_RE`); unknown keys rejected; job-scoped operations require `job_id`; flattened union schema is permissive about variant combinations and runtime validation rejects them | `test_schemas_mcp.py::test_slurm_operation_discriminated_union`, `test_slurm_and_draft_targets_enforce_target_name_grammar`, `test_target_name_upper_boundary_remains_accepted`; `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`, `test_builders_receive_model_validated_values` |
| `computeMCP_target_draft` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.TargetDraftRequest` | `source_target`, `partition`, `name`, `DraftOverrides`, optional `environment`, `walltime`, `AssociationSelector`, `previous` (id or `PreviousDraftRef`); gateway payload built from validated model fields | `source_target` and `name` use `TargetName` grammar (leading alphanumeric, 1-64 chars, original `TARGET_NAME_RE`); overrides reject explicit null and non-positive counts; association requires exactly one of account/use-site-account and one of qos/use-site-qos; `previous` accepts shorthand id or object; unknown keys rejected | `test_schemas_mcp.py::test_target_draft_association_previous_and_overrides`, `test_documented_and_existing_mcp_payloads_remain_valid`, `test_slurm_and_draft_targets_enforce_target_name_grammar`, `test_target_name_upper_boundary_remains_accepted`; `test_mcp_boundary.py::test_invalid_requests_return_error_payload_without_gateway_calls`, `test_builders_receive_model_validated_values` |
| `computeMCP_job_test` (`mcp_server.py`) | MCP arguments | `_parse_tool_request`; mixed selector keys get a dedicated `invalid_request` error | `schemas.mcp.JobTestRequest` root union of `DraftJobTestRequest` and `QueueJobTestRequest` | Draft selector (`draft_id`, `revision`) or queue selector (`queue`, `environment`, `walltime`, `TestOverrides`); gateway payload built from validated model fields | Selector presence decides union branch; mixed keys rejected; draft id pattern enforced; queue overrides reject explicit null and non-whole-MiB memory; builders keep own checks for CLI callers | `test_schemas_mcp.py::test_job_test_selector_presence_and_draft_queue_union`; `test_mcp_boundary.py::test_invalid_requests_return_error_payload_without_gateway_calls`, `test_builders_receive_model_validated_values` |
| `computeMCP_job_diagnose` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.JobDiagnoseRequest` | `job_id` single path segment, optional `environment` | Unknown keys rejected; environment grammar enforced | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_defaults_and_explicit_field_values_match_handler_contract` |
| `computeMCP_job_list` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.JobListRequest` | Optional `target` filter | Omitted target sends no query parameter; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_defaults_and_explicit_field_values_match_handler_contract` |
| `computeMCP_job_status` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.JobStatusRequest` | `job_id` single path segment | Path id grammar enforced before URL quoting | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_invalid_enum_literals_and_identifiers` |
| `computeMCP_job_logs` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.JobLogsRequest` | `job_id` plus `stream` literal (`both`, `stdout`, `stderr`, default `both`) | Unknown keys and invalid stream literals rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`, `test_boundary_validated_once_per_request`; `test_schemas_mcp.py::test_defaults_and_explicit_field_values_match_handler_contract` |
| `computeMCP_job_wait` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.JobWaitRequest` | `job_id`, bounded wait `timeout` default 30.0 in 0..86400 | Integers and JSON numbers accepted as seconds; bool, numeric strings, NaN and infinity rejected; HTTP client deadline adds 15 s margin | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`, `test_boundary_validated_once_per_request`; `test_schemas_mcp.py::test_resource_ranges_and_finite_timeouts` |
| `computeMCP_job_stop` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.JobStopRequest` | `job_id` single path segment | Unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_session_create` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.SessionCreateRequest` | `target`, optional `cwd` (at most 4096 UTF-8 bytes), `columns` and `rows` 1..1000 with defaults 160/50, optional `job_id` | Terminal sizes strict integers in range; omitted `cwd`/`job_id` forwarded as null/omitted per handler contract; overlong `cwd` rejected before forwarding | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_resource_ranges_and_finite_timeouts`, `test_session_create_cwd_is_bounded_by_utf8_bytes`, `test_documented_and_existing_mcp_payloads_remain_valid` |
| `computeMCP_session_write` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.SessionWriteRequest` | `session_id`, `data` string, optional `job_id` | Empty `data` accepted; trailing newline preserved | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_defaults_and_explicit_field_values_match_handler_contract` |
| `computeMCP_session_read` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.SessionReadRequest` | `session_id`, `max_bytes` non-negative default 0, bounded `wait` default 0.0, strict boolean `clean` default false, optional `job_id` | Wait shares 0..86400 bound; HTTP client timeout adds 15 s when wait is non-zero; `clean=true` forwards `"clean": true` and adds cleaned `text` alongside unchanged raw `data`, default payload omits `clean` and `text` | `test_mcp_boundary.py::test_boundary_validated_once_per_request`; `test_schemas_mcp.py::test_resource_ranges_and_finite_timeouts`, `test_documented_and_existing_mcp_payloads_remain_valid` |
| `computeMCP_session_resize` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.SessionResizeRequest` | `session_id`, `columns` and `rows` 1..1000, optional `job_id` | Strict integer terminal sizes; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_resource_ranges_and_finite_timeouts` |
| `computeMCP_session_close` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.SessionCloseRequest` | `session_id`, optional `job_id` query parameter | Unknown keys rejected; `job_id` sent only when present | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_defaults_and_explicit_field_values_match_handler_contract` |
| `computeMCP_sessions` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.SessionsRequest` | Optional `target` and `job_id` query filters | Empty params send no query | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_defaults_and_explicit_field_values_match_handler_contract` |
| `computeMCP_file_read` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileReadRequest` | `target`, opaque `path`, optional `job_id` | Path is non-empty opaque text; no filesystem access during validation | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_validation_performs_no_filesystem_or_network_io` |
| `computeMCP_file_read_base64` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileReadBase64Request` | `target`, opaque `path`, optional `job_id`; adds `encoding=base64` query | Same path rules as text read; encoding query fixed by tool | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_file_write` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileWriteRequest` | `target`, `path`, `content`, `encoding` literal (`utf-8`, `utf8`, `base64`, default `utf-8`), optional `job_id` | Unknown keys and invalid encodings rejected; content opaque string | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_defaults_and_explicit_field_values_match_handler_contract`, `test_documented_and_existing_mcp_payloads_remain_valid` |
| `computeMCP_file_list` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileListRequest` | `target`, opaque `path`, optional `job_id` | Path stored as opaque text; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_file_stat` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileStatRequest` | `target`, opaque `path`, optional `job_id` | Path stored as opaque text; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_file_mkdir` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileMkdirRequest` | `target`, opaque directory `path`, optional `job_id` | Path stored as opaque text; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_file_remove` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileRemoveRequest` | `target`, opaque `path`, optional `job_id` | Path stored as opaque text; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_file_rename` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileRenameRequest` | `target`, opaque `source` and `destination`, optional `job_id` | Both paths non-empty opaque text; unknown keys rejected | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_missing_required_and_wrong_scalar_types` |
| `computeMCP_file_upload` (`mcp_server.py`) | MCP arguments | `_parse_tool_request`; local path existence checked only after model validation | `schemas.mcp.FileUploadRequest` | `target`, `local_path`, remote `path`, booleans `append`/`parents`/`recursive`, optional `job_id` | Local path is plain non-empty string during validation; unknown keys rejected | `test_mcp_boundary.py::test_file_transfer_tools_forward_identical_payloads`; `test_schemas_mcp.py::test_validation_performs_no_filesystem_or_network_io` |
| `computeMCP_file_upload_tar` (`mcp_server.py`) | MCP arguments | `_parse_tool_request`; local tar root validated after model validation | `schemas.mcp.FileUploadTarRequest` | `target`, `local_path`, remote `path`, `parents` default true, optional `job_id` | Local path opaque until tar validation; unknown keys rejected | `test_mcp_boundary.py::test_file_transfer_tools_forward_identical_payloads`; `test_schemas_mcp.py::test_every_tool_has_a_valid_representative_payload` |
| `computeMCP_file_upload_tree` (`mcp_server.py`) | MCP arguments | `_parse_tool_request`; directory existence checked after model validation | `schemas.mcp.FileUploadTreeRequest` | `target`, `local_path`, remote `path`, upload flags, `max_files` non-negative default 0, optional `include`/`exclude` string lists, optional `job_id` | `max_files` rejects negative and non-integer values; glob lists accepted as strings; no filesystem access in model | `test_mcp_boundary.py::test_file_transfer_tools_forward_identical_payloads`; `test_schemas_mcp.py::test_resource_ranges_and_finite_timeouts` |
| `computeMCP_file_download` (`mcp_server.py`) | MCP arguments | `_parse_tool_request`; local destination created after model validation | `schemas.mcp.FileDownloadRequest` | `target`, remote `path`, `local_path`, `recursive` default false, optional `job_id` | Paths opaque text; unknown keys rejected | `test_mcp_boundary.py::test_file_transfer_tools_forward_identical_payloads`; `test_schemas_mcp.py::test_documented_and_existing_mcp_payloads_remain_valid` |
| `computeMCP_file_chmod` (`mcp_server.py`) | MCP arguments | `_parse_tool_request` | `schemas.mcp.FileChmodRequest` | `target`, path, `mode` plain string, optional `job_id` | `ChmodMode` is plain `str` passed through; `+755` and `7_5_5` accepted as before; invalid modes such as `99z` defer to `files.parse_mode` at the gateway with its existing 502 mapping | `test_mcp_boundary.py::test_migrated_tools_forward_identical_gateway_payloads`; `test_schemas_mcp.py::test_chmod_mode_preserves_files_parse_mode_compatible_strings`, `test_invalid_chmod_mode_is_deferred_to_gateway_parse_mode` |

## Gateway HTTP routes

Wired routes call `_parse_gateway_body` (`src/compute_mcp/gateway.py:898`),
which delegates to `validation.parse_gateway_request` and maps `BoundaryError`
to the existing flat HTTP 400 `invalid_request` envelope. Authentication and
policy gates run before body parsing where they already did, so an
unauthenticated invalid request still returns 401. `_LegacyRequest` models keep
`extra="ignore"` and the historical scalar coercions for exec, session and file
routes; closed models reject unknown keys, matching the base handler checks on
the five closed routes.

Observable difference for invalid requests: the five closed-body routes
`/v1/targets/{target}/slurm`,
`/v1/targets/{target}/drafts/{draft_id}/revoke`,
`/v1/targets/{target}/drafts/{draft_id}/confirm`,
`/v1/jobs/{job_id}/diagnose` and `/v1/jobs/{job_id}/release` already rejected
unknown keys in the base commit through `_require_allowed_fields` with message
`request has unknown fields`, code `invalid_request` and HTTP 400. The models
keep unknown-key rejection and the same code and status, but the
`invalid_request` `message` text now names the offending field paths (for
example `gateway.slurm: invalid request (x: Extra inputs are not permitted
[extra_forbidden])`). Accepted payloads are unchanged. Exec, session and file
routes keep ignoring unknown top-level keys. All 20 verbatim documented MCP
payloads in `tests/test_schemas_mcp.py` and the gateway fixtures in
`tests/test_schemas_gateway.py` and `tests/test_validation_boundaries.py` were
verified unchanged. Closed request models with aliased wire keys set
`validate_by_alias=True` and `validate_by_name=False`, so underscore Python
field names are rejected and only published wire names validate.

Known preserved ordering (matching the base commit): `h_exec` and
`h_session_create` validate selector fields against the base rules first, then
authorize target/alias/job (403/404 answers win), then validate the full request
model, then open a connection or create a session. Session write/read/resize
and file routes validate their body fields before session/job authorization
because the base commit did the same. `h_release_job` initializes the job store
and authorizes the record before body parsing, while `h_diagnose` parses the
body before `_authorized_job`; both orders keep foreign and unknown job ids
identical (hidden 404).

Common gateway model tests:
`tests/test_schemas_gateway.py::test_every_gateway_route_model_has_a_valid_payload`,
`test_round_trip_and_closed_unknown_field_rejection`,
`test_closed_models_declare_additional_properties_false`,
`test_missing_required_unknown_and_wrong_scalar_types`,
`test_compatibility_fixtures_from_existing_tests_and_docs`, and
`tests/test_schemas_gateway.py::test_redaction_and_error_mapping_never_echo_submitted_values`.
Receiver ordering, unknown-field rejection without side effects and bounded
error messages are covered by
`tests/test_validation_boundaries.py::test_exec_authorization_precedes_body_validation`,
`test_exec_selector_gate_preserves_base_command_error`,
`test_session_create_authorization_precedes_body_validation`,
`test_closed_routes_reject_unknown_fields_before_service_side_effects`,
`test_file_route_invalid_bodies_reject_before_sftp_or_job_op`,
`test_session_write_and_read_invalid_scalars_reject_before_await` and
`test_long_unknown_field_error_message_is_bounded_and_value_free`.

| Entry point | Input source | Current validation | Chosen model / parser | Internal typed representation | Compatibility considerations | Tests |
| --- | --- | --- | --- | --- | --- | --- |
| `GET /v1/targets` (`gateway.h_list_targets`) | Query parameter `detail` | Auth first, then `_parse_gateway_body(TargetsListQuery, ...)` mapping invalid values to `invalid_request` 400 | `schemas.gateway.TargetsListQuery` | Optional `detail`: literal `minimal`/`full`, default `full` | Omitted/`full` keeps the existing full target rows byte-compatible; `minimal` projects to `name`/`state`/`sharing`/`remaining_jobs`/`connected` with unavailable usage as `remaining_jobs: null`; unrelated query keys ignored; only visible rows projected | `test_schemas_gateway.py::test_targets_list_query_detail_selector`; `tests/test_gateway.py::test_gateway_list_targets_default_payload_is_pinned_byte_compatible`, `test_gateway_list_targets_detail_minimal_shrinks_two_targets_by_10x`, `test_gateway_list_targets_detail_minimal_field_derivation`, `test_gateway_list_targets_invalid_detail_is_invalid_request`, `test_gateway_list_targets_detail_minimal_hides_restricted_targets`, `test_gateway_list_targets_detail_minimal_empty_for_no_visible_targets`, `test_gateway_list_targets_detail_minimal_uses_client_private_usage`, `test_gateway_list_targets_detail_minimal_ignores_extra_query_keys`, `test_mcp_targets_detail_matches_http_route` |
| `POST /v1/exec` (`gateway.h_exec`) | JSON body via `_read_closed_json`; optional `job_id` query fallback | Base rules first: selector gate on `target` and `command` string, then target/alias/job authorization (403/404 wins), then `_parse_gateway_body(ExecRequest, ...)` before any connection or provider call | `schemas.gateway.ExecRequest` (`_LegacyRequest`) | `target`, `command`, `timeout` float or null, `cwd`, `stdin`, `env` string map, `job_id` | Unknown top-level keys ignored; `timeout` accepts null, empty string or any finite JSON number as seconds; bool and numeric strings rejected; `env` keys and values keep `str()` coercion; full invalid body returns 400 before any provider call; timeout expiry maps to HTTP 502 plain text `remote command timed out` without partial output, and `/v1/exec` keeps its legacy non-structured error behavior | `tests/test_validation_boundaries.py::test_invalid_exec_is_rejected_before_any_connection`, `test_exec_authorization_precedes_body_validation`, `test_exec_selector_gate_preserves_base_command_error`, `test_valid_exec_reaches_backend_with_compatible_values`, `test_unauthenticated_invalid_request_is_still_401`, `test_existing_operational_job_check_still_runs_after_validation`; `test_schemas_gateway.py::test_exec_coercions_and_session_timeout_semantics_match_handlers`; `test_gateway.py::test_exec_explicit_timeout_reaches_backend`, `test_exec_timeout_returns_502_without_partial_output`, `test_mcp_exec_boundary_explicit_small_timeout_success`, `test_mcp_exec_boundary_timeout_fails_without_result_fields` |
| `POST /v1/targets/{target}/slurm` (`gateway.h_slurm`) | JSON body | `_parse_gateway_body` after auth, alias denial and target policy checks; null optional filters dropped before union validation | `schemas.gateway.GatewaySlurmRequest` root union of six operation models | Operation discriminated union with operation-specific filters | Closed model keeps the base unknown-key rejection (now with field-path message) without touching Slurm services; null queue/environment/job_id/partition/cursor treated as omitted; filters validated by environment/target helpers later as before | `test_schemas_gateway.py::test_slurm_operation_discriminated_union_and_filters`, `test_closed_models_declare_additional_properties_false`; `tests/test_validation_boundaries.py::test_closed_routes_reject_unknown_fields_before_service_side_effects`, `test_malformed_remote_response_is_rejected_at_receiving_boundary` |
| `POST /v1/targets/{target}/drafts/{draft_id}/revoke` (`gateway.h_draft_revoke`) | JSON body | `_parse_gateway_body` after auth and target gates | `schemas.gateway.DraftRevokeRequest` (closed empty model) | No body fields | Closed empty model keeps the base unknown-key rejection with field-path message before service side effects; empty object accepted as before | `test_schemas_gateway.py::test_every_gateway_route_model_has_a_valid_payload`, `test_closed_models_declare_additional_properties_false`; `tests/test_validation_boundaries.py::test_closed_routes_reject_unknown_fields_before_service_side_effects` |
| `POST /v1/targets/{target}/drafts/{draft_id}/confirm` (`gateway.h_draft_confirm`) | JSON body | `_parse_gateway_body` after admin, alias and target gates | `schemas.gateway.DraftConfirmRequest` | Optional positive integer `revision` | Closed model keeps the base unknown-key rejection with field-path message before service side effects; bool and numeric-string revisions rejected; null revision matches omission | `test_schemas_gateway.py::test_missing_required_unknown_and_wrong_scalar_types`, `test_numeric_fields_reject_bool_numeric_strings_and_bad_ranges`; `tests/test_validation_boundaries.py::test_closed_routes_reject_unknown_fields_before_service_side_effects` |
| `POST /v1/jobs/{job_id}/diagnose` (`gateway.h_diagnose`) | JSON body | `_parse_gateway_body` before job authorization lookup | `schemas.gateway.JobDiagnoseRequest` | Optional environment name | Closed model keeps the base unknown-key rejection with field-path message before service side effects; environment grammar enforced; long unknown-field message is bounded and value-free | `test_schemas_gateway.py::test_every_gateway_route_model_has_a_valid_payload`, `test_missing_required_unknown_and_wrong_scalar_types`; `tests/test_validation_boundaries.py::test_closed_routes_reject_unknown_fields_before_service_side_effects`, `test_long_unknown_field_error_message_is_bounded_and_value_free` |
| `POST /v1/jobs/{job_id}/release` (`gateway.h_release_job`) | JSON body | `_parse_gateway_body` after admin and target/record authorization | `schemas.gateway.JobReleaseRequest` | `reason` bounded non-empty string max 1024, optional `scheduler_evidence` max 2048, `confirm_absent` boolean default false | Closed model keeps the base unknown-key rejection with field-path message before service side effects; strict boolean for `confirm_absent`; reason rejects empty/whitespace and NUL/CR; NUL/CR rejected in evidence | `test_schemas_gateway.py::test_every_gateway_route_model_has_a_valid_payload`, `test_missing_required_unknown_and_wrong_scalar_types`, `test_compatibility_fixtures_from_existing_tests_and_docs`; `tests/test_validation_boundaries.py::test_closed_routes_reject_unknown_fields_before_service_side_effects` |
| `POST /v1/clients/{client}/revoke` (`gateway.h_client_revoke`) | JSON body | `_parse_gateway_body` after the admin check, before the client lookup | `schemas.gateway.ClientRevokeRequest` | `token_fingerprint` string `sha256:<12 hex>` | Closed model; an unknown client is `not_found` | `tests/test_client_revoke.py` |
| `POST /v1/sessions` (`gateway.h_session_create`) | JSON body; optional `job_id` query fallback | Base rules first: selector gate on `target`, then target/alias/job authorization (403/404 wins), then `_parse_gateway_body(SessionCreateRequest, ...)` before any session side effect | `schemas.gateway.SessionCreateRequest` (`_LegacyRequest`) | `target`, `cwd` (at most 4096 UTF-8 bytes), integer `columns` default 160, `rows` default 50, optional `job_id` | Unknown top-level keys ignored; terminal sizes remain strict integers; overlong `cwd` rejected; full invalid body returns 400 after authorization but before PTY/session work | `test_schemas_gateway.py::test_legacy_routes_keep_ignoring_unknown_top_level_keys`, `test_numeric_fields_reject_bool_numeric_strings_and_bad_ranges`, `test_session_create_cwd_is_bounded_by_utf8_bytes`; `tests/test_validation_boundaries.py::test_session_create_authorization_precedes_body_validation` |
| `POST /v1/sessions/{session}/write` (`gateway.h_session_write`) | JSON body | `_parse_gateway_body`, then session/job authorization (base order) | `schemas.gateway.SessionWriteRequest` (`_LegacyRequest`) | `data` string default empty, optional `job_id` | Body fields validate before session/job authorization because the base commit did the same; unknown keys ignored; implicit empty input matches handler behavior; invalid scalars reject before any await | `test_schemas_gateway.py::test_legacy_routes_keep_ignoring_unknown_top_level_keys`, `test_every_gateway_route_model_has_a_valid_payload`; `tests/test_validation_boundaries.py::test_session_write_and_read_invalid_scalars_reject_before_await` |
| `POST /v1/sessions/{session}/read` (`gateway.h_session_read`) | JSON body | `_parse_gateway_body`, then session/job authorization (base order) | `schemas.gateway.SessionReadRequest` (`_LegacyRequest`) | `max_bytes` non-negative integer default 0, `wait` float default 0.0 bounded to 0..86400, strict boolean `clean` default false, optional `job_id` | Body fields validate before session/job authorization because the base commit did the same; unknown keys ignored; `wait` accepts null, empty string and JSON ints as floats within 0..86400 and rejects bool, negative/out-of-range values, numeric strings, NaN and infinity; `clean` accepts only JSON booleans and rejects 0/1, strings and null; `clean=true` adds cleaned `text` while raw `data` stays unchanged, default response has no `text` | `test_schemas_gateway.py::test_exec_coercions_and_session_timeout_semantics_match_handlers`, `test_numeric_fields_reject_bool_numeric_strings_and_bad_ranges`; `tests/test_validation_boundaries.py::test_session_write_and_read_invalid_scalars_reject_before_await` |
| `POST /v1/sessions/{session}/resize` (`gateway.h_session_resize`) | JSON body | `_parse_gateway_body`, then session/job authorization (base order) | `schemas.gateway.SessionResizeRequest` (`_LegacyRequest`) | `columns`, `rows` integers, optional `job_id` | Body fields validate before session/job authorization because the base commit did the same; unknown keys ignored; strict integers; invalid request returns 400 before session lookup | `tests/test_validation_boundaries.py::test_invalid_session_resize_is_rejected_before_session_lookup`; `test_schemas_gateway.py::test_numeric_fields_reject_bool_numeric_strings_and_bad_ranges` |
| `PUT /v1/files/write` (`gateway.h_file_write`) | JSON body; target/job in query | `_parse_gateway_body` before encoding decode and SFTP/connection open (base order) | `schemas.gateway.FileWriteRequest` (`_LegacyRequest`) | `path`, `encoding` literal or null, `content` string default empty, optional `job_id` | Body fields validate before job authorization because the base commit did the same; unknown keys ignored; base64 validity and utf-8 encode errors keep existing 400 mapping; invalid body returns 400 before SFTP/connect | `tests/test_validation_boundaries.py::test_invalid_file_write_is_rejected_before_sftp_or_connect`, `test_valid_file_write_reaches_sftp_side_effect_path`; `test_schemas_gateway.py::test_legacy_routes_keep_ignoring_unknown_top_level_keys` |
| `POST /v1/files/mkdir` (`gateway.h_file_mkdir`) | JSON body | `_parse_gateway_body` before job/file operation (base order) | `schemas.gateway.FileMkdirRequest` (`_LegacyRequest`) | `path` non-empty string, optional `job_id` | Body fields validate before job authorization because the base commit did the same; unknown keys ignored; missing path or non-string rejected without SFTP or job op | `test_schemas_gateway.py::test_missing_required_unknown_and_wrong_scalar_types`, `test_legacy_routes_keep_ignoring_unknown_top_level_keys`; `tests/test_validation_boundaries.py::test_file_route_invalid_bodies_reject_before_sftp_or_job_op` |
| `POST /v1/files/remove` (`gateway.h_file_remove`) | JSON body | `_parse_gateway_body` before job/file operation (base order) | `schemas.gateway.FileRemoveRequest` (`_LegacyRequest`) | `path` non-empty string, optional `job_id` | Body fields validate before job authorization because the base commit did the same; unknown keys ignored; path remains opaque; invalid body rejects before SFTP or job op | `test_schemas_gateway.py::test_every_gateway_route_model_has_a_valid_payload`, `test_legacy_routes_keep_ignoring_unknown_top_level_keys`; `tests/test_validation_boundaries.py::test_file_route_invalid_bodies_reject_before_sftp_or_job_op` |
| `POST /v1/files/rename` (`gateway.h_file_rename`) | JSON body | `_parse_gateway_body` before job/file operation (base order) | `schemas.gateway.FileRenameRequest` (`_LegacyRequest`) | `source`, `destination` non-empty strings, optional `job_id` | Body fields validate before job authorization because the base commit did the same; unknown keys ignored; both paths remain opaque; invalid body rejects before SFTP or job op | `test_schemas_gateway.py::test_missing_required_unknown_and_wrong_scalar_types`, `test_legacy_routes_keep_ignoring_unknown_top_level_keys`; `tests/test_validation_boundaries.py::test_file_route_invalid_bodies_reject_before_sftp_or_job_op` |
| `POST /v1/files/chmod` (`gateway.h_file_chmod`) | JSON body | `_parse_gateway_body`; octal parse remains in `files.parse_mode` (base order) | `schemas.gateway.FileChmodRequest` (`_LegacyRequest`) | `path`, opaque `mode` JSON value, optional `job_id` | Body fields validate before job authorization because the base commit did the same; unknown keys ignored; `mode` is passed through so `files.parse_mode` keeps its existing octal conversion and transport error mapping; invalid body rejects before SFTP or job op | `test_schemas_gateway.py::test_every_gateway_route_model_has_a_valid_payload`, `test_legacy_routes_keep_ignoring_unknown_top_level_keys`; `tests/test_validation_boundaries.py::test_file_route_invalid_bodies_reject_before_sftp_or_job_op` |

| `POST /v1/data/requests`, `GET /v1/data/requests`, `GET /v1/data/requests/{id}`, `POST /v1/data/requests/{id}/cancel`, `/approve`, `/deny`, `GET /v1/data/resources`, `POST /v1/data/resolve`, `GET /v1/data/grants`, `POST /v1/data/grants`, `POST /v1/data/grants/{id}/revoke` (`gateway.h_data_*`) | JSON bodies/query/path IDs through authenticated gateway data routes | Strict closed data request/query models (`schemas.data`), admin/caller authorization, target/alias policy, source verification over an already-open route, atomic durable state/activation decisions; structured error mapping | `schemas.data.DataRequestCreateRequest`, `DataRequestsListRequest`, `DataRequestStatusRequest`, `DataRequestCancelRequest`, `DataApproveRequest`, `DataDenyRequest`, `DataGrantCreateRequest`, `DataGrantListRequest`, `DataResourceListRequest`, `DataResolveRequest`, `DataReleaseRequest`, `DataRevokeRequest`; projections `data_access.public_request/public_grant/public_resource/public_mount_plan` | Public request/grant/resource/mount objects with requested vs effective values, states, revisions, availability and affected job lists; preview/job views add bounded `JobDataMountView` data (`schemas/responses.py`) | Unknown/foreign IDs share 404 `data_not_found`; unknown fields/wrong types rejected; foreign IDs never leak paths/grants; no unauthenticated data endpoint; `/preview`, `/sbatch`, `/shared` add validated `data_handles`; `/slurm` and `/sbatch-test` do not accept data handles; activation decision/request persisted under `<state-root>/data/activation/` | `tests/test_data_access.py`, `tests/test_data_cli.py`, `tests/test_data_mcp.py`, `tests/test_data_plan.py`, `tests/test_schemas_records.py`; live coverage in `tests_live/test_data_access.py` and MCP surface |

### Unwired gateway routes

These routes have models in `src/compute_mcp/schemas/gateway.py` but still use
their existing hand-written validation. The reason and remaining-work marker
are recorded here so wiring can be done without changing accepted payloads.

| Entry point | Input source | Current validation | Chosen model / parser | Internal typed representation | Compatibility considerations | Tests |
| --- | --- | --- | --- | --- | --- | --- |
| `POST /v1/targets/{target}/connect` (`gateway.h_connect`), `/open` (`gateway.h_target_open`), `/refresh` (`gateway.h_refresh`), `/shared` (`gateway.h_target_shared`), `/sbatch` (`gateway.h_target_sbatch`), `/preview` (`gateway.h_preview`) | JSON body; dual managed and legacy branches | Existing `_read_closed_json` plus per-branch `_require_allowed_fields` checks and legacy defaults; handlers unchanged | Models exist: `ConnectRequest`, `TargetOpenRequest`, `RefreshRequest`, `TargetSharedRequest`, `TargetSbatchRequest`, `PreviewRequest`, `ManagedOverrides`, `ManagedParameters`, `WorkspaceMount`; managed bodies carry additive `data_handles` validated/normalized by shared handle rules | Existing handler dictionaries and call to policy/plan builders | Managed and legacy branches deliberately accept different unknown-key sets; wiring requires preserving each branch's exact accepted set. `<!-- REMAINING_WORK: gateway connect/open/refresh/shared/sbatch/preview -->` | `test_schemas_gateway.py::test_override_sources_are_mutually_exclusive_and_preserve_scalars`, `test_workspace_run_fields_and_shared_preview_combinations`; existing `tests/test_gateway.py`, `tests/test_gateway_v2.py` |
| `POST /v1/targets/{target}/drafts` (`gateway.h_draft_create`), `/sbatch-test` (`gateway.h_sbatch_test`), `POST /v1/enroll` (`gateway.h_enroll_create`), `/v1/enroll-requests/{request}/approve` (`gateway.h_enroll_approve`) | JSON body | Existing validators (`_require_allowed_fields`, `validate_sbatch_test_request`, enrollment presence and type checks, alias/auth ordering) preserved | Models exist: `DraftCreateRequest`, `SbatchTestRequest`, `DraftTestRequest`, `QueueTestRequest`, `EnrollCreateRequest`, `EnrollApproveRequest` | Existing handler dicts and validator outputs | Alias authorization and admin target checks must keep their current order (some run before body parsing); unauthenticated enrollment rejects `admin` even when null and ignores unknown keys; wiring models needs those exact behaviors. `<!-- REMAINING_WORK: gateway draft-create/sbatch-test/enroll-create/approve -->` | `test_schemas_gateway.py::test_sbatch_test_draft_and_queue_discriminated_union`, `test_draft_association_previous_and_enrollment_models`; existing `tests/test_enrollment.py`, `tests/test_slurm_draft_v2.py` |
| `POST /v1/targets/{target}/stop` (`gateway.h_stop`), `/enable` (`gateway.h_enable`), `/disable` (`gateway.h_disable`), `POST /v1/jobs/{job_id}/cancel` (`gateway.h_cancel_job`), `/detach` (`gateway.h_detach_job`), `POST /v1/reload` (`gateway.h_reload`), `POST /v1/enroll-requests/{request}/deny` (`gateway.h_enroll_deny`) | No body parsed today | Existing handlers do not read a JSON body | Empty closed models exist unused: `StopRequest`, `JobCancelRequest`, `JobDetachRequest`, `ReloadRequest`, `EnrollDenyRequest` | None | Wiring an empty closed model would start rejecting unknown body keys where bodies are currently ignored; treat it as a behavior decision, not a mechanical swap. `<!-- REMAINING_WORK: empty-body gateway routes -->` | `test_schemas_gateway.py::test_every_gateway_route_model_has_a_valid_payload`; existing `tests/test_gateway.py`, `tests/test_control.py` |
| `POST /v1/targets/{target}/drafts/{draft_id}/export` (`gateway.h_draft_export`), `/installer-preview` (`gateway.h_draft_installer_preview`), `/installer-apply` (`gateway.h_draft_installer_apply`) | JSON body | Hand-written `_require_allowed_fields` and scalar checks in handlers and `_draft_installer_action` | No dedicated Pydantic model yet; field sets `{revision}`, `{revision, include_entry}`, plus apply `expected_revision` and `confirm_digest` | Existing validated dict fields passed to draft/installer helpers | Keep `expected_revision_required` and scalar error ordering; add models when these routes move. `<!-- REMAINING_WORK: draft export/installer request models -->` | Existing `tests/test_slurm_draft_v2.py`, `tests/test_slurm_installer.py` |
| Health, target/job/session/file GET and DELETE routes, draft GET, enrollment GET routes, client admin GET routes | Query strings and path parameters only, except streamed upload bodies | Existing query helpers (`_query_required_string`, `_query_bool`, `_body_*`), path segment quoting and stream body bounds | No JSON body model; streamed bodies validated incrementally by `tar_stream.py` and upload limits | Existing handler locals | Query grammar and streaming behavior stay unchanged; do not wrap streamed bodies in buffered JSON models. `<!-- REMAINING_WORK: query/stream route inventory -->` | Existing `tests/test_gateway.py`, `tests/test_files_job_scope.py`, `tests/test_tar_stream_upload.py`, `tests/test_sessions.py` |

## Configuration sources

The TOML loader in `src/compute_mcp/config.py` (`load_config` at `config.py:3395`,
`_parse_config_v2` at `config.py:5895`) remains the authoritative typed parser
for file configuration and is not migrated to Pydantic. `schemas.settings`
covers only the text layers that callers pass explicitly (process environment
mappings and CLI option text). Its parsers are pure: no `os.environ` read, no
filesystem check, no `expanduser`, no directory creation. General precedence is
file < environment < CLI; `parse_control_settings` documents two deliberate
exceptions: the config-dir `operator.token` local file outranks ambient
`COMPUTEMCP_TOKEN`, and TOML queue/recipe/target `container_user` values
outrank `COMPUTEMCP_SSH_USER`. Empty environment values are treated as unset
where the existing component treats them that way. The `parse_*` settings
functions are pure and tested, but runtime env readers in `config.py`,
`gateway.py`, `mcp_server.py`, `control.py`, `handshake.py`, `slurm_cli.py` and
`setup.py` still read `os.environ` directly; `parse_text_bool` is unused. Rows
using these parsers are marked parser ready, runtime wiring pending.

| Entry point | Input source | Current validation | Chosen model / parser | Internal typed representation | Compatibility considerations | Tests |
| --- | --- | --- | --- | --- | --- | --- |
| TOML configuration file | TOML entry file plus includes | Strict config v2 loader, includes, ranges, closed schema checks in `config.py` | `config.load_config` and `_parse_config_v2` (authoritative, not migrated) | `GatewayConfig`, `TargetConfig`, `ClientConfig`, policy snapshot dataclasses | Config v2 required in entry file only; no environment-variable expansion; existing file semantics unchanged | `tests/test_config.py`, `tests/test_config_v2.py`, `tests/test_schemas_settings.py::test_defaults_with_empty_environment` |
| Gateway state root | CLI `--state-dir` > env `COMPUTEMCP_STATE_DIR` > TOML config-dir/state fallback | Parser ready, runtime wiring pending: runtime `gateway._configured_state_root` reads `os.environ` directly (`gateway.py:1117`); `parse_gateway_settings` selects CLI, then non-empty env, then caller fallback; path not expanded or checked | `schemas.settings.GatewaySettings`, `parse_gateway_settings` | `state_dir: Path or None` | Empty env ignored; CLI value maps to `Path` with argparse semantics; fallback stays in gateway/config layer | `test_schemas_settings.py::test_defaults_with_empty_environment`, `test_env_values_and_cli_override_precedence`, `test_empty_string_semantics`, `test_paths_are_not_checked_or_created` |
| Gateway CLI plumbing | `--listen`, `--port`, `--transport`, `--token-file` plus TOML | argparse parsing and TOML plumbing in `gateway.py` | Not modelled in `schemas.settings` | Existing gateway locals | Kept as argparse and TOML plumbing; no behavior change | Existing `tests/test_config.py`, `tests/test_gateway.py` |
| MCP bridge endpoint | Env `COMPUTEMCP_GATEWAY`, `COMPUTEMCP_TOKEN` (both required) | Parser ready, runtime wiring pending: runtime `mcp_server._client_from_env` reads `os.environ` directly (`mcp_server.py:720`); `parse_mcp_server_settings` requires non-empty strings | `schemas.settings.McpServerSettings`, `parse_mcp_server_settings` | `gateway_url`, `token`; `.url` alias | No trim, no URL validation, trailing slash preserved; missing or empty variable reported with `BoundaryError` loc naming the env var | `test_schemas_settings.py::test_defaults_with_empty_environment`, `test_env_values_and_cli_override_precedence`, `test_secrets_never_appear_in_issue_messages` |
| Default config paths | Env `XDG_CONFIG_HOME` > `<home_dir>/.config` | Parser ready, runtime wiring pending: runtime `config._xdg_config_home` reads `os.environ` directly (`config.py:162`); `parse_config_paths` resolves default config, token and operator-token paths with explicit `home_dir` | `schemas.settings.ConfigPaths`, `parse_config_paths` | `config_home`, `config_path`, `token_path`, `operator_token_path` paths | No tilde expansion or existence check; empty `XDG_CONFIG_HOME` falls back | `test_schemas_settings.py::test_defaults_with_empty_environment`, `test_whitespace_and_tilde_are_not_stripped_or_expanded`, `test_paths_are_not_checked_or_created` |
| Container login account | TOML queue/recipe environment > TOML target > env `COMPUTEMCP_SSH_USER` > default `ubuntu` | Parser ready, runtime wiring pending: runtime `config.container_login_user` (`config.py:399`) reads `os.environ` directly (`config.py:420`); `parse_container_user_settings` validates only the selected candidate against non-root account grammar | `schemas.settings.ContainerUserSettings`, `parse_container_user_settings` | `container_user: str` | An invalid ambient env value is not validated when TOML supplies the account; `root` rejected; regex matches config loader | `test_schemas_settings.py::test_defaults_with_empty_environment`, `test_container_user_precedence_skips_invalid_unused_env`, `test_env_values_and_cli_override_precedence` |
| gatewayctl settings | URL: `--gateway` > env `COMPUTEMCP_GATEWAY` > TOML `server.listen`/`port`; token: `--token` > config-dir `operator.token` > env `COMPUTEMCP_TOKEN` > tokens-file plaintext; timeout: subcommand `--timeout` > global `--timeout` > TOML provision timeout plus margin > 60.0; draft state: `--state-dir` > env `COMPUTEMCP_STATE_DIR` > TOML config-dir/state | Parser ready, runtime wiring pending: runtime `control._resolve_gateway` (`control.py:204`), `_resolve_token` (`control.py:234`) and draft state (`control.py:3073`) read `os.environ` directly; `parse_control_settings` with explicit caller-supplied file text values rejects missing token, whitespace-only CLI state dir, non-positive/non-finite timeout | `schemas.settings.ControlSettings`, `parse_control_settings` | `gateway_url`, `token`, positive finite `timeout`, optional `state_dir` | URL strips trailing slashes and brackets IPv6 loopback; operator token is stripped; `operator.token` deliberately outranks env; caller reads files and passes text | `test_schemas_settings.py::test_control_url_token_timeout_and_state_precedence`, `test_text_conversions_boolean_integer_float`, `test_numeric_bounds_and_compatibility`, `test_cli_gateway_truthy_rstrip_preserves_compat` |
| Handshake endpoint | CLI `--gateway` > env `COMPUTEMCP_GATEWAY` > `--host`/`--port` fallback | Parser ready, runtime wiring pending: runtime `handshake._build_gateway_url` reads `os.environ` directly (`handshake.py:46`); `parse_handshake_settings` parses port text as int without range check | `schemas.settings.HandshakeSettings`, `parse_handshake_settings` | `gateway_url`, `host`, `port: int` | Default host `host.containers.internal`, default port 2222; URL strips trailing slash; invalid port text maps to `BoundaryError` loc `--port` | `test_schemas_settings.py::test_handshake_precedence_and_fallback`, `test_text_conversions_boolean_integer_float` |
| Slurm shim endpoint | Env `COMPUTEMCP_GATEWAY`, `COMPUTEMCP_TOKEN` (required) | Parser ready, runtime wiring pending: runtime `slurm_cli._gateway_endpoint_from_env` reads `os.environ` directly (`slurm_cli.py:992`); `parse_slurm_cli_settings` requires both and strips trailing `/` from URL | `schemas.settings.SlurmCliSettings`, `parse_slurm_cli_settings` | `gateway_url`, `token` | No token trim; missing/empty env reported by source variable name | `test_schemas_settings.py::test_defaults_with_empty_environment`, `test_env_values_and_cli_override_precedence` |
| Setup wizard settings | Env `COMPUTEMCP_SETUP_ANSWERS`, `COMPUTEMCP_LOCK_WAIT_SECONDS` | Parser ready, runtime wiring pending: runtime `setup._config_lock_timeout` (`setup.py:111`) and answers reader (`setup.py:536`) read `os.environ` directly; `parse_setup_settings` parses answers path and lock timeout text via Python float, rejects non-finite and negative, accepts zero | `schemas.settings.SetupSettings`, `parse_setup_settings` | `answers_file: Path or None`, `lock_wait_seconds: float` default 10.0 | Non-empty answers path only; no existence check or expanduser; timeout grammar matches setup | `test_schemas_settings.py::test_defaults_with_empty_environment`, `test_text_conversions_boolean_integer_float`, `test_numeric_bounds_and_compatibility`, `test_empty_string_semantics` |
| Query-string boolean helper | Text strings if callers adopt it | Parser ready, runtime wiring pending: runtime still calls `gateway._query_bool`; `parse_text_bool` mirrors it exactly | `schemas.settings.parse_text_bool` | `bool` | `1`, `true`, `yes` case-insensitive are true; every other string including empty is false; no current modelled env or CLI setting uses it | `test_schemas_settings.py::test_text_conversions_boolean_integer_float` |

## Responses between processes

Response models are forward-compatible receivers (`extra="ignore"`, strict
scalar types, frozen). They validate decoded payloads and repository fixtures;
the legacy `GatewayClient.request` in `mcp_server.py` still returns the decoded
JSON mapping directly and `slurm_cli.parse_gateway_error_payload` still handles
gateway error text, so wiring these models into the runtime client remains
listed under [Remaining work](#remaining-work).

| Entry point | Input source | Current validation | Chosen model / parser | Internal typed representation | Compatibility considerations | Tests |
| --- | --- | --- | --- | --- | --- | --- |
| Gateway to MCP/CLI success and error envelopes | Decoded HTTP JSON body | Existing manual dict handling; `parse_gateway_error_payload` in `slurm_cli.py` | `schemas.responses.GatewaySuccessEnvelope`, `GatewayErrorEnvelope`, `GatewayNestedErrorEnvelope`, `parse_success_envelope`, `parse_gateway_error_envelope`, `GATEWAY_ERROR_CODES`, `is_known_error_code` | Root JSON object or typed error fields (`code`, `message`, `retry_after`, `path`, `reason`, `correlation_id`, `details`) | Success body is the payload object directly with no wrapper; errors accept flat body and nested `{"error": {...}}`; unknown keys ignored; new error codes accepted as strings while stable vocabulary is documented | `tests/test_schemas_records.py::test_success_envelope_accepts_object_and_rejects_non_object`, `test_error_envelope_flat_and_nested_contract`, `test_error_envelope_malformed_and_stable_codes`; `tests/test_validation_boundaries.py::test_malformed_remote_response_is_rejected_at_receiving_boundary` |
| Target views | `GET /v1/targets`, `GET /v1/targets/{target}` responses | Hand-built sanitized dicts in `gateway._public_target`; `GET /v1/targets?detail=minimal` projects via `gateway._minimal_target_row` | `schemas.responses.TargetItem`, `TargetListResponse`, `TargetAgent`, `TargetContainerLimits`, `TargetMinimalItem`, `TargetMinimalListResponse` | Typed full target rows with JSON-valued plan/usage/effective-rights fields; minimal rows carry only `name`, `state`, `sharing`, `remaining_jobs`, `connected` | Extra keys ignored for newer gateway fields; full `TargetItem` remains without `connected`/`remaining_jobs`; minimal existing target objects remain valid; nested agent entries require `agent` and `model` strings | `test_schemas_records.py::test_typed_responses_and_unknown_key_tolerance`, `test_minimal_target_response_contract`, `test_response_fixtures_from_mcp_and_gateway_tests_validate`; `tests/test_gateway.py::test_gateway_list_targets_detail_minimal_field_derivation` |
| Job views | `GET /v1/jobs`, `/v1/jobs/{job_id}`, `/jobs/{job_id}/logs` and job control responses | Hand-built `_public_job` payloads | `schemas.responses.JobView`, `JobListItem`, `JobListResponse`, `JobReadinessView`, `JobResourcesView`, `JobWorkspaceView` | Typed job view with optional fields and readiness/resource/workspace submodels | Only `job_id` and `state` required so minimal test and client job objects stay valid; extra keys ignored; timestamp fields accept int or float | `test_schemas_records.py::test_typed_responses_and_unknown_key_tolerance`, `test_response_fixtures_from_mcp_and_gateway_tests_validate` |
| PTY session views | `POST /v1/sessions`, session get/list/read responses | Hand-built session payloads in `sessions.py` | `schemas.responses.SessionView`, `SessionReadView` | Typed session state with foreground completion fields and read output fields | Extra keys ignored; optional fields default to null; `text` is populated only when `clean=true` on read | `test_schemas_records.py::test_session_views_accept_foreground_completion_fields` |
| File stat/list views | `/v1/files/stat`, `/v1/files/list` responses | Hand-built sanitized entries in `files.py` and gateway handlers | `schemas.responses.FileStatEntry`, `FileListEntry`, `FileListResponse` | Typed path, type, size, mode, uid/gid/mtime and list entry rows | Extra keys ignored; optional fields default to null; empty entry list accepted | `test_schemas_records.py::test_slurm_inspect_rows_and_file_entries`, `test_typed_responses_and_unknown_key_tolerance` |
| Slurm inspection rows and pages | Helper JSON parsed by `slurm_inspect.py`, projected cleanup and pagination payloads | Existing bounded projection and cleanup in `slurm_inspect.py` and `slurm_cli.py` | `schemas.responses.SinfoPartitionRow`, `SinfoNodeShapeRow`, `GpuEntry`, `SqueueJobRow`, `SacctJobRow`, `SacctmgrAssociationRow`, `SlurmDiagnoseRow`, `SlurmInspectPage`, `parse_response` | Typed row/page models; rows list remains JSON objects for generic page consumers | Extra keys ignored; nullable fields carry prior nullability; page flags and cursor fields modelled; malformed remote payloads raise `BoundaryError` with dotted paths | `test_schemas_records.py::test_slurm_inspect_rows_and_file_entries`, `test_malformed_remote_payload_rejected_with_dotted_paths`; `tests/test_slurm_inspect_v2.py` |
| Remote helper payload boundary | Stdout/JSON from remote `computemcp-slurm-ops.py`, mux framing and relay payloads | Hand-written bounded JSON decoders (`bundle._decode_manifest_json`, `_parse_manifest_mapping`, `_remote_json_body`, `_parse_remote_mapping`; mux framing in `mux.py`) with duplicate-key, non-finite, trailing-content, size and request-id checks | Not migrated to Pydantic; static typing covers `JobTransport`, `TransportCapabilityFlags` and `MuxTransportContract` in `contracts.py` | `RemoteResult` / `CapabilitySet` / `BundleManifest` dataclasses and `Multipart`/mux frames | Leading shell startup lines tolerated and trailing content rejected; malformed output fails closed as `malformed_response`; helper protocol 3 minimum and capability flags remain data-driven | `tests/test_contracts.py::test_transport_capability_flags_match_capability_set`; `tests/test_slurm_transport.py`, `tests/test_mux_protocol.py`, `tests/test_relay.py` |

## Persisted records and sidecars

`schemas.records` mirrors the persisted `job.json` wire format and sidecars.
The production reader in `jobs.py` still uses `JobRecord.from_dict` and the
hand-written sidecar loads; the models validate repository fixtures and the
exact dump key set, and wiring them into `jobs.py` is listed under
[Remaining work](#remaining-work).

| Entry point | Input source | Current validation | Chosen model / parser | Internal typed representation | Compatibility considerations | Tests |
| --- | --- | --- | --- | --- | --- | --- |
| `job.json` record envelope | Persisted JSON object, version 2 with `schema_version` 3, 4, 5 or 6 | Existing `jobs.JobRecord.from_dict`; `schemas.records.load_record_model` / `load_envelope` dispatch on integer schema version and reject schemas 1/2 and unknown versions | `schemas.records.JobRecordV3`, `JobRecordV4`, `JobRecordV5`, `JobRecordModel`, `ResourcePayload`, `load_record_model`, `load_envelope`, `dump_record_model` | Discriminated union root with typed identity, state, resources, frozen deployment identity, preset provenance and headless/workspace fields; JSON-valued legacy fields preserved | Unknown keys ignored for rolling upgrade; historical coercions preserved (`str` identity fields, `int` generation, `float` timestamps, `bool` charged/shared, falsy mapping as `{}`, argv tuple semantics, run fields, non-bool timestamp preservation); schema 3 rejects preset provenance, schema 4 requires complete preset provenance, schema 5 requires schema for headless/workspace fields; dump emits exact historical key set including ISO computed fields | `test_schemas_records.py::test_job_record_versions_round_trip_exact_keys`, `test_load_envelope_decodes_bytes_and_str`, `test_v4_preset_provenance_is_preserved`, `test_v5_execution_fields_are_preserved`, `test_unsupported_schema_versions_are_explicit`, `test_preserved_coercions_and_defaults_from_minimal_document`, `test_previously_accepted_odd_values_remain_accepted_and_preserved`, `test_persisted_record_fixtures_from_jobs_tests_validate` |
| `submission.json` sidecar | Persisted JSON object | Existing defensive `load_submission`; `load_submission_model` validates top-level object only | `schemas.records.SubmissionSidecar`, `load_submission_model` | Known fields carried as JSON values with defaults null; extra keys ignored | Historically any decoded object with known fields interpreted defensively; odd scalars preserved; non-mapping rejected with dotted boundary issue | `test_schemas_records.py::test_sidecar_models_valid_specimens`, `test_sidecar_models_reject_non_mapping_specimens`, `test_sidecar_models_keep_accepting_odd_scalars`, `test_sidecar_fixtures_from_repository_tests_validate` |
| `scheduler.json` sidecar | Persisted JSON object | Existing `load_scheduler`; `load_scheduler_model` validates top-level object | `schemas.records.SchedulerSidecar`, `load_scheduler_model` | Scheduler id, cluster, state, binding and conflict fields as JSON values | Same forward-compatible object-only contract; unknown keys ignored; non-boolean/odd scalars preserved | `test_schemas_records.py::test_sidecar_models_valid_specimens`, `test_sidecar_models_reject_non_mapping_specimens` |
| `ready.json` sidecar | Persisted JSON object | Existing `load_ready`; `load_ready_model` validates top-level object | `schemas.records.ReadySidecar`, `load_ready_model` | Node, endpoint, relay endpoint, generation, scheduler id and published timestamp as JSON values | Same forward-compatible object-only contract; generation accepts odd values as before | `test_schemas_records.py::test_sidecar_models_valid_specimens`, `test_sidecar_models_keep_accepting_odd_scalars` |
| `relay.json` sidecar | Persisted JSON object | Existing `load_relay`; `load_relay_model` validates top-level object | `schemas.records.RelaySidecar`, `load_relay_model` | Endpoint, host, port, pid, generation and updated timestamp as JSON values | Same forward-compatible object-only contract | `test_schemas_records.py::test_sidecar_models_valid_specimens`, `test_sidecar_fixtures_from_repository_tests_validate` |
| `terminal.json` sidecar | Persisted JSON object | Existing `load_terminal`; `load_terminal_model` validates top-level object | `schemas.records.TerminalSidecar`, `load_terminal_model` | Terminal state, reason, scheduler evidence, operator release and supersession fields as JSON values | Same forward-compatible object-only contract; late-ack, conflict, operator release and superseded evidence keys preserved | `test_schemas_records.py::test_sidecar_models_valid_specimens`, `test_sidecar_models_reject_non_mapping_specimens` |
| Data request/resource/grant records and activation evidence | Persisted JSON under `<state-root>/data/` (`requests/`, `resources/`, `grants/`, `activation/`, `tx/`, `identities.json`) | `DataAccessService` strict versioned models (`schemas/data.py`, `schema_version = 1`), exclusive `flock`, atomic temp+fsync+replace, recoverable transaction journal replay; corrupt files quarantined and reported `state_corrupt`; `gateway_data.py` projects permitted selectors and `data_activation.py` coordinates one-use decisions | `DataRequestRecord`, `DataResourceRecord`, `DataGrantRecord`, `DataActivationRequest`, `DataActivationDecision`, `DataMountPlan`, `DataMountSpec`, `AudienceGrantEvidence`, `_IdentityRegistry`/`_Tombstone` | Closed `extra="forbid"` frozen records with validated IDs/paths/timestamps; request states `pending`/`approved`/`denied`/`cancelled`, grant states `active`/`revoked`, states enforced by model validators; identity generations revoke on removal with tombstones; no corrupt record ever permits access | `tests/test_data_access.py::test_handle_normalization_and_record_roundtrip`, `test_request_lifecycle_idempotency_and_conflicts`, `test_concurrent_approve_deny_cancel_single_winner`, `test_restart_reload_and_revocation`, `test_client_removal_tombstone_name_reuse_and_token_rotation`, `test_corruption_is_fail_closed`, `test_crash_journal_replay_on_restart`, `test_activation_request_decision_one_use_expiry_and_replay`; `tests/test_data_plan.py::test_job_record_v6_round_trip_and_old_schema_compatibility` |
| `job.json` schema 6 data fields | Persisted job records (`jobs/<job_id>/job.json`) | `jobs.JobRecord` and `schemas.records.JobRecordV6` validate frozen data selection/ledger fields; old schemas load with empty data | `JobRecordV6`, `_validate_data_fields` | `data_handles`, `data_mounts`, `data_audience`, `data_audience_grants`, `data_plan_digest`, `data_attached_clients`, `data_activated_at`; sorted handles/mounts matching handles; audience grant evidence sorted unique by handle/client; digest format; ledger sorted unique | Schema 6 only when data fields/attach ledger are present; schema 3/4/5 remain readable with empty data; old readers reject schema 6; shared reuse compares normalized handles/digest and attach ledger | `tests/test_data_plan.py::test_job_record_v6_round_trip_and_old_schema_compatibility`, `test_record_validation_rejects_inconsistent_data_fields`, `test_shared_data_selection_matching_and_attach_ledger`, `test_submission_idempotency_compares_handles_and_plan_digest` |
| Draft index and revision records | Per-principal JSON index and revision JSON files under draft state root | Hand-written `_load_index` / `load` / `save` validation in `slurm_draft.py` with corrupt index handling and prune rules | No Pydantic model yet; existing draft store parser | Existing draft record mappings and revision objects | Advisory index reconciles untracked valid records; corrupt records fail closed where required; no schema change when adding model later | Existing `tests/test_slurm_draft.py`, `tests/test_slurm_draft_v2.py`, `tests/test_slurm_draft_edge_cases.py` |
| Draft attempt ledger and pool rate state | `.attempts.json` ledger and job-store rate/event JSON | Hand-written `load_attempts` in `slurm_draft.py` (corrupt attempts raise `rate_state_unavailable`) and job-store `_load_state`/`_load_events` in `jobs.py` | No Pydantic model yet; existing bounded map/list validators | Existing ledger dicts and event lists with clock-step clamping and bounded buckets | Corrupt attempts fail closed with `rate_state_unavailable`; future events clamp after clock step-back; rate decisions bind locked policy snapshot | Existing `tests/test_quota_concurrency.py`, `tests/test_quota_config.py`, `tests/test_slurm_draft_v2.py` |

## Backend contracts

Contracts in `src/compute_mcp/contracts.py` are static `typing.Protocol` and
`TypedDict` contracts. Conformance is proved by static assignment in
`tests/test_contracts.py` (`_assert_gateway_scheduler`, `_assert_gateway_token_lookup`,
`_assert_gateway_record_identity`, `_assert_slurm_ops_transport`,
`_assert_mux_multiplexer`, `_assert_ssh_backend`), not by runtime `isinstance`
checks. Protocols are marked `runtime_checkable` for cheap smoke checks only.
The boundary and contracts modules define no NewTypes; `slurm_policy.PolicyRevision`
is an existing identifier NewType that stays.

| Entry point | Input source | Current validation | Chosen model / parser | Internal typed representation | Compatibility considerations | Tests |
| --- | --- | --- | --- | --- | --- | --- |
| SSH executor | asyncssh connection, command, cwd, timeout, env, stdin, PTY sizes, SFTP requests | Existing method-level checks in `SSHBackend` (`src/compute_mcp/ssh_backend.py:1439`) | `contracts.RemoteExecutor` Protocol (narrow run/session/SFTP surface) and `SshAliasConfig` TypedDict | asyncssh connection/process/SFTP types; `SshAliasConfig` resolver dict keys | Deliberately narrow; pooling, generation fencing, routing and lifecycle methods stay outside the contract; conformance is static | `tests/test_contracts.py::test_static_conformance_helpers_are_present`, `test_ssh_alias_config_keys_and_proxy_jump_location`; `tests/test_ssh_backend.py`, `tests/test_tunnel.py` |
| Scheduler | Job record, scheduler observations, tokens | Existing async adapter and job manager checks | `contracts.SchedulerContract`, optional `TokenLookupScheduler` and `RecordIdentityScheduler`; `SchedulerObservationData` TypedDict | `JobRecord`, `SchedulerObservation` or normalized observation mapping | `find_by_token` is optional capability detected dynamically; `accepts_record_identity` is a separate capability marker; scheduler observation keys are exactly `state`, `status`, `code` | `tests/test_contracts.py::test_static_conformance_helpers_are_present`, `test_scheduler_protocol_surface_and_observation_keys`; `tests/test_jobs.py`, `tests/test_jobs_v2.py` |
| Slurm helper transport modes | Direct helper invocation, injected shared session or v3 mux; typed operation requests | Existing capability and protocol gates in `bundle.py` plus per-operation validation | `contracts.JobTransport` Protocol and `TransportCapabilityFlags` TypedDict | `SlurmOpsTransport` / `TransportClient` over `InspectRequest`, `TestOnlyRequest`, `LifecycleRequest`, plans and `RemoteResult` | One method surface for all three modes; capability differences are data flags (`environment_support`, `job_name_binding_v1`, `stdout_stderr_separated`, `test_only_estimate`, `build_manifest_v2`, `headless_jobs_v1`, `target_workspace_v1`, `data_mounts_v1`) that fail closed with explicit capability or protocol errors; no method-set branching. Typed `DATA_PROBE` (route-node directory probe, no shell) and `DATA_ACTIVATE` (bounded one-use decision file write) are validated typed requests/records in `bundle.py` and mux/ops helpers; data payloads are sent only after `data_mounts_v1` negotiation | `tests/test_contracts.py::test_static_conformance_helpers_are_present`, `test_transport_capability_flags_match_capability_set`; `tests/test_slurm_transport.py`, `tests/test_bundle_v2.py` |
| Mux transport | One authenticated outer route connection carrying mux frames | Existing mux handshake, protocol 3 minimum, framing and stream reset checks | `contracts.MuxTransportContract` Protocol | `Multiplexer` (`src/compute_mcp/mux.py:536`) with negotiated version/capabilities and `typed_request` | Mux contract kept separate from `JobTransport` so direct/session transports do not expose mux negotiation; older protocol peers fail closed; no fallback relay | `tests/test_contracts.py::test_static_conformance_helpers_are_present`; `tests/test_mux_protocol.py`, `tests/test_mux_helper.py`, `tests/test_mux_maxsessions_bootstrap.py` |
| Container runtimes | Runtime name plus container config | Existing `ContainerConfig` validation (`src/compute_mcp/config.py:737`) and shell helper behavior | `contracts.container_runtime_capabilities`, `ContainerRuntimeCapabilities` TypedDict | Runtime capability mapping: root modes, root flag, build locations, GPU args, CPU/memory flags, concrete port requirement, publish flag | Apptainer supports fakeroot and clean with `--fakeroot`, `--nv`, `/dev/kfd` bind and `/dev/dri` bind; Docker supports fakeroot only, `--gpus all`, device flags, `--cpus`, `--memory`, concrete port with `--publish`; Podman matches Docker except for NVIDIA through CDI and no AMD/Intel; clean mode is login-only in layout helpers and shell; unsupported runtime rejected | `tests/test_contracts.py::test_container_runtime_capabilities_match_config_and_shell`; `tests/test_config.py`, `tests/test_runtime_safety.py`, `tests/test_docker_device_args_offline.py` |
| SSH alias resolution | SSH config aliases and `TransportConfig` | Existing resolver checks in `tunnel._resolve_route` (`tunnel.py:488`) | `contracts.SshAliasConfig` TypedDict | Resolver result keys: alias, hostname, user, port, identityfiles, pubkey, jumps, agent_path, identities_only | `proxy_jump` is a `TransportConfig` input consumed separately, not a resolver result key; jumps recurse with same shape | `tests/test_contracts.py::test_ssh_alias_config_keys_and_proxy_jump_location`; `tests/test_tunnel.py`, `tests/test_ssh_agent.py` |

## How validation errors are mapped and redacted

`schemas.base.field_issues` converts a Pydantic `ValidationError` into at most
`MAX_ISSUES` (50) `FieldIssue` entries with dotted locations and no submitted
input: it calls `errors(include_url=False, include_input=False,
include_context=False)`, joins location parts with `.`, and replaces Pydantic's
`union_tag_invalid` message with the static text `Input is not one of the
allowed variants` because that default message embeds the supplied tag.
`to_issue` caps each `loc` at `MAX_LOC_LENGTH` (200) characters and each `msg`
at `MAX_MSG_LENGTH` (500) characters, and replaces any message that contains
the supplied value or its `repr` with `Input value is not accepted`. Project
validators in the schema package raise static messages and never interpolate
user values.

MCP tools map `BoundaryError` through `_boundary_tool_error`
(`mcp_server.py:216`) to `GatewayToolError("invalid_request", ...)` with only
field location and message text, no submitted values, and a 500-character cap
(497 characters plus `...`). The tool raises before any gateway call.

Gateway routes map `BoundaryError` through
`validation.parse_gateway_request` and `boundary_to_policy_error`
(`validation.py:41`, `:92`). `boundary_error_message` joins at most 8 issues as
`loc: msg [type]` plus a `+N more issue(s)` suffix, truncates each rendered
part (`loc`, `msg` and `type`) at 256 characters, and caps the complete gateway
error message at 1000 characters; `gateway_error_payload` returns the existing
flat body `{"code": "invalid_request", "message": ...}` with the middleware
adding `correlation_id` and HTTP 400, exactly like an existing
`PolicyError("invalid_request", ...)`. No new envelope or field is introduced,
and submitted values are never echoed. Authentication still runs first, so an
unauthenticated invalid request returns 401.

Persisted record and response validation raises `BoundaryError` with dotted
locations; unsupported record schema versions produce static messages naming
readable versions 3, 4, 5 and 6 and never echo arbitrary payloads. See
[docs/typing.md](typing.md#validation-errors-and-redaction) for the contributor
rules.

## Remaining work

- Unwired gateway routes: the connect/open/refresh/shared/sbatch/preview group
  has dual managed and legacy branches with different accepted unknown-key
  sets; draft create, sbatch-test, enrollment create and approve preserve
  existing validators and pre-body ordering; stop, job cancel, detach, reload
  and enrollment deny parse no body today and have empty models unused; draft
  export/installer preview/apply still use hand-written field checks. Wire
  each route only with a compatibility test that captures its current accepted
  payloads.
- TOML configuration migration: `config.py` `load_config` and `_parse_config_v2`
  remain the authoritative file-config parser with dataclass representations.
  Moving TOML file validation into Pydantic models is not started; keep
  `schemas.settings` limited to text env/CLI layers until a file migration is
  designed and fixture-tested.
- MCP SDK double pass: `mcp` 2.4.0 builds a per-parameter signature argument
  model (lax, extra-ignore) before the handler. The handler-side closed model
  is authoritative and validates once; the wire schema is generated from the
  model. If the SDK exposes a closed argument-model hook, replace the
  per-handler parse with it and keep the single-validation test.
- Legacy strict-typing gap: measured baseline at the base commit in Pyright
  `basic` mode over `src`, `scripts`, `tests` and `tests_live` was 173 files
  and 3241 errors (`reportArgumentType` 1822, `reportOptionalMemberAccess`
  677, `reportAttributeAccessIssue` 341, `reportOptionalSubscript` 108,
  `reportIndexIssue` 92). No legacy runtime module is in the strict scope:
  `src/compute_mcp/__init__.py`, `allocation.py`, `auth.py`, `bundle.py`,
  `config.py`, `control.py`, `enrollment.py`, `factor.py`, `files.py`,
  `gateway.py`, `handshake.py`, `jobs.py`, `mcp_server.py`, `mux.py`,
  `presets.py`, `sessions.py`, `setup.py`, `slurm_cli.py`, `slurm_draft.py`,
  `slurm_inspect.py`, `slurm_policy.py`, `ssh_auth.py`, `ssh_backend.py`,
  `tar_stream.py`, `tunnel.py`, plus all existing tests, fakes, `scripts/` and
  `tests_live/`; 123 files carry diagnostics in the baseline run. Top files by
  error count: `tests/test_setup.py` 440, `src/compute_mcp/bundle.py` 202,
  `tests/test_jobs_recovery.py` 184, `tests/test_config_v2.py` 141,
  `src/compute_mcp/slurm_policy.py` 127, `tests/test_ssh_backend.py` 106,
  `tests/test_config.py` 100, `tests/test_slurm_policy_v2.py` 95,
  `tests/test_jobs_v2.py` 84, `tests/test_gateway_reconciliation.py` 80,
  `tests/test_jobs_hardening.py` 80 and `tests/test_tunnel.py` 76.
- Container bundle Python is untyped: `computemcp-slurm-ops.py`,
  `computemcp-mux.py` and `computemcp-relay.py` in
  `src/compute_mcp/bundles/computemcp-slurm/` carry no annotations and are
  executed on remote hosts, so they stay outside Pyright and rely on shell and
  helper tests (`tests/test_slurm_helper.py`, `tests/test_mux_helper.py`,
  `tests/test_relay.py`). The shell helpers have no static typing at all.
- No runtime protocol membership checks: backend conformance for
  `RemoteExecutor`, `SchedulerContract`, `JobTransport` and
  `MuxTransportContract` is static type-checking plus lightweight smoke tests;
  no runtime `isinstance` gate enforces method signatures or async-ness. Capability
  and protocol gates are data checks, and a swapped backend must still be
  verified by type-checking and its tests.
- Runtime wiring of `schemas.records`, `schemas.responses` and
  `schemas.settings`: the models and parsers are tested against repository
  fixtures and real component behavior, while `jobs.py`, `mcp_server.py`,
  `slurm_cli.py` and component entry points still use their existing readers
  and parsers. Runtime env readers in `config.py`, `gateway.py`,
  `mcp_server.py`, `control.py`, `handshake.py`, `slurm_cli.py` and `setup.py`
  still read `os.environ` directly, so the settings rows are marked parser
  ready, runtime wiring pending. Switch call sites one at a time with fixture
  parity tests.

## Measured overhead

Measured with `scripts/bench_boundary_validation.py` in the implementation venv
on CPython 3.12.3, pydantic 2.14.4, Linux x86_64, 14 CPUs. Timing uses
`timeit.repeat` with 5 runs x iterations and `time.perf_counter` after one
warm-up; median and mean were reported, and iterations auto-scale by payload
size (small 2000, job_start 500, record 300, slurm page 300, squeue 100).

| Path | Payload bytes | Iterations | Median us/call | Model / function |
| --- | --- | --- | --- | --- |
| `exec_request_small` | 55 | 2000 | 1.46 | `parse_closed(mcp.ExecRequest)` |
| `targets_request_minimal` | 2 | 2000 | 0.48 | `parse_closed(mcp.TargetsRequest)` |
| `status_request_minimal` | 20 | 2000 | 0.78 | `parse_closed(mcp.StatusRequest)` |
| `exec_request_invalid` (error path: `bogus_field:extra_forbidden`; timeout `-1.0` is accepted as finite) | 80 | 1000 | 4.82 | `parse_closed(mcp.ExecRequest)` error path |
| `job_start_request_rich` (private headless job, `PreservedOverrides`, argv, 18-entry env) | 1317 | 500 | 5.74 | `parse_closed(mcp.JobStartRequest)` |
| `job_record_v5` | 4130 | 300 | 37.69 | `load_record_model(JobRecordV5)` |
| `slurm_inspect_page_50rows` (rows are `list[JsonObject]`, so rows are not individually validated here) | 19928 | 300 | 99.19 | `parse_response(SlurmInspectPage)` |
| `squeue_job_row_50x` (50 individual row parses per call) | 19601 | 100 | 103.11 | `parse_response(SqueueJobRow)` x50 |
| `gateway_settings_text` | 257 | 2000 | 1.40 | `parse_gateway_settings(GatewaySettings)` |
| `baseline_old_exec_body` (proxy: inline reproduction of the pre-change hand-written `dict.get`/`int(timeout)` coercion) | 55 | 2000 | 0.27 | baseline proxy, not the same code |
| `baseline_json_loads_record` (proxy: `json.loads` of the same record payload, no validation) | 4130 | 2000 | 10.51 | baseline proxy |
| `stream_polling_per_request` (per-request validation budget for polling; async streaming/polling loops were not executed in the benchmark) | 64 | 1000 | 1.28 | `parse_closed(mcp.JobWaitRequest)` |

These are in-process validation microbenchmarks; no end-to-end gateway/MCP or
network throughput is implied. Baseline rows are labelled proxy comparisons.
Streaming and polling are measured as per-request boundary parse cost only.
Validation adds roughly 1 to 6 us for small and medium requests and tens to
about 100 us for multi-KB pages, remaining far below any SSH or job round trip;
the old exec body coercion proxy is about 5x cheaper but did not validate types
or reject unknown fields.

## Baseline and post-change verification summary

Base commit checked: `79493df5` (`origin/main` at task start). Local baseline
used a clean clone of the base commit, Python 3.12.3 venv,
`pip install -e ".[test]"`, pytest 9.2.0 and pytest-asyncio 1.5.0.

- Default container `PATH`: 6 failed, 3972 passed, 3 skipped, 136 errors in
  794 s. The 136 errors are environmental: the container ships real Slurm tools
  in `/usr/bin` and `tests/test_provision_shell.py:645` fails the fixture with
  `direct PATH carries 'sbatch' at /usr/bin: the test environment is not hermetic`.
- Slurm-free `PATH` (`/tmp/noslurm-bin` symlink dir excluding `sbatch` and
  `srun`, plus the local bin dirs): 2 failed, 4112 passed, 3 skipped in 929 s.
- The 2 remaining failures are pre-existing on the base commit and reproduce
  with both `PATH` variants:
  `tests/e2e/test_wheel_install_smoke.py::test_t04_clean_venv_install_built_wheel_entry_points_help_packaged_helpers_revision`
  (`pip wheel` in a clean venv fails with `ModuleNotFoundError: setuptools`,
  environment) and
  `tests/test_slurm_helper.py::test_test_only_missing_sbatch_is_unavailable_without_fallback`
  (asserts `unavailable`, gets `rejected`).
- Pyright baseline probe on the base commit: pyright 1.1.414,
  `typeCheckingMode basic`, include `src` + `scripts` + `tests` + `tests_live`,
  `reportMissingImports`/`reportMissingTypeStubs` disabled: 173 files, 3241
  errors (`reportArgumentType` 1822, `reportOptionalMemberAccess` 677,
  `reportAttributeAccessIssue` 341, `reportOptionalSubscript` 108,
  `reportIndexIssue` 92, and others), 123 files with diagnostics. Top files:
  `tests/test_setup.py` 440, `src/compute_mcp/bundle.py` 202,
  `tests/test_jobs_recovery.py` 184, `tests/test_config_v2.py` 141,
  `src/compute_mcp/slurm_policy.py` 127, `tests/test_ssh_backend.py` 106,
  `tests/test_config.py` 100, `tests/test_slurm_policy_v2.py` 95,
  `tests/test_jobs_v2.py` 84, `tests/test_gateway_reconciliation.py` 80,
  `tests/test_jobs_hardening.py` 80 and `tests/test_tunnel.py` 76.
- Strict scope on the branch: 16 files analyzed (the schemas package including
  `__init__.py`, `contracts.py`, `validation.py` and seven boundary test
  files), 0 errors, 0 warnings. Verified both in the local venv and on the
  compute target `hal` (fresh clone of the branch, Python 3.12.3 venv,
  `pip install -e ".[test,typecheck]"`). Pyright resolves installed packages
  from the active Python environment, so run it inside the venv
  (`python -m pyright` after activating the venv); on `hal` it additionally
  worked with `--pythonpath <venv>/bin/python`.
- CI runs the `typecheck` job (Python 3.12, `python -m pyright`) and the
  `boundary-tests` job (Python 3.11, 3.12 and 3.14) over the seven boundary
  test modules.
- The base-commit baseline results (2 failed tests, 3241 pyright errors) are
  recorded so a reviewer can separate pre-existing failures from regressions.
- Post-change full suite on branch `issue-1/pydantic-pyright` in a local clean
  venv (Python 3.12.3, pydantic 2.14.4, pytest 9.2.0, Slurm-free `PATH`): 2
  failed, 4212 passed, 3 skipped in 903.68 s. The 2 failures are exactly the
  two pre-existing base-commit failures
  (`tests/e2e/test_wheel_install_smoke.py::test_t04_clean_venv_install_built_wheel_entry_points_help_packaged_helpers_revision`
  and
  `tests/test_slurm_helper.py::test_test_only_missing_sbatch_is_unavailable_without_fallback`),
  so no regression; the passed count rises from 4112 to 4212 (100 new tests).
- Same suite on the compute target `hal` (fresh clone of the branch uploaded as
  a tarball, Python 3.12.3 venv, `pip install -e ".[test,typecheck]"`, no Slurm
  tools in `PATH`): 4215 passed, 2 skipped, 0 failed in 711.18 s. Neither of
  the two local pre-existing failures reproduces there.
- No new failures were introduced on either host; the two local failures are
  unchanged from the base commit.
