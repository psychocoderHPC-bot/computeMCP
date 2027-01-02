# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Startup activation coordinator for data-mounted managed Slurm jobs.

Slurm jobs may wait a long time before a compute node starts the container.
For jobs with a nonempty frozen data selection the compute-node helper
publishes a bounded activation request; this coordinator observes that request
through the existing authenticated route, rechecks the durable grants and the
shared audience atomically with the persisted one-use decision, and sends the
typed ``DATA_ACTIVATE`` helper decision.  Jobs without a data selection are
never touched.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import inspect
import time
import uuid
from typing import Any

from . import gateway_data as gd
from . import jobs as jobcore
from .bundle import DataActivateRequest, DataProbeRequest, LifecycleRequest
from .data_access import ACTIVATION_WINDOW_SECONDS, DataAccessError
from .schemas.data import DataActivationRequest

ACTIVATION_DECISION_GRACE_SECONDS = 5.0


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


class DataActivationCoordinator:
    """Background, restart-safe activation decision loop."""

    def __init__(self, gateway: Any, *, interval: float = 2.0) -> None:
        self.gateway = gateway
        self.interval = max(0.05, float(interval))
        self._task: asyncio.Task | None = None
        self._stopping = False
        self._sent_decisions: dict[str, tuple[str, bool]] = {}

    # -- lifecycle ---------------------------------------------------------

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stopping = False
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stopping = True
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _loop(self) -> None:
        try:
            while not self._stopping:
                with contextlib.suppress(Exception):
                    await self.process_data_activations_once()
                try:
                    await asyncio.sleep(self.interval)
                except asyncio.CancelledError:
                    raise
        except asyncio.CancelledError:
            raise

    # -- helpers -----------------------------------------------------------

    def _route_live(self, target_name: str, target: Any) -> bool:
        runtime = self.gateway.runtimes.get(target_name)
        if runtime is None:
            return False
        try:
            return bool(self.gateway._target_connected_live(target, runtime))
        except Exception:  # noqa: BLE001
            return False

    def _activation_timeout(self, record: Any) -> float:
        raw = None
        settings = getattr(record, "settings", None)
        if isinstance(settings, dict):
            raw = settings.get("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT")
        timeout = float(gd.DEFAULT_DATA_ACTIVATION_TIMEOUT)
        if isinstance(raw, str) and raw.isdigit():
            timeout = float(int(raw))
        # Keep each coordinator transport call bounded and short enough to
        # retry within the helper's poll deadline.
        return max(1.0, min(30.0, timeout))

    async def _observe_request(
        self, target: Any, record: Any
    ) -> dict[str, Any] | None:
        transport = self.gateway._slurm_transport()
        request_id = "observe-data-" + uuid.uuid4().hex
        timeout = self._activation_timeout(record)
        observe = getattr(transport, "observe_job", None)
        if callable(observe):
            outcome = await _maybe_await(
                observe(
                    target,
                    request_id=request_id,
                    managed_job_id=record.job_id,
                    scheduler_id=record.slurm_job_id,
                    plan_digest=record.plan_digest,
                    partition=record.partition,
                    cluster=record.cluster,
                    settings_path=record.settings_path,
                    include_data_activation=True,
                    timeout=timeout,
                )
            )
        else:
            lifecycle = getattr(transport, "lifecycle", None)
            if not callable(lifecycle):
                return None
            outcome = await _maybe_await(
                lifecycle(
                    target,
                    LifecycleRequest(
                        request_id=request_id,
                        op="OBSERVE",
                        plan_digest=record.plan_digest,
                        managed_job_id=record.job_id,
                        scheduler_id=record.slurm_job_id,
                        partition=record.partition,
                        cluster=record.cluster,
                        settings_path=record.settings_path,
                        include_data_activation=True,
                    ),
                    timeout=timeout,
                )
            )
        if str(getattr(outcome, "status", "") or "") != "ok":
            return None
        records = getattr(outcome, "records", ()) or ()
        if not records or not isinstance(records[0], dict):
            return None
        raw = records[0].get("data_activation_request")
        return raw if isinstance(raw, dict) else None

    def _request_matches_record(
        self, record: Any, req: DataActivationRequest
    ) -> bool:
        if req.job_id != record.job_id:
            return False
        # The deployment generation is frozen with the job settings at submit
        # and carried by the container request.  record.generation is the live
        # connection-fencing generation and advances on every READY transition,
        # so only use it as a fallback for records without frozen settings.
        expected_generation = int(record.generation)
        settings = getattr(record, "settings", None)
        if isinstance(settings, dict):
            raw_gen = settings.get("COMPUTEMCP_DEPLOYMENT_GENERATION")
            if raw_gen is not None:
                try:
                    expected_generation = int(str(raw_gen).strip())
                except (TypeError, ValueError):
                    return False
        if req.deployment_generation != expected_generation:
            return False
        if req.plan_digest != record.data_plan_digest:
            return False
        if tuple(req.handles) != tuple(record.data_handles):
            return False
        if req.target != record.target:
            return False
        if bool(req.shared) != (record.kind == "shared"):
            return False
        return True

    async def _send_decision(
        self,
        target: Any,
        record: Any,
        decision: Any,
    ) -> tuple[bool, str]:
        transport = self.gateway._slurm_transport()
        activate = getattr(transport, "data_activate", None)
        if not callable(activate):
            return False, "data_capability_missing"
        request = DataActivateRequest(
            request_id="activate-" + uuid.uuid4().hex,
            job_id=decision.job_id,
            deployment_generation=int(decision.deployment_generation),
            nonce=decision.nonce,
            plan_digest=decision.plan_digest,
            allowed=bool(decision.allowed),
            reason_code=decision.reason_code,
            issued_at=float(decision.issued_at),
            expires_at=float(decision.expires_at),
            settings_path=record.settings_path or "",
        )
        timeout = self._activation_timeout(record)
        try:
            outcome = await _maybe_await(
                activate(target, request, timeout=timeout)
            )
        except asyncio.TimeoutError:
            return False, "timeout"
        except Exception as exc:  # noqa: BLE001
            return False, type(exc).__name__
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        if status == "ok":
            return True, "ok"
        return False, code or status or "failed"

    def _mark_activated(self, record: Any, issued_at: float) -> Any:
        manager = self.gateway._ensure_jobs()
        store = manager.store

        def mutate(current: Any) -> Any | None:
            if current.state in (jobcore.STOPPING, jobcore.TERMINAL):
                return None
            # A Slurm requeue starts a fresh allocation attempt; replace the
            # previous attempt timestamp when the new decision is accepted.
            return dataclasses.replace(
                current, data_activated_at=float(issued_at)
            )

        update = store.mutate_record(
            record.job_id,
            expected_revision=None,
            mutate=mutate,
            now=time.time(),
        )
        return update.record

    def _clear_activation_for_new_attempt(
        self,
        record: Any,
        nonce: str,
        previous: Any,
    ) -> None:
        marker = getattr(record, "data_activated_at", None)
        if marker is None:
            return
        if (
            previous is not None
            and previous.nonce == nonce
            and float(marker) == float(previous.issued_at)
        ):
            return
        manager = self.gateway._ensure_jobs()
        store = manager.store

        def mutate(current: Any) -> Any | None:
            if current.state in (jobcore.STOPPING, jobcore.TERMINAL):
                return None
            current_marker = getattr(current, "data_activated_at", None)
            if current_marker is None:
                return None
            if float(current_marker) != float(marker):
                return None
            return dataclasses.replace(current, data_activated_at=None)

        store.mutate_record(
            record.job_id,
            expected_revision=None,
            mutate=mutate,
            now=time.time(),
        )

    async def _probe_sources(
        self,
        target: Any,
        record: Any,
        *,
        allow_create: bool = False,
        pre_create: Any = None,
    ) -> tuple[str | None, list[tuple[str, dict[str, Any]]]]:
        results: list[tuple[str, dict[str, Any]]] = []
        for item in getattr(record, "data_mounts", ()) or ():
            if not isinstance(item, dict):
                return "data_source_changed", []
            native_path = item.get("native_path")
            if not isinstance(native_path, str):
                return "data_source_changed", []
            access = item.get("access")
            if access not in ("ro", "rw"):
                return "data_source_changed", []
            handle = item.get("handle")
            try:
                outcome = await gd.verify_grant_source(
                    self.gateway,
                    record.target,
                    native_path,
                    handle=handle if isinstance(handle, str) else None,
                    access=access,
                    allow_create=bool(allow_create) and access == "rw",
                    persist=False,
                    actor="gateway",
                    timeout=self._activation_timeout(record),
                    job_id=record.job_id,
                    pre_create=pre_create,
                )
            except Exception:  # noqa: BLE001 - transient transport failure
                return None, []
            exc = outcome.get("error")
            if exc is not None:
                if exc.code == "route_required" or exc.transient:
                    return None, []
                if exc.code in (
                    "data_source_missing",
                    "data_source_not_directory",
                    "data_source_changed",
                    "data_source_unavailable",
                    "data_source_protected",
                    "data_source_invalid",
                    "data_capability_missing",
                    "data_grant_revoked",
                    "shared_data_access_conflict",
                    "data_access_denied",
                    "data_not_found",
                ):
                    return exc.code, []
                return "data_source_unavailable", []
            canonical = outcome.get("canonical")
            if canonical != native_path:
                return "data_source_changed", []
            metadata = outcome.get("metadata")
            if isinstance(handle, str) and isinstance(metadata, dict):
                results.append((handle, metadata))
        return "", results

    async def _persist_source_results(
        self, source_results: list[tuple[str, dict[str, Any]]]
    ) -> None:
        if not source_results:
            return
        service = self.gateway._data_access()
        for handle, metadata in source_results:
            try:
                service.update_resource_probe(
                    handle, state="verified", metadata=metadata
                )
            except Exception:  # noqa: BLE001 - best-effort evidence update
                pass

    @staticmethod
    def _pending_cancel_scheduler_id(record: Any) -> str | None:
        if not jobcore.terminal_activation_cancel_pending(record):
            return None
        reason = getattr(record, "terminal_reason", None)
        marker = jobcore.ACTIVATION_CANCEL_MARKER
        if not isinstance(reason, str):
            return None
        scheduler_id = reason.rsplit(marker, 1)[1]
        if (
            not scheduler_id
            or scheduler_id == "none"
            or not isinstance(getattr(record, "slurm_job_id", None), str)
            or not record.slurm_job_id
        ):
            return None
        return scheduler_id

    async def _observed_terminal_state(self, record: Any) -> str | None:
        observe = getattr(self.gateway, "_managed_observe_dispatch", None)
        if not callable(observe):
            return None
        try:
            observation = await observe(record)
        except Exception:  # noqa: BLE001 - inconclusive observation
            return None
        state = jobcore.scheduler_observation_state(observation)
        if state is not None and jobcore.scheduler_state_is_terminal(state):
            return str(state)
        return None

    async def _retry_pending_activation_cancels(
        self, records: list[Any]
    ) -> None:
        gw = self.gateway
        manager = None
        for record in records:
            scheduler_id = self._pending_cancel_scheduler_id(record)
            if scheduler_id is None:
                continue
            cancel_outcome = "scheduler_cancelled"
            scheduler_absent = False
            terminal_state = await self._observed_terminal_state(record)
            if terminal_state is not None:
                cancel_outcome = f"scheduler_{terminal_state.lower()}"
                scheduler_absent = True
            else:
                try:
                    await gw._managed_cancel_dispatch(record)
                except Exception as exc:  # noqa: BLE001 - maybe already gone
                    terminal_state = await self._observed_terminal_state(
                        record
                    )
                    if terminal_state is None:
                        gd.audit_data_event(
                            operation="data-activation",
                            actor="gateway",
                            target=record.target,
                            outcome="unavailable",
                            code="activation_cancel_retry_failed",
                            job_id=record.job_id,
                            slurm_job_id=scheduler_id,
                            error=type(exc).__name__,
                        )
                        continue
                    cancel_outcome = f"scheduler_{terminal_state.lower()}"
                    scheduler_absent = True
            if manager is None:
                manager = gw._ensure_jobs()
            try:
                updated = manager.store.confirm_terminal_cancellation(
                    record.job_id,
                    cancel_outcome=cancel_outcome,
                    scheduler_absent=scheduler_absent,
                )
            except Exception as exc:  # noqa: BLE001 - retry persistence
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="error",
                    code="activation_cancel_confirm_failed",
                    job_id=record.job_id,
                    slurm_job_id=scheduler_id,
                    error=type(exc).__name__,
                )
                continue
            if (
                updated.state != jobcore.TERMINAL
                or updated.charged
                or jobcore.terminal_activation_cancel_pending(updated)
            ):
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="unavailable",
                    code="activation_cancel_confirm_deferred",
                    job_id=record.job_id,
                    slurm_job_id=scheduler_id,
                    record_state=updated.state,
                )
                continue
            try:
                released_quota = await manager.release_confirmed_terminal_quota(
                    record.job_id
                )
            except Exception as exc:  # noqa: BLE001 - release deferred
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="error",
                    code="activation_cancel_release_failed",
                    job_id=record.job_id,
                    slurm_job_id=scheduler_id,
                    error=type(exc).__name__,
                )
                continue
            if not released_quota:
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="unavailable",
                    code="activation_cancel_confirm_deferred",
                    job_id=record.job_id,
                    slurm_job_id=scheduler_id,
                )
                continue
            gd.audit_data_event(
                operation="data-activation",
                actor="gateway",
                target=record.target,
                outcome="success",
                code="activation_cancel_retried",
                job_id=record.job_id,
                slurm_job_id=scheduler_id,
                terminal_reason=updated.terminal_reason,
                charged=updated.charged,
                cancel_outcome=cancel_outcome,
                scheduler_absent=scheduler_absent,
            )

    async def _fail_job_activation(
        self, record: Any, reason_code: str
    ) -> None:
        """Drive a pre-ready activation failure to a clean terminal state."""
        if record.state in (jobcore.STOPPING, jobcore.TERMINAL):
            return
        if (
            getattr(record, "container_endpoint", None) is not None
            or getattr(record, "ready_at", None) is not None
        ):
            return
        gw = self.gateway
        scheduler_id = (
            record.slurm_job_id
            if isinstance(getattr(record, "slurm_job_id", None), str)
            and record.slurm_job_id
            else None
        )
        cancelled = False
        cancel_error: str | None = None
        observed_terminal_state: str | None = None
        if scheduler_id is not None:
            try:
                await gw._managed_cancel_dispatch(record)
                cancelled = True
            except Exception as exc:  # noqa: BLE001 - terminal still recorded
                cancel_error = type(exc).__name__
                # Helper CANCEL requires an active squeue row; the compute-node
                # helper can exit immediately after consuming a denial.  A
                # terminal accounting observation proves the allocation is gone.
                observed_terminal_state = await self._observed_terminal_state(
                    record
                )
                if (
                    observed_terminal_state is None
                    and "binding_not_found" in str(exc)
                ):
                    # The helper CANCEL path saw no active squeue row because
                    # the job just exited; wait briefly for accounting proof.
                    for _attempt in range(4):
                        await asyncio.sleep(0.5)
                        observed_terminal_state = (
                            await self._observed_terminal_state(record)
                        )
                        if observed_terminal_state is not None:
                            break
        settled = (
            cancelled
            or scheduler_id is None
            or observed_terminal_state is not None
        )
        cancel_pending = not settled
        base_reason = f"data_activation_failed:{reason_code}"
        if cancel_pending:
            reason = (
                f"{base_reason}{jobcore.ACTIVATION_CANCEL_MARKER}"
                f"{scheduler_id}"
            )
        elif observed_terminal_state is not None:
            reason = (
                f"{base_reason}:scheduler_{observed_terminal_state.lower()}"
            )
        else:
            reason = base_reason
        if cancel_pending:
            gd.audit_data_event(
                operation="data-activation",
                actor="gateway",
                target=record.target,
                outcome="unavailable",
                code="activation_cancel_failed",
                job_id=record.job_id,
                terminal_reason=reason,
                slurm_job_id=scheduler_id,
                error=cancel_error,
                cancellation_pending=True,
            )
        try:
            manager = gw._ensure_jobs()
            manager.store.record_terminal(
                record.job_id,
                reason=reason,
                scheduler_state=observed_terminal_state,
                scheduler_absent=(
                    True if observed_terminal_state is not None else None
                ),
                retain_charge=cancel_pending,
            )
            if cancel_pending:
                # Keep a tracked bucket charged until cancellation is proven.
                try:
                    await manager.quota.mark(
                        record.job_id, jobcore.TERMINAL, definitive=False
                    )
                except Exception:  # noqa: BLE001 - charge is durable
                    pass
            else:
                try:
                    await manager.release_confirmed_terminal_quota(
                        record.job_id
                    )
                except Exception:  # noqa: BLE001 - best effort release
                    pass
            try:
                await gw._cleanup_job_resources(
                    record.job_id, reason="data activation failed"
                )
            except Exception:  # noqa: BLE001 - best effort cleanup
                pass
        except Exception as exc:  # noqa: BLE001 - never hang the coordinator
            gd.audit_data_event(
                operation="data-activation",
                actor="gateway",
                target=record.target,
                outcome="error",
                code="activation_terminal_failed",
                job_id=record.job_id,
                terminal_reason=reason,
                error=type(exc).__name__,
            )
            return
        gd.audit_data_event(
            operation="data-activation",
            actor="gateway",
            target=record.target,
            outcome="failed",
            code="data_activation_failed",
            reason_code=reason_code,
            job_id=record.job_id,
            terminal_reason=reason,
            scheduler_cancelled=cancelled,
            scheduler_absent=observed_terminal_state is not None,
            slurm_job_id=scheduler_id,
            cancel_error=cancel_error,
            cancellation_pending=cancel_pending,
        )

    async def process_data_activations_once(self) -> list[dict[str, Any]]:
        """Process one deterministic pass; safe to call repeatedly."""
        results: list[dict[str, Any]] = []
        gw = self.gateway
        if gw.job_store is None:
            try:
                if not any(
                    gw._is_multijob(target)
                    for target in gw.config.targets.values()
                ):
                    return results
            except Exception:  # noqa: BLE001
                return results
            try:
                gw._ensure_jobs()
            except Exception:  # noqa: BLE001
                return results
        try:
            records = list(gw.job_store.scan())  # type: ignore[union-attr]
        except Exception:  # noqa: BLE001
            return results
        await self._retry_pending_activation_cancels(records)
        service = gw._data_access()
        for record in records:
            if record.state in (jobcore.STOPPING, jobcore.TERMINAL):
                continue
            if not tuple(getattr(record, "data_handles", ()) or ()):
                continue
            if not isinstance(getattr(record, "slurm_job_id", None), str):
                continue
            target = gw.config.targets.get(record.target)
            if target is None:
                continue
            if not self._route_live(record.target, target):
                continue
            try:
                raw_request = await self._observe_request(target, record)
            except Exception:  # noqa: BLE001 - transient transport failure
                continue
            if not isinstance(raw_request, dict):
                continue
            try:
                activation = DataActivationRequest.model_validate(raw_request)
            except Exception:  # noqa: BLE001 - malformed/omitted request
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code="data_activation_mismatch",
                    job_id=record.job_id,
                )
                await self._fail_job_activation(
                    record, "data_activation_mismatch"
                )
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "rejected",
                        "reason_code": "data_activation_mismatch",
                    }
                )
                continue
            if activation.job_id != record.job_id:
                # Never persist or send a decision keyed by an untrusted job id
                # that does not match the observed record: that would allow one
                # job's state directory to poison another job's activation.
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code="data_activation_mismatch",
                    job_id=record.job_id,
                )
                await self._fail_job_activation(
                    record, "data_activation_mismatch"
                )
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "rejected",
                        "reason_code": "data_activation_mismatch",
                    }
                )
                continue
            try:
                previous_decision = service.stored_activation_decision(
                    record.job_id
                )
            except DataAccessError:
                previous_decision = None
            marker = getattr(record, "data_activated_at", None)
            if (
                marker is not None
                and previous_decision is not None
                and previous_decision.allowed
                and previous_decision.nonce == activation.nonce
                and float(marker) == float(previous_decision.issued_at)
                and self._request_matches_record(record, activation)
            ):
                # The persisted request belongs to the allocation attempt that
                # already activated this job; wait for a fresh requeue request.
                continue
            if not self._request_matches_record(record, activation):
                try:
                    allowed, decision = service.record_activation_request(
                        activation,
                        authorized=False,
                        reason_code="data_access_denied",
                    )
                except DataAccessError as exc:
                    if not (
                        exc.code == "request_state_conflict"
                        and marker is not None
                    ):
                        await self._fail_job_activation(record, exc.code)
                    results.append(
                        {
                            "job_id": record.job_id,
                            "outcome": "error",
                            "reason_code": exc.code,
                        }
                    )
                    continue
                if decision is None or bool(allowed) or decision.allowed:
                    gd.audit_data_event(
                        operation="data-activation",
                        actor="gateway",
                        target=record.target,
                        outcome="rejected",
                        code="data_access_denied",
                        job_id=record.job_id,
                        allowed=False,
                        sent=False,
                    )
                    await self._fail_job_activation(record, "state_corrupt")
                    results.append(
                        {
                            "job_id": record.job_id,
                            "outcome": "error",
                            "reason_code": "state_corrupt",
                        }
                    )
                    continue
                self._clear_activation_for_new_attempt(
                    record, activation.nonce, previous_decision
                )
                ok, code = await self._send_decision(
                    target, record, decision
                )
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code="data_access_denied",
                    job_id=record.job_id,
                    allowed=False,
                    sent=ok,
                )
                await self._fail_job_activation(record, "data_access_denied")
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "denied",
                        "reason_code": "data_access_denied",
                        "sent": ok,
                        "send_code": code,
                    }
                )
                continue
            # Probe without creation first; live authorization is checked below
            # before any auto-create or durable metadata mutation.
            source_failure, source_results = await self._probe_sources(
                target, record, allow_create=False
            )
            if source_failure is None:
                continue
            try:
                plan = gd.reconstruct_record_plan(record)
                audience = (
                    gd.current_shared_audience(gw, record)
                    if record.kind == "shared"
                    else ()
                )
                allowed, decision = service.record_activation_request(
                    activation,
                    plan=plan,
                    client=record.owner_client_id,
                    target=record.target,
                    audience=audience,
                )
            except DataAccessError as exc:
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code=exc.code,
                    job_id=record.job_id,
                )
                if not (
                    exc.code == "request_state_conflict"
                    and marker is not None
                ):
                    await self._fail_job_activation(record, exc.code)
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "error",
                        "reason_code": exc.code,
                    }
                )
                continue
            if decision is None:
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code="state_corrupt",
                    job_id=record.job_id,
                )
                await self._fail_job_activation(record, "state_corrupt")
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "error",
                        "reason_code": "state_corrupt",
                    }
                )
                continue
            if bool(decision.allowed) != bool(allowed):
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code="state_corrupt",
                    job_id=record.job_id,
                    allowed=False,
                    sent=False,
                )
                await self._fail_job_activation(record, "state_corrupt")
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "error",
                        "reason_code": "state_corrupt",
                    }
                )
                continue
            if (
                decision.job_id != record.job_id
                or decision.plan_digest != activation.plan_digest
            ):
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code="data_activation_mismatch",
                    job_id=record.job_id,
                )
                await self._fail_job_activation(
                    record, "data_activation_mismatch"
                )
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "error",
                        "reason_code": "data_activation_mismatch",
                    }
                )
                continue
            if not allowed:
                deny_reason = decision.reason_code or "data_access_denied"
                self._clear_activation_for_new_attempt(
                    record, activation.nonce, previous_decision
                )
                ok, code = await self._send_decision(
                    target, record, decision
                )
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome="rejected",
                    code=deny_reason,
                    job_id=record.job_id,
                    allowed=False,
                    sent=ok,
                )
                await self._fail_job_activation(record, deny_reason)
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "denied",
                        "reason_code": deny_reason,
                        "sent": ok,
                        "send_code": code,
                    }
                )
                continue
            if source_failure:
                if source_failure == "data_source_missing":
                    # Live authorization is valid; creation follows the freshly
                    # effective plan mode (only rw mounts can create).
                    def recheck_activation_create(
                        _candidate: str, _account_home: str | None
                    ) -> None:
                        live_audience = (
                            gd.current_shared_audience(gw, record)
                            if record.kind == "shared"
                            else ()
                        )
                        allowed_now, reason_now = (
                            service.recheck_plan_for_activation(
                                plan=plan,
                                client=record.owner_client_id,
                                target=record.target,
                                shared=record.kind == "shared",
                                audience=live_audience,
                            )
                        )
                        if not allowed_now:
                            raise DataAccessError(
                                reason_now or "data_access_denied",
                                "live data authorization changed before "
                                "source creation",
                                409,
                            )

                    source_failure, source_results = await self._probe_sources(
                        target,
                        record,
                        allow_create=True,
                        pre_create=recheck_activation_create,
                    )
                    if source_failure is None:
                        continue
                if source_failure:
                    try:
                        denied_allowed, decision = (
                            service.record_activation_request(
                                activation,
                                authorized=False,
                                reason_code=source_failure,
                            )
                        )
                    except DataAccessError as exc:
                        await self._fail_job_activation(record, exc.code)
                        results.append(
                            {
                                "job_id": record.job_id,
                                "outcome": "error",
                                "reason_code": exc.code,
                            }
                        )
                        continue
                    if (
                        decision is None
                        or bool(denied_allowed)
                        or decision.allowed
                    ):
                        gd.audit_data_event(
                            operation="data-activation",
                            actor="gateway",
                            target=record.target,
                            outcome="rejected",
                            code=source_failure,
                            job_id=record.job_id,
                            allowed=False,
                            sent=False,
                        )
                        await self._fail_job_activation(
                            record, "state_corrupt"
                        )
                        results.append(
                            {
                                "job_id": record.job_id,
                                "outcome": "error",
                                "reason_code": "state_corrupt",
                            }
                        )
                        continue
                    self._clear_activation_for_new_attempt(
                        record, activation.nonce, previous_decision
                    )
                    ok, code = await self._send_decision(
                        target, record, decision
                    )
                    gd.audit_data_event(
                        operation="data-activation",
                        actor="gateway",
                        target=record.target,
                        outcome="rejected",
                        code=source_failure,
                        job_id=record.job_id,
                        allowed=False,
                        sent=ok,
                    )
                    await self._fail_job_activation(record, source_failure)
                    results.append(
                        {
                            "job_id": record.job_id,
                            "outcome": "denied",
                            "reason_code": source_failure,
                            "sent": ok,
                            "send_code": code,
                        }
                    )
                    continue
            await self._persist_source_results(source_results)
            self._clear_activation_for_new_attempt(
                record, activation.nonce, previous_decision
            )
            sent_key = (decision.nonce, bool(decision.allowed))
            if self._sent_decisions.get(record.job_id) == sent_key:
                continue
            ok, code = await self._send_decision(target, record, decision)
            if ok:
                self._sent_decisions[record.job_id] = sent_key
                if allowed:
                    self._mark_activated(record, decision.issued_at)
                    gd.audit_data_event(
                        operation="data-activation",
                        actor="gateway",
                        target=record.target,
                        outcome="success",
                        job_id=record.job_id,
                        allowed=True,
                        plan_digest=decision.plan_digest,
                        nonce=decision.nonce,
                    )
                    results.append(
                        {
                            "job_id": record.job_id,
                            "outcome": "activated",
                            "allowed": True,
                        }
                    )
                else:
                    await self._fail_job_activation(
                        record, decision.reason_code or "data_access_denied"
                    )
                    gd.audit_data_event(
                        operation="data-activation",
                        actor="gateway",
                        target=record.target,
                        outcome="rejected",
                        code=decision.reason_code or "data_access_denied",
                        job_id=record.job_id,
                        allowed=False,
                        plan_digest=decision.plan_digest,
                        nonce=decision.nonce,
                    )
                    results.append(
                        {
                            "job_id": record.job_id,
                            "outcome": "denied",
                            "allowed": False,
                            "reason_code": decision.reason_code,
                        }
                    )
            else:
                if not decision.allowed:
                    await self._fail_job_activation(
                        record, decision.reason_code or "data_access_denied"
                    )
                gd.audit_data_event(
                    operation="data-activation",
                    actor="gateway",
                    target=record.target,
                    outcome=(
                        "timeout" if code == "timeout" else "unavailable"
                    ),
                    code=code,
                    job_id=record.job_id,
                    allowed=bool(decision.allowed),
                )
                results.append(
                    {
                        "job_id": record.job_id,
                        "outcome": "error",
                        "reason_code": code,
                        "allowed": bool(decision.allowed),
                    }
                )
        return results

__all__ = ["DataActivationCoordinator"]
