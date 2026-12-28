# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Focused tests for durable data requests, grants, selection and activation."""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from compute_mcp.data_access import (
    ACTIVATION_WINDOW_SECONDS,
    DataAccessError,
    DataAccessService,
    classify_grant_state,
    public_grant,
    public_mount_plan,
    public_request,
    public_resource,
)
from compute_mcp.schemas.data import (
    MAX_DATA_HANDLES,
    DataActivationDecision,
    DataActivationRequest,
    DataGrantRecord,
    DataMountPlan,
    DataRequestRecord,
    DataResourceRecord,
    compute_digest,
    normalize_handles,
)


class MutableClock:
    def __init__(self, value: float = 1000.0) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value


def make_service(root: Path, clock: MutableClock | None = None) -> DataAccessService:
    return DataAccessService(root / "state", clock=clock or MutableClock())


def approved_grant(
    service: DataAccessService,
    *,
    client: str = "alice",
    target: str = "jupiter",
    path: str = "/project/data",
    access: str = "ro",
    mount_at: str | None = None,
) -> DataRequestRecord:
    record = service.create_request(
        client=client,
        target=target,
        path=path,
        access=access,  # type: ignore[arg-type]
        reason="analysis",
    )
    return service.approve_request(
        record.request_id, actor="admin", mount_at=mount_at
    )


def test_handle_normalization_and_record_roundtrip() -> None:
    assert normalize_handles(None) == ()
    assert normalize_handles([]) == ()
    a = "data_" + "a" * 20
    b = "data_" + "b" * 20
    assert normalize_handles([b, a]) == (a, b)
    for bad in (
        "not-a-handle",
        "",
        "data_short",
        ["data_" + "a" * 20, "data_" + "a" * 20],
        ["data_" + "a" * 20, 1],
        "data_" + "a" * 20,
        ["data_" + "a" * 20] * (MAX_DATA_HANDLES + 1),
    ):
        with pytest.raises(ValueError):
            normalize_handles(bad)

    record = DataRequestRecord(
        request_id="dreq_" + "r" * 20,
        client="alice",
        client_generation="idg_" + "1" * 32,
        target="jupiter",
        requested_selector="jupiter",
        requested_path="/project/data",
        requested_access="ro",
        reason="need it",
        created_at=1.0,
        updated_at=1.0,
    )
    text = record.to_json()
    assert text == record.to_json()
    assert DataRequestRecord.from_dict(record.to_dict()) == record
    payload = record.to_dict()
    payload["unknown"] = 1
    with pytest.raises(ValueError):
        DataRequestRecord.from_dict(payload)


def test_plan_digest_excludes_availability_and_label_and_normalizes_order() -> None:
    handle_a = "data_" + "a" * 20
    handle_b = "data_" + "b" * 20
    from compute_mcp.schemas.data import DataMountSpec

    spec_a = DataMountSpec(
        handle=handle_a,
        grant_id="dgrant_" + "a" * 20,
        native_path="/project/a",
        mount_path="/mnt/a",
        access="ro",
        resource_revision=1,
        grant_revision=1,
        availability="unchecked",
        label="A",
    )
    spec_b = DataMountSpec(
        handle=handle_b,
        grant_id="dgrant_" + "b" * 20,
        native_path="/project/b",
        mount_path="/mnt/b",
        access="rw",
        resource_revision=1,
        grant_revision=1,
    )
    digest = compute_digest(
        handles=(handle_a, handle_b),
        mounts=(spec_a, spec_b),
        shared=False,
        audience=(),
    )
    plan = DataMountPlan(
        handles=(handle_a, handle_b),
        mounts=(spec_a, spec_b),
        shared=False,
        audience=(),
        digest=digest,
    )
    assert DataMountPlan.from_dict(plan.to_dict()) == plan
    assert public_mount_plan(plan)["data_handles"] == [handle_a, handle_b]
    changed = spec_a.model_copy(
        update={"availability": "verified_at_start", "label": "other"}
    )
    assert (
        compute_digest(
            handles=(handle_a, handle_b),
            mounts=(changed, spec_b),
            shared=False,
            audience=(),
        )
        == digest
    )
    replanned = DataMountPlan(
        handles=(handle_a, handle_b),
        mounts=(changed, spec_b),
        shared=False,
        audience=(),
        digest=digest,
    )
    assert replanned.digest == plan.digest
    assert replanned.mounts[0].availability == "verified_at_start"


def test_request_idempotency_dedupe_limits_and_foreign_not_found(tmp_path: Path) -> None:
    clock = MutableClock()
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice", "bob"])

    first = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/data",
        access="ro",
        reason="need",
        request_id="key-1",
    )
    replay = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/data/",
        access="ro",
        reason="need",
        request_id="key-1",
    )
    assert replay.request_id == first.request_id
    with pytest.raises(DataAccessError) as excinfo:
        service.create_request(
            client="alice",
            target="jupiter",
            path="/project/other",
            access="ro",
            reason="need",
            request_id="key-1",
        )
    assert excinfo.value.code == "request_state_conflict"

    deduped = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/data",
        access="ro",
        reason="need",
    )
    assert deduped.request_id == first.request_id

    with pytest.raises(DataAccessError) as excinfo:
        service.get_request(first.request_id, caller="bob", admin=False)
    assert excinfo.value.code == "data_not_found"
    assert excinfo.value.status == 404
    with pytest.raises(DataAccessError) as excinfo2:
        service.get_request("dreq_" + "z" * 20, caller="bob", admin=False)
    assert excinfo2.value.message == excinfo.value.message

    for index in range(31):
        service.create_request(
            client="alice",
            target="jupiter",
            path=f"/project/data/item{index}",
            access="ro",
            reason="need more",
        )
    with pytest.raises(DataAccessError) as excinfo3:
        service.create_request(
            client="alice",
            target="jupiter",
            path="/project/data/overflow",
            access="ro",
            reason="one too many",
        )
    assert excinfo3.value.code == "rate_limited"
    assert excinfo3.value.status == 422
    # A different target has its own pending bucket.
    service.create_request(
        client="alice",
        target="mars",
        path="/project/data/overflow",
        access="ro",
        reason="other target",
    )


def test_request_lifecycle_idempotency_and_conflicts(tmp_path: Path) -> None:
    clock = MutableClock()
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice"])

    req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/data",
        access="ro",
        reason="need",
    )
    approved = service.approve_request(
        req.request_id, actor="admin", reason="ok", label="input"
    )
    assert approved.state == "approved"
    assert approved.approved_access == "ro"
    assert approved.approved_path == "/project/data"
    assert approved.approved_mount_path == "/project/data"
    repeat = service.approve_request(req.request_id, actor="other-admin")
    assert repeat.grant_id == approved.grant_id
    assert repeat.resource_id == approved.resource_id
    with pytest.raises(DataAccessError) as excinfo:
        service.approve_request(req.request_id, actor="admin", access="rw")
    assert excinfo.value.code == "request_state_conflict"
    with pytest.raises(DataAccessError) as excinfo:
        service.cancel_request(req.request_id, caller="alice", admin=False)
    assert excinfo.value.code == "request_state_conflict"
    assert "revoke" in excinfo.value.message

    denied_req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/denied",
        access="ro",
        reason="nope",
    )
    denied = service.deny_request(
        denied_req.request_id, actor="admin", reason="not yours"
    )
    assert denied.state == "denied"
    assert (
        service.deny_request(
            denied_req.request_id, actor="admin", reason="not yours"
        ).state
        == "denied"
    )
    with pytest.raises(DataAccessError):
        service.deny_request(denied_req.request_id, actor="admin", reason="different")
    with pytest.raises(DataAccessError):
        service.approve_request(denied_req.request_id, actor="admin")

    cancel_req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/cancel",
        access="ro",
        reason="later",
    )
    cancelled = service.cancel_request(
        cancel_req.request_id, caller="alice", admin=False, reason="done"
    )
    assert cancelled.state == "cancelled"
    assert service.cancel_request(cancel_req.request_id, caller="alice").state == "cancelled"


def test_concurrent_approve_deny_cancel_single_winner(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    for iteration in range(5):
        req = service.create_request(
            client="alice",
            target="jupiter",
            path=f"/project/race{iteration}",
            access="ro",
            reason="race",
        )
        barrier = threading.Barrier(3)
        outcomes: list[str] = []
        lock = threading.Lock()

        def run(action: str) -> None:
            barrier.wait()
            try:
                if action == "approve":
                    service.approve_request(req.request_id, actor="admin")
                elif action == "deny":
                    service.deny_request(req.request_id, actor="admin")
                else:
                    service.cancel_request(req.request_id, caller="alice")
                with lock:
                    outcomes.append(action)
            except DataAccessError:
                pass

        threads = [
            threading.Thread(target=run, args=(action,))
            for action in ("approve", "deny", "cancel")
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert len(outcomes) == 1
        final = service.get_request(req.request_id, caller="alice")
        assert final.state in ("approved", "denied", "cancelled")


def test_restart_reload_and_revocation(tmp_path: Path) -> None:
    clock = MutableClock()
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice"])
    req = approved_grant(service, path="/project/input")
    assert req.grant_id is not None

    reloaded = make_service(tmp_path, clock)
    retrieved = reloaded.get_request(req.request_id, caller="alice")
    assert retrieved == req
    selection = reloaded.authorize_job_selection(
        client="alice", target="jupiter", handles=[req.resource_id]
    )
    assert selection.mounts[0].grant_id == req.grant_id

    revoked = reloaded.revoke_grant(req.grant_id, actor="alice", caller="alice", admin=False, reason="done")
    assert revoked.state == "revoked"
    assert reloaded.revoke_grant(req.grant_id, actor="admin", reason="again").state == "revoked"
    assert reloaded.get_request(req.request_id, caller="alice").state == "approved"
    with pytest.raises(DataAccessError) as excinfo:
        reloaded.authorize_job_selection(
            client="alice", target="jupiter", handles=[req.resource_id]
        )
    assert excinfo.value.code == "data_grant_revoked"

    with pytest.raises(DataAccessError) as excinfo2:
        reloaded.revoke_grant(
            req.grant_id, actor="mallory", caller="mallory", admin=False
        )
    assert excinfo2.value.code == "data_not_found"


def test_client_removal_tombstone_name_reuse_and_token_rotation(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice", "bob"])
    gen_alice = service.client_generation("alice")
    assert gen_alice is not None
    # Re-syncing a continuously present client (token rotation) keeps generation.
    service.sync_clients(["alice", "bob"])
    assert service.client_generation("alice") == gen_alice
    req = approved_grant(service, path="/project/input")
    old_handle = req.resource_id
    old_grant = req.grant_id
    assert old_grant is not None

    service.sync_clients(["bob"])
    assert service.client_generation("alice") is None
    identities = json.loads(
        (tmp_path / "state" / "data" / "identities.json").read_text("utf-8")
    )
    assert identities["clients"]["alice"]["active"] is False
    assert identities["tombstones"][0]["generation"] == gen_alice
    grants = service.list_grants(caller=None, admin=True, status="all")
    by_id = {item["grant_id"]: item for item in grants["items"]}
    assert by_id[old_grant]["state"] == "revoked"
    assert by_id[old_grant]["revoked_by"] == "gateway"
    assert by_id[old_grant]["reason"] == "client_identity_removed"

    service.sync_clients(["alice", "bob"])
    new_gen = service.client_generation("alice")
    assert new_gen is not None and new_gen != gen_alice
    # Name reuse does not resurrect old grants or old requests.
    with pytest.raises(DataAccessError) as excinfo:
        service.authorize_job_selection(
            client="alice", target="jupiter", handles=[old_handle]
        )
    assert excinfo.value.code == "data_not_found"
    with pytest.raises(DataAccessError) as excinfo:
        service.get_request(req.request_id, caller="alice", admin=False)
    assert excinfo.value.code == "data_not_found"
    new_req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/input",
        access="ro",
        reason="new identity",
    )
    assert new_req.client_generation == new_gen


def test_request_dedupe_and_limits_ignore_stale_generation(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice", "bob"])
    old_gen = service.client_generation("alice")
    old = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/input",
        access="ro",
        reason="analysis",
        request_id="reused-key",
    )
    assert old.client_generation == old_gen
    for index in range(31):
        service.create_request(
            client="alice",
            target="jupiter",
            path=f"/project/input/old{index}",
            access="ro",
            reason="analysis",
        )

    service.sync_clients(["bob"])
    service.sync_clients(["alice", "bob"])
    new_gen = service.client_generation("alice")
    assert new_gen is not None and new_gen != old_gen

    replay = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/input",
        access="ro",
        reason="analysis",
        request_id="reused-key",
    )
    assert replay.request_id != old.request_id
    assert replay.client_generation == new_gen
    assert replay.state == "pending"
    deduped = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/input/old0",
        access="ro",
        reason="analysis",
    )
    assert deduped.request_id not in (old.request_id, replay.request_id)
    assert deduped.client_generation == new_gen
    overflow = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/input/overflow",
        access="ro",
        reason="analysis",
    )
    assert overflow.client_generation == new_gen
    assert overflow.state == "pending"


def test_corruption_is_fail_closed(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    req = approved_grant(service, path="/project/input")
    assert req.resource_id is not None and req.grant_id is not None
    grant_path = tmp_path / "state" / "data" / "grants" / f"{req.grant_id}.json"
    grant_path.write_text("{broken", encoding="utf-8")

    with pytest.raises(DataAccessError) as excinfo:
        service.effective_grant_for("alice", req.grant_id)
    assert excinfo.value.code == "state_corrupt"
    assert excinfo.value.status == 503
    # Listing skips the corrupt effect rather than permitting access.
    listed = service.list_resources(client="alice", target="jupiter")
    assert listed["items"] == []
    with pytest.raises(DataAccessError) as excinfo2:
        service.authorize_job_selection(
            client="alice", target="jupiter", handles=[req.resource_id]
        )
    assert excinfo2.value.code == "data_not_found"

    identities_path = tmp_path / "state" / "data" / "identities.json"
    identities_path.write_text("[]", encoding="utf-8")
    with pytest.raises(DataAccessError) as excinfo3:
        service.list_requests(caller="alice", admin=False)
    assert excinfo3.value.code == "state_corrupt"


def test_non_utf8_state_files_are_corrupt(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    req = approved_grant(service, path="/project/input")
    assert req.resource_id is not None and req.grant_id is not None

    job_id = "job-" + "a" * 32
    activation_path = tmp_path / "state" / "data" / "activation" / f"{job_id}.json"
    activation_path.write_bytes(b"\xff")
    for call in (
        lambda: service.get_activation_decision(job_id),
        lambda: service.stored_activation_decision(job_id),
        lambda: service.activation_authorized(job_id),
    ):
        with pytest.raises(DataAccessError) as excinfo:
            call()
        assert excinfo.value.code == "state_corrupt"
        assert excinfo.value.status == 503

    grant_path = tmp_path / "state" / "data" / "grants" / f"{req.grant_id}.json"
    grant_path.write_bytes(b"\xff")
    with pytest.raises(DataAccessError) as excinfo_grant:
        service.effective_grant_for("alice", req.grant_id)
    assert excinfo_grant.value.code == "state_corrupt"
    assert excinfo_grant.value.status == 503

    identities_path = tmp_path / "state" / "data" / "identities.json"
    identities_path.write_bytes(b"\xff")
    with pytest.raises(DataAccessError) as excinfo_identities:
        service.list_requests(caller="alice", admin=False)
    assert excinfo_identities.value.code == "state_corrupt"
    assert excinfo_identities.value.status == 503


def test_crash_journal_replay_on_restart(tmp_path: Path) -> None:
    clock = MutableClock()
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice"])
    req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/input",
        access="ro",
        reason="need",
    )
    now = 1234.0
    resource = DataResourceRecord(
        schema_version=1,
        resource_id="data_" + "r" * 20,
        target="jupiter",
        native_path="/project/input",
        mount_path="/project/input",
        revision=1,
        created_at=now,
        updated_at=now,
        source_metadata={},
    )
    grant = DataGrantRecord(
        schema_version=1,
        grant_id="dgrant_" + "g" * 20,
        resource_id=resource.resource_id,
        resource_revision=1,
        client="alice",
        client_generation=req.client_generation,
        access="ro",
        state="active",
        revision=1,
        provenance_request=req.request_id,
        approved_by="admin",
        approved_at=now,
        updated_at=now,
    )
    approved = req.model_copy(
        update={
            "state": "approved",
            "decision_actor": "admin",
            "decided_at": now,
            "updated_at": now,
            "approved_path": "/project/input",
            "approved_mount_path": "/project/input",
            "approved_access": "ro",
            "resource_id": resource.resource_id,
            "grant_id": grant.grant_id,
        }
    )
    tx_dir = tmp_path / "state" / "data" / "tx"
    tx_dir.mkdir(parents=True, exist_ok=True)
    tx_file = tx_dir / "tx_crashreplay123456.json"
    tx_file.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "tx_id": "tx_crashreplay123456",
                "kind": "approve_request",
                "entries": [
                    {"kind": "resource", "data": resource.to_dict()},
                    {"kind": "grant", "data": grant.to_dict()},
                    {"kind": "request", "data": approved.to_dict()},
                ],
            }
        ),
        encoding="utf-8",
    )

    recovered = make_service(tmp_path, clock)
    assert not tx_file.exists()
    got = recovered.get_request(req.request_id, caller="alice")
    assert got.state == "approved"
    assert got.grant_id == grant.grant_id
    assert recovered.effective_grant_for("alice", grant.grant_id) is not None
    selection = recovered.authorize_job_selection(
        client="alice", target="jupiter", handles=[resource.resource_id]
    )
    assert selection.mounts[0].grant_id == grant.grant_id


def test_filters_pagination_cursor_and_regex_safety(tmp_path: Path) -> None:
    clock = MutableClock()
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice", "bob", "picongpu-agent"])
    reqs = []
    for index in range(3):
        clock.value = 1000.0 + index
        reqs.append(
            service.create_request(
                client="alice" if index != 1 else "picongpu-agent",
                target="jupiter" if index != 2 else "mars",
                path=f"/project/plasma/input{index}",
                access="ro",
                reason="need",
            )
        )
    approved = service.approve_request(
        reqs[0].request_id, actor="operator", path="/project/plasma/corrected"
    )
    approved_again = service.approve_request(
        reqs[2].request_id, actor="operator"
    )
    assert approved.state == "approved" and approved_again.state == "approved"

    all_admin = service.list_requests(caller="operator", admin=True, status="all")
    assert len(all_admin["items"]) == 3
    alice = service.list_requests(caller="alice", admin=False, status="all")
    assert {item["client"] for item in alice["items"]} == {"alice"}
    with pytest.raises(DataAccessError):
        service.list_requests(caller="alice", admin=False, for_client="bob")

    by_regex = service.list_requests(
        caller="operator",
        admin=True,
        status="all",
        client_regex="^picongpu-",
    )
    assert [item["client"] for item in by_regex["items"]] == ["picongpu-agent"]

    by_path = service.list_requests(
        caller="operator",
        admin=True,
        status="all",
        path="/project/plasma/corrected",
    )
    assert len(by_path["items"]) == 1
    assert by_path["items"][0]["matched_field"] == "approved"

    by_path_regex = service.list_requests(
        caller="operator",
        admin=True,
        status="all",
        path_regex=r"^/project/plasma(/|$)",
    )
    assert len(by_path_regex["items"]) == 3
    assert all(item["matched_field"] == "requested" for item in by_path_regex["items"])
    approved_only_regex = service.list_requests(
        caller="operator",
        admin=True,
        status="all",
        path_regex=r"^/project/plasma/corrected$",
    )
    assert len(approved_only_regex["items"]) == 1
    assert approved_only_regex["items"][0]["matched_field"] == "approved"

    by_approved_by = service.list_requests(
        caller="operator", admin=True, status="all", approved_by="operator"
    )
    assert len(by_approved_by["items"]) == 2

    with pytest.raises(DataAccessError) as excinfo:
        service.list_requests(
            caller="operator",
            admin=True,
            status="all",
            path="/project/plasma/input0",
            path_regex="input",
        )
    assert excinfo.value.code == "invalid_regex"
    for bad_regex in ("(a+)+$", "(a*)*", r"(a)\1", "(a|aa)+", "["):
        with pytest.raises(DataAccessError) as excinfo:
            service.list_requests(
                caller="operator", admin=True, status="all", client_regex=bad_regex
            )
        assert excinfo.value.code == "invalid_regex"
        assert excinfo.value.status == 400

    page1 = service.list_requests(
        caller="operator", admin=True, status="all", limit=1
    )
    assert len(page1["items"]) == 1
    assert page1["next_cursor"] is not None
    page2 = service.list_requests(
        caller="operator",
        admin=True,
        status="all",
        limit=1,
        cursor=page1["next_cursor"],
    )
    assert len(page2["items"]) == 1
    assert page2["items"][0]["request_id"] != page1["items"][0]["request_id"]

    with pytest.raises(DataAccessError) as excinfo:
        service.list_requests(
            caller="operator",
            admin=True,
            status="all",
            limit=1,
            cursor=page1["next_cursor"],
            target="mars",
        )
    assert excinfo.value.code == "invalid_cursor"
    with pytest.raises(DataAccessError) as excinfo:
        service.list_requests(
            caller="alice",
            admin=False,
            status="all",
            limit=1,
            cursor=page1["next_cursor"],
        )
    assert excinfo.value.code == "invalid_cursor"
    tampered = page1["next_cursor"][:-4] + "0000"
    with pytest.raises(DataAccessError) as excinfo:
        service.list_requests(
            caller="operator",
            admin=True,
            status="all",
            limit=1,
            cursor=tampered,
        )
    assert excinfo.value.code == "invalid_cursor"


def test_resolve_boundaries_modes_ambiguity_and_list_resources(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    root_req = approved_grant(
        service, path="/project/input", access="ro", mount_at="/mnt/input"
    )
    assert root_req.grant_id is not None
    resolved = service.resolve(
        client="alice",
        target="jupiter",
        path="/project/input/sub/file.h5",
        access="ro",
    )
    assert resolved["matched"] is True
    assert resolved["native_path"] == "/project/input"
    assert resolved["container_path"] == "/mnt/input/sub/file.h5"
    assert resolved["relative_suffix"] == "/sub/file.h5"
    assert resolved["handle"] == root_req.resource_id
    exact = service.resolve(
        client="alice", target="jupiter", path="/project/input", access="ro"
    )
    assert exact["container_path"] == "/mnt/input"
    assert exact["relative_suffix"] == ""
    assert (
        service.resolve(
            client="alice",
            target="jupiter",
            path="/project/input2/file",
            access="ro",
        )["reason"]
        == "no_match"
    )
    assert (
        service.resolve(
            client="alice",
            target="jupiter",
            path="/project/input/sub/file",
            access="rw",
        )["reason"]
        == "no_match"
    )
    # Grant rw for the same source at a matching destination reuses the resource
    # and creates/revises the active grant, then rw resolve succeeds.
    rw_grant = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/input",
        client="alice",
        access="rw",
        mount_at="/mnt/input",
    )
    assert rw_grant.grant_id == root_req.grant_id
    assert rw_grant.revision == 2
    rw_resolve = service.resolve(
        client="alice", target="jupiter", path="/project/input/f", access="rw"
    )
    assert rw_resolve["matched"] is True
    assert rw_resolve["access"] == "rw"

    # Longest approved root wins.
    _sub_req = approved_grant(
        service, path="/project/input/sub", access="ro", mount_at="/mnt/sub"
    )
    longest = service.resolve(
        client="alice", target="jupiter", path="/project/input/sub/file", access="ro"
    )
    assert longest["native_path"] == "/project/input/sub"

    # Same native root with two different destinations is ambiguous.
    _other_dest = approved_grant(
        service, path="/project/ambig", access="ro", mount_at="/mnt/one"
    )
    ambiguity_req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/ambig",
        access="ro",
        reason="second destination",
    )
    service.approve_request(
        ambiguity_req.request_id, actor="admin", mount_at="/mnt/two"
    )
    ambiguous = service.resolve(
        client="alice", target="jupiter", path="/project/ambig/x", access="ro"
    )
    assert ambiguous["matched"] is False
    assert ambiguous["reason"] == "ambiguous"
    assert len(ambiguous["choices"]) == 2

    listed = service.list_resources(client="alice", target="jupiter")
    handles = {item["handle"] for item in listed["items"]}
    assert root_req.resource_id in handles
    assert all(item["expires_at"] is None for item in listed["items"])
    assert all(item["availability"] == "unchecked" for item in listed["items"])


def test_private_selection_conflicts_and_shared_audience(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice", "bob", "carol", "eve"])
    empty = service.authorize_job_selection(
        client="alice", target="jupiter", handles=None
    )
    assert empty.handles == () and empty.mounts == ()
    empty_shared = service.authorize_job_selection(
        client="alice",
        target="jupiter",
        handles=[],
        shared=True,
        audience=["carol", "bob"],
    )
    assert empty_shared.shared is True
    assert empty_shared.audience == ("bob", "carol")
    assert empty_shared.mounts == ()

    alice_grant = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/shared",
        client="alice",
        access="rw",
    )
    for client, mode in (("bob", "rw"), ("carol", "ro")):
        service.create_grant(
            actor="admin",
            target="jupiter",
            path="/project/shared",
            client=client,
            access=mode,
        )
    # Separate clients share the same resource handle.
    grants_alice = service.list_grants(
        caller="alice", admin=False, for_client="alice"
    )["items"]
    grants_bob = service.list_grants(
        caller="bob", admin=False, for_client="bob"
    )["items"]
    assert grants_alice[0]["handle"] == grants_bob[0]["handle"] == alice_grant.resource_id

    plan_rw = service.authorize_job_selection(
        client="alice",
        target="jupiter",
        handles=[alice_grant.resource_id],
        shared=True,
        audience=["bob"],
    )
    assert plan_rw.mounts[0].access == "rw"
    assert plan_rw.audience == ("bob",)
    plan_ro = service.authorize_job_selection(
        client="alice",
        target="jupiter",
        handles=[alice_grant.resource_id],
        shared=True,
        audience=["bob", "carol"],
    )
    assert plan_ro.mounts[0].access == "ro"
    assert plan_ro.audience == ("bob", "carol")
    assert service.recheck_plan_for_activation(
        plan=plan_ro,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["carol", "bob"],
    ) == (True, None)
    allowed, reason = service.recheck_plan_for_activation(
        plan=plan_ro,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["bob"],
    )
    assert allowed is False and reason == "shared_data_access_conflict"
    with pytest.raises(DataAccessError) as excinfo:
        service.authorize_job_selection(
            client="alice",
            target="jupiter",
            handles=[alice_grant.resource_id],
            shared=True,
            audience=["bob", "dave"],
        )
    assert excinfo.value.code == "shared_data_access_conflict"

    with pytest.raises(DataAccessError) as excinfo:
        service.authorize_job_selection(
            client="eve", target="jupiter", handles=[alice_grant.resource_id]
        )
    assert excinfo.value.code == "data_not_found"
    # Overlapping destinations are rejected at selection time.
    g1 = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/a",
        client="alice",
        access="ro",
        mount_at="/mnt/root",
    )
    g2 = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/b",
        client="alice",
        access="ro",
        mount_at="/mnt/root/sub",
    )
    with pytest.raises(DataAccessError) as excinfo:
        service.authorize_job_selection(
            client="alice",
            target="jupiter",
            handles=[g1.resource_id, g2.resource_id],
        )
    assert excinfo.value.code == "mount_path_conflict"

    # Revoking bob's grant blocks the shared plan and the private recheck.
    bob_grant = grants_bob[0]["grant_id"]
    service.revoke_grant(bob_grant, actor="admin", reason="left")
    with pytest.raises(DataAccessError) as excinfo:
        service.authorize_job_selection(
            client="alice",
            target="jupiter",
            handles=[alice_grant.resource_id],
            shared=True,
            audience=["bob"],
        )
    assert excinfo.value.code == "shared_data_access_conflict"
    private_plan = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[alice_grant.resource_id]
    )
    assert service.recheck_plan_for_activation(
        plan=private_plan, client="alice", target="jupiter", shared=False
    ) == (True, None)
    service.revoke_grant(alice_grant.grant_id, actor="admin")
    allowed, reason = service.recheck_plan_for_activation(
        plan=private_plan, client="alice", target="jupiter", shared=False
    )
    assert allowed is False and reason == "data_grant_revoked"


def test_shared_recheck_includes_frozen_owner_outside_audience(
    tmp_path: Path,
) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["admin", "alice", "bob"])
    owner_grant = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/shared",
        client="admin",
        access="rw",
    )
    for client in ("alice", "bob"):
        service.create_grant(
            actor="admin",
            target="jupiter",
            path="/project/shared",
            client=client,
            access="rw",
        )
    plan = service.authorize_job_selection(
        client="admin",
        target="jupiter",
        handles=[owner_grant.resource_id],
        shared=True,
        audience=["alice", "bob"],
    )
    assert plan.audience == ("alice", "bob")
    assert {item.client for item in plan.audience_grants} == {
        "admin",
        "alice",
        "bob",
    }
    assert service.recheck_plan_for_activation(
        plan=plan,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["alice", "bob"],
    ) == (True, None)
    service.revoke_grant(owner_grant.grant_id, actor="admin", reason="removed")
    allowed, reason = service.recheck_plan_for_activation(
        plan=plan,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["alice", "bob"],
    )
    assert allowed is False
    assert reason == "shared_data_access_conflict"


def test_private_activation_recheck_rejects_replacement_grant_id(
    tmp_path: Path,
) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    grant_g = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/replacement",
        client="alice",
        access="ro",
    )
    plan_g = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[grant_g.resource_id]
    )
    service.revoke_grant(grant_g.grant_id, actor="admin")
    replacement = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/replacement",
        client="alice",
        access="ro",
    )
    assert replacement.grant_id != grant_g.grant_id
    assert replacement.resource_id == grant_g.resource_id
    assert replacement.revision == 1
    allowed, reason = service.recheck_plan_for_activation(
        plan=plan_g, client="alice", target="jupiter", shared=False
    )
    assert allowed is False and reason == "data_grant_revoked"

    plan_h = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[replacement.resource_id]
    )
    assert plan_h.mounts[0].grant_id == replacement.grant_id
    assert service.recheck_plan_for_activation(
        plan=plan_h, client="alice", target="jupiter", shared=False
    ) == (True, None)
    service.revoke_grant(replacement.grant_id, actor="admin")
    allowed, reason = service.recheck_plan_for_activation(
        plan=plan_h, client="alice", target="jupiter", shared=False
    )
    assert allowed is False and reason == "data_grant_revoked"
    allowed, reason = service.recheck_plan_for_activation(
        plan=plan_g, client="alice", target="jupiter", shared=False
    )
    assert allowed is False and reason == "data_grant_revoked"


def test_shared_activation_recheck_rejects_replacement_grant_id(
    tmp_path: Path,
) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice", "bob"])
    alice_grant = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/shared",
        client="alice",
        access="ro",
    )
    bob_grant = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/shared",
        client="bob",
        access="ro",
    )
    plan_old = service.authorize_job_selection(
        client="alice",
        target="jupiter",
        handles=[alice_grant.resource_id],
        shared=True,
        audience=["bob"],
    )
    assert service.recheck_plan_for_activation(
        plan=plan_old,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["bob"],
    ) == (True, None)
    service.revoke_grant(bob_grant.grant_id, actor="admin", reason="left")
    replacement = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/shared",
        client="bob",
        access="ro",
    )
    assert replacement.grant_id != bob_grant.grant_id
    assert replacement.resource_id == bob_grant.resource_id
    allowed, reason = service.recheck_plan_for_activation(
        plan=plan_old,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["bob"],
    )
    assert allowed is False and reason == "shared_data_access_conflict"

    plan_new = service.authorize_job_selection(
        client="alice",
        target="jupiter",
        handles=[alice_grant.resource_id],
        shared=True,
        audience=["bob"],
    )
    assert service.recheck_plan_for_activation(
        plan=plan_new,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["bob"],
    ) == (True, None)
    revised = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/shared",
        client="bob",
        access="rw",
    )
    assert revised.grant_id == replacement.grant_id
    assert revised.revision == 2
    allowed, reason = service.recheck_plan_for_activation(
        plan=plan_new,
        client="alice",
        target="jupiter",
        shared=True,
        audience=["bob"],
    )
    assert allowed is False and reason == "shared_data_access_conflict"


def test_revocation_matches_shared_jobs_by_frozen_grant_identity() -> None:
    from types import SimpleNamespace

    from compute_mcp import gateway_data as gd
    from compute_mcp import jobs

    handle = "data_" + "a" * 16
    old_grant_id = "dgrant_" + "1" * 16
    new_grant_id = "dgrant_" + "2" * 16
    mount = {
        "handle": handle,
        "grant_id": "dgrant_" + "3" * 16,
        "native_path": "/project/data",
        "mount_path": "/project/data",
        "access": "ro",
        "resource_revision": 1,
        "grant_revision": 1,
    }
    record = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="req-shared-grant",
        owner_client_id="alice",
        target="site",
        kind="shared",
        state="ready",
        schema_version=6,
        data_handles=(handle,),
        data_mounts=(mount,),
        data_audience=("bob",),
        data_audience_grants=(
            {
                "handle": handle,
                "client": "bob",
                "grant_id": old_grant_id,
                "grant_revision": 1,
                "access": "ro",
                "resource_revision": 1,
            },
        ),
        data_plan_digest="sha256:" + "1" * 64,
        data_activated_at=10.0,
        auth_verified=True,
        node="n1",
        container_endpoint="127.0.0.1:2222",
        relay_endpoint="127.0.0.1:3333",
    )

    class Store:
        def scan(self):
            return (record,)

    gw = SimpleNamespace(
        job_store=Store(), jobs=None, _data_access=lambda: None
    )
    old_grant = SimpleNamespace(
        grant_id=old_grant_id, client="bob", resource_id=handle
    )
    new_grant = SimpleNamespace(
        grant_id=new_grant_id, client="bob", resource_id=handle
    )
    affected_old, shared_jobs_old = gd.revoked_job_effects(gw, old_grant)
    assert affected_old["running"] == [record.job_id]
    assert shared_jobs_old == [(record.job_id, "site")]
    affected_new, shared_jobs_new = gd.revoked_job_effects(gw, new_grant)
    assert affected_new == {"queued": [], "in_flight": [], "running": []}
    assert shared_jobs_new == []


def test_activation_request_decision_one_use_expiry_and_replay(tmp_path: Path) -> None:
    clock = MutableClock(5000.0)
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice"])
    req = approved_grant(service, path="/project/input")
    assert req.resource_id is not None
    plan = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[req.resource_id]
    )
    activation = DataActivationRequest(
        job_id="job-" + "a" * 32,
        deployment_generation=1,
        nonce="nonce-1",
        plan_digest=plan.digest,
        target="jupiter",
        shared=False,
        handles=plan.handles,
        requested_at=clock.value,
    )
    allowed, decision = service.record_activation_request(
        activation, plan=plan, client="alice"
    )
    assert allowed is True and decision is not None
    assert decision.issued_at == 5000.0
    assert decision.expires_at == 5000.0 + ACTIVATION_WINDOW_SECONDS
    # Duplicate identical request returns the stored decision unchanged.
    allowed2, decision2 = service.record_activation_request(
        activation, plan=plan, client="alice"
    )
    assert allowed2 is True and decision2 == decision
    # Same nonce with changed fields still fails closed.
    conflicting = activation.model_copy(
        update={"requested_at": clock.value + 1}
    )
    with pytest.raises(DataAccessError) as excinfo:
        service.record_activation_request(conflicting, plan=plan, client="alice")
    assert excinfo.value.code == "request_state_conflict"

    # A fresh nonce from a new allocation attempt after requeue gets its own
    # decision after normal authorization recheck.
    clock.value += 10.0
    requeued = activation.model_copy(
        update={"nonce": "nonce-2", "requested_at": clock.value}
    )
    allowed_fresh, decision_fresh = service.record_activation_request(
        requeued, plan=plan, client="alice"
    )
    assert allowed_fresh is True and decision_fresh is not None
    assert decision_fresh.nonce == "nonce-2"
    assert decision_fresh.issued_at == 5010.0
    assert service.get_activation_decision(activation.job_id) == decision_fresh
    with pytest.raises(DataAccessError) as excinfo:
        service.record_activation_request(activation, plan=plan, client="alice")
    assert excinfo.value.code == "request_state_conflict"

    clock.value += ACTIVATION_WINDOW_SECONDS + 1
    assert service.get_activation_decision(activation.job_id) is None
    changed = requeued.model_copy(update={"target": "saturn"})
    with pytest.raises(DataAccessError) as excinfo:
        service.record_activation_request(changed, plan=plan, client="alice")
    assert excinfo.value.code == "request_state_conflict"
    # An expired persisted decision is replaced atomically for the same live
    # request instead of wedging retries with data_activation_timeout.
    allowed_replaced, decision_replaced = service.record_activation_request(
        requeued, plan=plan, client="alice"
    )
    assert allowed_replaced is True and decision_replaced is not None
    assert decision_replaced.nonce == "nonce-2"
    assert decision_replaced.issued_at == 5071.0
    assert decision_replaced.expires_at == 5071.0 + ACTIVATION_WINDOW_SECONDS
    assert decision_replaced != decision_fresh
    assert service.get_activation_decision(activation.job_id) == decision_replaced
    assert (
        service.stored_activation_decision(activation.job_id)
        == decision_replaced
    )
    allowed_same, decision_same = service.record_activation_request(
        requeued, plan=plan, client="alice"
    )
    assert allowed_same is True and decision_same == decision_replaced
    # Superseded-nonce tracking survives replacement of the expired state.
    with pytest.raises(DataAccessError) as excinfo:
        service.record_activation_request(activation, plan=plan, client="alice")
    assert excinfo.value.code == "request_state_conflict"

    # A fresh job gets a denied decision when selection authorization fails.
    revoked_req = approved_grant(service, path="/project/other")
    assert revoked_req.resource_id is not None
    plan2 = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[revoked_req.resource_id]
    )
    activation2 = DataActivationRequest(
        job_id="job-" + "b" * 32,
        deployment_generation=2,
        nonce="nonce-b",
        plan_digest=plan2.digest,
        target="jupiter",
        shared=False,
        handles=plan2.handles,
        requested_at=clock.value,
    )
    service.revoke_grant(revoked_req.grant_id, actor="admin")
    allowed3, decision3 = service.record_activation_request(
        activation2, plan=plan2, client="alice"
    )
    assert allowed3 is False and decision3 is not None
    assert decision3.allowed is False
    assert decision3.reason_code == "data_grant_revoked"

    # An expired persisted denial stays denied even when authorization now
    # passes; denials are never upgraded to allowed decisions.
    clock.value += ACTIVATION_WINDOW_SECONDS + 1
    assert service.get_activation_decision(activation2.job_id) is None
    allowed_expired_denied, decision_expired_denied = (
        service.record_activation_request(activation2, authorized=True)
    )
    assert allowed_expired_denied is False
    assert decision_expired_denied == decision3
    assert service.stored_activation_decision(activation2.job_id) == decision3

    # Mismatched digest is rejected at issuance and persisted atomically.
    activation3 = activation2.model_copy(
        update={
            "job_id": "job-" + "c" * 32,
            "nonce": "nonce-c",
            "plan_digest": "sha256:" + "0" * 64,
        }
    )
    allowed4, decision4 = service.record_activation_request(
        activation3, plan=plan2, client="alice"
    )
    assert allowed4 is False and decision4 is not None
    assert decision4.reason_code == "data_access_denied"
    explicit = service.issue_activation_decision(
        activation3.model_copy(update={"job_id": "job-" + "d" * 32}),
        allowed=True,
    )
    assert explicit.allowed is True
    assert isinstance(explicit, DataActivationDecision)
    assert isinstance(
        service.get_activation_decision(activation3.job_id), DataActivationDecision
    )


def test_activation_request_retry_revalidates_persisted_decision(tmp_path: Path) -> None:
    clock = MutableClock(5000.0)
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice"])
    req = approved_grant(service, path="/project/retry")
    assert req.resource_id is not None
    plan = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[req.resource_id]
    )
    activation = DataActivationRequest(
        job_id="job-" + "e" * 32,
        deployment_generation=1,
        nonce="retry-nonce",
        plan_digest=plan.digest,
        target="jupiter",
        shared=False,
        handles=plan.handles,
        requested_at=clock.value,
    )
    allowed, decision = service.record_activation_request(
        activation, plan=plan, client="alice"
    )
    assert allowed is True and decision is not None and decision.allowed is True

    # A retry after revocation must not replay the persisted allowed decision.
    service.revoke_grant(req.grant_id, actor="admin")
    allowed2, decision2 = service.record_activation_request(
        activation, plan=plan, client="alice"
    )
    assert allowed2 is False and decision2 is not None
    assert decision2.allowed is False
    assert decision2.reason_code == "data_grant_revoked"
    assert service.stored_activation_decision(activation.job_id) == decision2
    # A persisted denial is never upgraded even if a later check allows.
    allowed3, decision3 = service.record_activation_request(
        activation, authorized=True
    )
    assert allowed3 is False and decision3 == decision2

    # Explicit denial branches also replace a previously allowed decision.
    req2 = approved_grant(service, path="/project/retry-source")
    assert req2.resource_id is not None
    plan2 = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[req2.resource_id]
    )
    activation2 = DataActivationRequest(
        job_id="job-" + "f" * 32,
        deployment_generation=2,
        nonce="source-nonce",
        plan_digest=plan2.digest,
        target="jupiter",
        shared=False,
        handles=plan2.handles,
        requested_at=clock.value,
    )
    allowed4, decision4 = service.record_activation_request(
        activation2, plan=plan2, client="alice"
    )
    assert allowed4 is True and decision4 is not None and decision4.allowed is True
    allowed5, decision5 = service.record_activation_request(
        activation2, authorized=False, reason_code="data_source_missing"
    )
    assert allowed5 is False and decision5 is not None
    assert decision5.allowed is False
    assert decision5.reason_code == "data_source_missing"
    assert service.stored_activation_decision(activation2.job_id) == decision5


def test_activation_rejects_superseded_nonce_beyond_old_cap(tmp_path: Path) -> None:
    clock = MutableClock(7000.0)
    service = make_service(tmp_path, clock)
    service.sync_clients(["alice"])
    grant = approved_grant(service, path="/project/cap")
    assert grant.resource_id is not None
    plan = service.authorize_job_selection(
        client="alice", target="jupiter", handles=[grant.resource_id]
    )
    job_id = "job-" + "e" * 32
    first = DataActivationRequest(
        job_id=job_id,
        deployment_generation=1,
        nonce="nonce-cap-0",
        plan_digest=plan.digest,
        target="jupiter",
        shared=False,
        handles=plan.handles,
        requested_at=clock.value,
    )
    allowed, latest = service.record_activation_request(
        first, plan=plan, client="alice"
    )
    assert allowed is True and latest is not None
    for index in range(1, 70):
        clock.value += 1.0
        fresh = first.model_copy(
            update={"nonce": f"nonce-cap-{index}", "requested_at": clock.value}
        )
        allowed, latest = service.record_activation_request(
            fresh, plan=plan, client="alice"
        )
        assert allowed is True and latest is not None
    assert latest.nonce == "nonce-cap-69"
    assert service.get_activation_decision(job_id) == latest
    with pytest.raises(DataAccessError) as excinfo:
        service.record_activation_request(first, plan=plan, client="alice")
    assert excinfo.value.code == "request_state_conflict"
    with pytest.raises(DataAccessError) as excinfo:
        service.issue_activation_decision(
            first.model_copy(update={"nonce": "nonce-cap-explicit"}),
            allowed=True,
        )
    assert excinfo.value.code == "request_state_conflict"
    assert service.get_activation_decision(job_id) == latest


def test_public_projections_and_grant_revision_semantics(tmp_path: Path) -> None:
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    grant = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/data",
        client="alice",
        access="ro",
        label="input",
    )
    identical = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/data",
        client="alice",
        access="ro",
    )
    assert identical.grant_id == grant.grant_id
    changed_mode = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/data",
        client="alice",
        access="rw",
    )
    assert changed_mode.grant_id == grant.grant_id
    assert changed_mode.revision == 2
    assert changed_mode.resource_id == grant.resource_id
    moved = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/data",
        client="alice",
        access="rw",
        mount_at="/mnt/moved",
    )
    assert moved.grant_id == grant.grant_id
    assert moved.revision == 3
    assert moved.resource_id != grant.resource_id

    req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/data",
        access="ro",
        reason="inspect",
    )
    approved = service.approve_request(req.request_id, actor="admin")
    assert public_grant(changed_mode)["handle"] == changed_mode.resource_id
    req_proj = public_request(approved)
    assert req_proj["requested_path"] == "/project/data"
    assert req_proj["approved_path"] == "/project/data"
    assert req_proj["handle"] == approved.resource_id
    grants = service.list_grants(caller="alice", admin=False, status="all")
    assert grants["items"]
    first = grants["items"][0]
    assert first["target"] == "jupiter"
    assert first["native_path"] == "/project/data"
    assert first["expires_at"] is None
    resources = service.list_resources(client="alice", target="jupiter")
    assert resources["items"]
    assert set(resources["items"][0]) >= {
        "handle",
        "grant_id",
        "target",
        "native_path",
        "mount_path",
        "access",
        "resource_revision",
        "grant_revision",
        "availability",
        "label",
        "expires_at",
    }
    resource_record = DataResourceRecord(
        schema_version=1,
        resource_id=grant.resource_id,
        target="jupiter",
        native_path="/project/data",
        mount_path="/project/data",
        label="input",
        revision=1,
        created_at=1.0,
        updated_at=1.0,
        source_metadata={},
    )
    projected = public_resource(resource_record, changed_mode)
    assert projected["handle"] == grant.resource_id
    assert projected["grant_revision"] == 2
    assert classify_grant_state(changed_mode) == "active"
    assert classify_grant_state(changed_mode, client_active=False) == "client_removed"
    assert (
        classify_grant_state(changed_mode, generation_matches=False)
        == "identity_mismatch"
    )


def test_protected_destination_rejected_at_grant_and_job_selection(tmp_path):
    from compute_mcp.schemas.data import DataGrantRecord, DataResourceRecord

    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    for bad_dest in ("/computemcp-runtime", "/libx32/sub"):
        with pytest.raises(DataAccessError) as excinfo:
            service.create_grant(
                actor="admin",
                target="jupiter",
                path="/project/data",
                client="alice",
                access="ro",
                mount_at=bad_dest,
            )
        assert excinfo.value.code == "mount_path_conflict"
    # A tampered/legacy persisted resource with a now-protected destination is
    # rejected when selected for a job.
    generation = service.client_generation("alice")
    assert generation is not None
    now = 100.0
    resource = DataResourceRecord(
        schema_version=1,
        resource_id="data_" + "p" * 20,
        target="jupiter",
        native_path="/project/data",
        mount_path="/computemcp-runtime",
        revision=1,
        created_at=now,
        updated_at=now,
        source_metadata={},
    )
    grant = DataGrantRecord(
        schema_version=1,
        grant_id="dgrant_" + "p" * 20,
        resource_id=resource.resource_id,
        resource_revision=1,
        client="alice",
        client_generation=generation,
        access="ro",
        state="active",
        revision=1,
        provenance_request=None,
        approved_by="admin",
        approved_at=now,
        updated_at=now,
    )
    (tmp_path / "state" / "data" / "resources").mkdir(
        parents=True, exist_ok=True
    )
    (tmp_path / "state" / "data" / "grants").mkdir(
        parents=True, exist_ok=True
    )
    (tmp_path / "state" / "data" / "resources" / f"{resource.resource_id}.json").write_text(
        resource.to_json(), encoding="utf-8"
    )
    (tmp_path / "state" / "data" / "grants" / f"{grant.grant_id}.json").write_text(
        grant.to_json(), encoding="utf-8"
    )
    with pytest.raises(DataAccessError) as excinfo:
        service.authorize_job_selection(
            client="alice",
            target="jupiter",
            handles=[resource.resource_id],
        )
    assert excinfo.value.code == "mount_path_conflict"


def test_approve_idempotency_checks_explicit_label_and_reason(tmp_path):
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    req = service.create_request(
        client="alice",
        target="jupiter",
        path="/project/data",
        access="ro",
        reason="need",
    )
    approved = service.approve_request(
        req.request_id,
        actor="admin",
        label="input",
        reason="approved once",
    )
    # Omitted metadata remains idempotent; matching explicit metadata is too.
    repeated = service.approve_request(req.request_id, actor="another")
    assert repeated.grant_id == approved.grant_id
    resources = service.list_resources(client="alice", target="jupiter")
    assert resources["items"][0]["label"] == "input"
    assert (
        service.approve_request(
            req.request_id,
            actor="admin",
            label="input",
            reason="approved once",
        ).grant_id
        == approved.grant_id
    )
    with pytest.raises(DataAccessError) as excinfo:
        service.approve_request(
            req.request_id, actor="admin", label="different"
        )
    assert excinfo.value.code == "request_state_conflict"
    with pytest.raises(DataAccessError) as excinfo:
        service.approve_request(
            req.request_id, actor="admin", reason="different reason"
        )
    assert excinfo.value.code == "request_state_conflict"


def test_create_grant_rejects_ambiguous_duplicate_active_grants(tmp_path):
    service = make_service(tmp_path)
    service.sync_clients(["alice"])
    grant = service.create_grant(
        actor="admin",
        target="jupiter",
        path="/project/data",
        client="alice",
        access="ro",
    )
    grant_path = (
        tmp_path / "state" / "data" / "grants" / f"{grant.grant_id}.json"
    )
    payload = json.loads(grant_path.read_text(encoding="utf-8"))
    duplicate = dict(payload, grant_id="dgrant_" + "d" * 20)
    (
        tmp_path / "state" / "data" / "grants" / f"{duplicate['grant_id']}.json"
    ).write_text(json.dumps(duplicate), encoding="utf-8")
    with pytest.raises(DataAccessError) as excinfo:
        service.create_grant(
            actor="admin",
            target="jupiter",
            path="/project/data",
            client="alice",
            access="ro",
        )
    assert excinfo.value.code == "data_access_denied"


@pytest.mark.parametrize("error_cls", [RecursionError, OverflowError])
def test_safe_regex_maps_interpreter_limits_to_invalid_regex(
    tmp_path, monkeypatch, error_cls
):
    import compute_mcp.data_access as access_mod

    service = make_service(tmp_path)
    service.sync_clients(["alice"])

    def boom(*args, **kwargs):
        raise error_cls("pattern too deep")

    monkeypatch.setattr(access_mod.re, "compile", boom)
    with pytest.raises(DataAccessError) as excinfo:
        service.list_requests(
            caller="admin",
            admin=True,
            status="all",
            client_regex="a+",
        )
    assert excinfo.value.code == "invalid_regex"
    assert excinfo.value.status == 400


def test_shared_reuse_guard_maps_audience_change_code(monkeypatch) -> None:
    from types import SimpleNamespace

    from compute_mcp import gateway_data as gd
    from compute_mcp.slurm_policy import PolicyError

    record = SimpleNamespace(
        kind="shared", data_handles=("data_" + "a" * 16,)
    )
    client = SimpleNamespace(client_id="alice", is_admin=False)
    monkeypatch.setattr(
        gd, "current_shared_audience", lambda gw, record: ("bob",)
    )
    with pytest.raises(PolicyError) as excinfo:
        gd.check_shared_reuse_data(SimpleNamespace(), client, record)
    assert excinfo.value.code == "shared_profile_conflict"
    assert excinfo.value.reason == "data_audience_changed"


def test_shared_reuse_guard_detects_plan_audience_change(monkeypatch) -> None:
    from types import SimpleNamespace

    from compute_mcp import gateway_data as gd
    from compute_mcp.slurm_policy import PolicyError

    record = SimpleNamespace(
        kind="shared", data_handles=("data_" + "a" * 16,)
    )
    client = SimpleNamespace(client_id="alice", is_admin=False)
    monkeypatch.setattr(
        gd, "current_shared_audience", lambda gw, record: ("alice",)
    )
    monkeypatch.setattr(
        gd,
        "reconstruct_record_plan",
        lambda record: SimpleNamespace(audience=("alice", "bob")),
    )
    with pytest.raises(PolicyError) as excinfo:
        gd.check_shared_reuse_data(SimpleNamespace(), client, record)
    assert excinfo.value.reason == "data_audience_changed"


@pytest.mark.parametrize(
    "reason",
    ["shared_data_access_conflict", "data_source_changed", "data_access_denied"],
)
def test_shared_reuse_guard_uses_error_code_not_message(
    monkeypatch, reason
) -> None:
    from types import SimpleNamespace

    from compute_mcp import gateway_data as gd
    from compute_mcp.slurm_policy import PolicyError

    record = SimpleNamespace(
        kind="shared",
        data_handles=("data_" + "a" * 16,),
        target="jupiter",
    )
    client = SimpleNamespace(client_id="alice", is_admin=False)

    class Access:
        def recheck_plan_for_activation(self, **kwargs):
            return False, reason

    monkeypatch.setattr(
        gd, "current_shared_audience", lambda gw, record: ("alice",)
    )
    monkeypatch.setattr(
        gd,
        "reconstruct_record_plan",
        lambda record: SimpleNamespace(audience=("alice",)),
    )
    gw = SimpleNamespace(_data_access=lambda: Access())
    with pytest.raises(PolicyError) as excinfo:
        gd.check_shared_reuse_data(gw, client, record)
    assert excinfo.value.reason == "data_access_conflict"
