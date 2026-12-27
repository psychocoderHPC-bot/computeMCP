# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
import time

import pytest

from compute_mcp.enrollment import (
    APPROVED,
    DENIED,
    EnrollmentError,
    EnrollmentManager,
    EnrollmentQueueFull,
)


def test_create_and_poll_roundtrip():
    mgr = EnrollmentManager()
    pending, secret = mgr.create("ci", ("hal",), "label", "10.0.0.1")
    assert pending.status == "pending"
    got = mgr.get(pending.request_id, secret)
    assert got is pending
    with pytest.raises(EnrollmentError):
        mgr.get(pending.request_id, "wrong-secret")


def test_approve_delivers_token_once():
    mgr = EnrollmentManager()
    pending, secret = mgr.create("ci", (), None, None)
    mgr.approve(pending.request_id, access={})
    assert pending.status == APPROVED
    token = mgr.consume(pending)
    assert token
    # Second consume returns nothing -- the token is not re-readable.
    assert mgr.consume(pending) is None
    assert pending.status == "consumed"


def test_deny_is_terminal():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", (), None, None)
    mgr.deny(pending.request_id)
    assert pending.status == DENIED


def test_duplicate_client_id_rejected():
    mgr = EnrollmentManager()
    mgr.create("ci", (), None, None)
    with pytest.raises(EnrollmentError):
        mgr.create("ci", (), None, None)


def test_queue_is_bounded():
    mgr = EnrollmentManager(max_pending=2)
    mgr.create("a", (), None, None)
    mgr.create("b", (), None, None)
    with pytest.raises(EnrollmentQueueFull):
        mgr.create("c", (), None, None)


def test_approved_uncollected_entries_count_toward_queue_bound():
    mgr = EnrollmentManager(max_pending=2)
    first, _ = mgr.create("a", (), None, None)
    second, _ = mgr.create("b", (), None, None)
    mgr.approve(first.request_id, access={})
    mgr.approve(second.request_id, access={})
    assert [r.status for r in mgr.list_pending()] == [APPROVED, APPROVED]
    with pytest.raises(EnrollmentQueueFull):
        mgr.create("c", (), None, None)
    # Denying an uncollected approved entry releases its queue slot.
    mgr.deny(first.request_id)
    third, _ = mgr.create("c", (), None, None)
    assert third.status == "pending"


def test_expiry_drops_pending(monkeypatch):
    mgr = EnrollmentManager(ttl=0.01)
    pending, _ = mgr.create("ci", (), None, None)
    time.sleep(0.02)
    assert pending.request_id not in {r.request_id for r in mgr.list_pending()}


def test_pending_enrollment_has_no_job_limits_field():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", ("hal",), None, None)
    # The unauthenticated request path never grants quota.
    assert not hasattr(pending, "job_limits")


def test_approve_requires_access_tree():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", ("hal",), None, None)
    with pytest.raises(EnrollmentError, match="access grants are required"):
        mgr.approve(pending.request_id)
    assert pending.status == "pending"
    assert pending.access is None


def test_approve_rejects_removed_legacy_grant_keywords():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", ("hal",), None, None)
    for legacy in (
        {"job_limits": {"hal": 1}},
        {"allowed_queues": {"hal": ["short"]}},
        {"queue_limits": {"hal": {"short": 1}}},
        {"slurm_discovery": {"hal": ["q"]}},
        {"slurm_tests": {"hal": ["q"]}},
        {"shared_create": {"hal": True}},
    ):
        with pytest.raises(TypeError):
            mgr.approve(pending.request_id, **legacy)
    assert pending.status == "pending"


# -- Slurm grant approval and authority preconditions (C02 / E01) -------------

def test_e01_denial_is_terminal_and_discards_undelivered_token():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", ("hal",), None, None)
    mgr.approve(pending.request_id, access={})
    assert pending.token
    # Denying an approved-but-uncollected request must not hand out its token.
    mgr.deny(pending.request_id)
    assert pending.status == DENIED
    assert pending.token is None
    assert mgr.consume(pending) is None
    assert pending.status == DENIED
    with pytest.raises(EnrollmentError):
        mgr.approve(pending.request_id, access={})
    assert pending.status == DENIED


def test_e01_denied_request_persists_across_lookup_and_cannot_be_approved():
    mgr = EnrollmentManager()
    pending, secret = mgr.create("ci", ("hal",), None, None)
    mgr.deny(pending.request_id)
    assert mgr.get(pending.request_id, secret).status == DENIED
    assert mgr.get_by_id(pending.request_id).status == DENIED
    # Denied requests stay observable through their poll secret but are not
    # returned as pending operator work.
    assert mgr.list_pending() == []
    with pytest.raises(EnrollmentError):
        mgr.approve(pending.request_id, access={"hal": {}})
    assert pending.status == DENIED
    assert pending.access is None
    assert not hasattr(pending, "allowed_queues")
    # A consumed request keeps its terminal state when denied.
    other, _ = mgr.create("ci2", (), None, None)
    mgr.approve(other.request_id, access={})
    assert mgr.consume(other) is not None
    mgr.deny(other.request_id)
    assert other.status == "consumed"


def test_c02_multiple_pending_enrollments_are_independent():
    mgr = EnrollmentManager()
    first, _ = mgr.create("alpha", ("rosi",), None, "10.0.0.1")
    second, _ = mgr.create("beta", ("rosi",), None, "10.0.0.2")
    third, _ = mgr.create("gamma", ("rosi",), None, "10.0.0.3")
    access = {"rosi": {"max-jobs": 1, "shared-create": False}}
    other_access = {"rosi": {"max-jobs": 2, "shared-create": True}}
    mgr.approve(first.request_id, access=access)
    mgr.approve(second.request_id, access=other_access)
    mgr.deny(third.request_id)
    assert first.status == APPROVED
    assert second.status == APPROVED
    assert first.access == access
    assert second.access == other_access
    assert first.access is not second.access
    assert first.token
    assert second.token
    assert first.token != second.token
    assert third.status == DENIED
    assert third.access is None
    assert third.token is None
    # Denying one request leaves the approved requests and their tokens intact.
    assert first.status == APPROVED
    assert second.status == APPROVED
    for duplicate in ("alpha", "beta"):
        with pytest.raises(EnrollmentError):
            mgr.create(duplicate, (), None, None)
    first_token, second_token = first.token, second.token
    assert mgr.consume(first) == first_token
    assert mgr.consume(second) == second_token
    assert first_token != second_token
    assert first.status == "consumed"
    assert second.status == "consumed"


def test_c02_approve_without_grants_keeps_empty_grant_shape():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", ("hal",), None, None)
    mgr.approve(pending.request_id, access={})
    assert pending.status == APPROVED
    assert pending.access == {}
    assert pending.client_grant_kwargs() == {
        "access": {},
        "resource_limits": {},
    }


# -- config v2 access-tree approval -------------------------------------------

def _v2_access():
    return {
        "rosi": {
            "max-jobs": 2,
            "shared-create": True,
            "environment-limits": {"development": 1},
            "queues": {
                "gpu-v100": {
                    "environments": ["development", "benchmark"],
                    "max-jobs": 2,
                    "test": False,
                    "associations": False,
                    "shared-use": True,
                },
                "cpu-new": {},
            },
        }
    }


def test_approve_v2_access_tree_sets_grants_without_legacy_fields():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("newci", ("rosi",), "New CI", "10.0.0.1")
    assert pending.access is None
    assert pending.client_grant_kwargs() == {}
    mgr.approve(
        pending.request_id,
        access=_v2_access(),
        resource_limits={"rosi-site": {"max-active-jobs": 1}},
    )
    assert pending.status == APPROVED
    assert pending.token
    for removed in (
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "shared_create",
    ):
        assert not hasattr(pending, removed)
    assert pending.resource_limits == {"rosi-site": {"max-active-jobs": 1}}
    assert pending.access == {
        "rosi": {
            "max-jobs": 2,
            "shared-create": True,
            "environment-limits": {"development": 1},
            "queues": {
                "cpu-new": {},
                "gpu-v100": {
                    "environments": ["development", "benchmark"],
                    "max-jobs": 2,
                    "test": False,
                    "associations": False,
                    "shared-use": True,
                },
            },
        }
    }
    kwargs = pending.client_grant_kwargs()
    assert set(kwargs) == {"access", "resource_limits"}
    assert kwargs["access"] == pending.access
    assert kwargs["resource_limits"] == {"rosi-site": {"max-active-jobs": 1}}
    # Copies are detached from pending state.
    kwargs["access"]["rosi"]["queues"]["gpu-v100"]["environments"].append("other")
    kwargs["access"]["rosi"]["queues"]["hidden"] = {}
    kwargs["resource_limits"]["rosi-site"]["max-active-jobs"] = 9
    assert pending.access["rosi"]["queues"]["gpu-v100"]["environments"] == [
        "development",
        "benchmark",
    ]
    assert "hidden" not in pending.access["rosi"]["queues"]
    assert pending.resource_limits["rosi-site"]["max-active-jobs"] == 1


def test_approve_v2_resource_limits_normalizes_memory_quantities():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("memci", ("rosi",), None, None)
    mgr.approve(
        pending.request_id,
        access={"rosi": {"max-jobs": 1}},
        resource_limits={
            "rosi-site": {
                "max-total-memory": "512000M",
                "max-active-jobs": 2,
            }
        },
    )
    assert pending.status == APPROVED
    assert pending.resource_limits == {
        "rosi-site": {"max-total-memory": 512000, "max-active-jobs": 2}
    }
    assert pending.client_grant_kwargs()["resource_limits"] == {
        "rosi-site": {"max-total-memory": 512000, "max-active-jobs": 2}
    }


def test_approve_v2_resource_limits_rejects_invalid_memory_and_dimensions():
    mgr = EnrollmentManager()
    for index, bad in enumerate(("512000Xs", "1.5M", -1, "not-a-memory", True)):
        pending, _ = mgr.create(f"bad{index}", ("rosi",), None, None)
        with pytest.raises(EnrollmentError):
            mgr.approve(
                pending.request_id,
                access={"rosi": {"max-jobs": 1}},
                resource_limits={"rosi-site": {"max-total-memory": bad}},
            )
        assert pending.status == "pending"
        assert pending.access is None
    pending, _ = mgr.create("baddim", ("rosi",), None, None)
    with pytest.raises(EnrollmentError):
        mgr.approve(
            pending.request_id,
            access={"rosi": {"max-jobs": 1}},
            resource_limits={"rosi-site": {"max-active-jobs": "2"}},
        )


def test_approve_v2_access_empty_tree_grants_nothing():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("newci", (), None, None)
    mgr.approve(pending.request_id, access={})
    assert pending.status == APPROVED
    assert pending.access == {}
    assert pending.client_grant_kwargs() == {
        "access": {},
        "resource_limits": {},
    }


def test_approve_v2_access_normalizes_underscore_and_dotted_aliases():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("newci", ("site.dev",), None, None)
    mgr.approve(
        pending.request_id,
        access={
            "site.dev": {
                "max_jobs": 1,
                "shared_create": False,
                "environment_limits": {"env.one": 2},
                "queues": {
                    "q.one": {
                        "environments": ["env.one", "env-two"],
                        "max_jobs": 1,
                        "test": True,
                        "associations": True,
                        "shared_use": True,
                    }
                },
            }
        },
    )
    assert pending.access == {
        "site.dev": {
            "max-jobs": 1,
            "shared-create": False,
            "environment-limits": {"env.one": 2},
            "queues": {
                "q.one": {
                    "environments": ["env.one", "env-two"],
                    "max-jobs": 1,
                    "test": True,
                    "associations": True,
                    "shared-use": True,
                }
            },
        }
    }


@pytest.mark.parametrize(
    "bad_access",
    [
        ["rosi"],
        {"*": {}},
        {"rosi": []},
        {"rosi": {"max-jobs": -1}},
        {"rosi": {"max-jobs": True}},
        {"rosi": {"max-jobs": "2"}},
        {"rosi": {"shared-create": "yes"}},
        {"rosi": {"shared-create": 1}},
        {"rosi": {"max_jobs": 1, "max-jobs": 2}},
        {"rosi": {"unknown": True}},
        {"rosi": {"environment-limits": {"development": -1}}},
        {"rosi": {"environment-limits": {"development": True}}},
        {"rosi": {"environment-limits": {"*": 1}}},
        {"rosi": {"queues": []}},
        {"rosi": {"queues": {"*": {}}}},
        {"rosi": {"queues": {"gpu-v100": []}}},
        {"rosi": {"queues": {"gpu-v100": {"environments": "development"}}}},
        {"rosi": {"queues": {"gpu-v100": {"environments": [1]}}}},
        {"rosi": {"queues": {"gpu-v100": {"environments": ["dev", "dev"]}}}},
        {"rosi": {"queues": {"gpu-v100": {"environments": ["*"]}}}},
        {"rosi": {"queues": {"gpu-v100": {"max-jobs": -1}}}},
        {"rosi": {"queues": {"gpu-v100": {"max-jobs": True}}}},
        {"rosi": {"queues": {"gpu-v100": {"max-jobs": None}}}},
        {"rosi": {"queues": {"gpu-v100": {"test": "yes"}}}},
        {"rosi": {"queues": {"gpu-v100": {"associations": 1}}}},
        {"rosi": {"queues": {"gpu-v100": {"shared-use": "true"}}}},
        {"rosi": {"queues": {"gpu-v100": {"shared_use": True, "shared-use": False}}}},
        {"rosi": {"queues": {"gpu-v100": {"environment": ["development"]}}}},
    ],
)
def test_approve_v2_access_invalid_shape_fails_atomically(bad_access):
    mgr = EnrollmentManager()
    pending, _ = mgr.create("newci", ("rosi",), None, None)
    with pytest.raises(EnrollmentError):
        mgr.approve(pending.request_id, access=bad_access)
    assert pending.status == "pending"
    assert pending.token is None
    assert pending.access is None
    assert pending.resource_limits == {}
    for removed in (
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "shared_create",
    ):
        assert not hasattr(pending, removed)
    # A subsequent valid approval still works.
    mgr.approve(pending.request_id, access={"rosi": {"max-jobs": 1}})
    assert pending.status == APPROVED


@pytest.mark.parametrize(
    "legacy_kwargs",
    [
        {"job_limits": {"rosi": 1}},
        {"allowed_queues": {"rosi": ["short"]}},
        {"queue_limits": {"rosi": {"short": 1}}},
        {"slurm_discovery": {"rosi": ["gpu-debug"]}},
        {"slurm_tests": {"rosi": ["gpu-long"]}},
        {"shared_create": {"rosi": True}},
        {"job_limits": {}, "allowed_queues": {}},
    ],
)
def test_approve_v2_access_rejects_removed_legacy_fields(legacy_kwargs):
    mgr = EnrollmentManager()
    pending, _ = mgr.create("newci", ("rosi",), None, None)
    with pytest.raises(TypeError):
        mgr.approve(pending.request_id, access={"rosi": {}}, **legacy_kwargs)
    assert pending.status == "pending"
    assert pending.token is None
    assert pending.access is None
    assert pending.resource_limits == {}
    assert not hasattr(pending, "allowed_queues")


def test_approve_legacy_arguments_rejected_before_state_change():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("legacy", ("rosi",), None, None)
    with pytest.raises(TypeError):
        mgr.approve(pending.request_id, allowed_queues={"rosi": ["short"]})
    assert pending.status == "pending"
    assert pending.token is None
    assert pending.access is None
    with pytest.raises(TypeError):
        mgr.approve(pending.request_id, job_limits={"rosi": 1})
    assert pending.status == "pending"
    assert pending.access is None
    # Re-approving an approved request is rejected without changing it.
    mgr.approve(pending.request_id, access={"rosi": {"max-jobs": 1}})
    assert pending.status == APPROVED
    token = pending.token
    with pytest.raises(EnrollmentError):
        mgr.approve(pending.request_id, access={"rosi": {"max-jobs": 2}})
    assert pending.status == APPROVED
    assert pending.token == token
    assert pending.access == {"rosi": {"max-jobs": 1}}


def test_v2_pending_creates_no_authority_and_terminal_states_preserved():
    mgr = EnrollmentManager()
    pending, secret = mgr.create("newci", ("rosi",), None, None)
    assert pending.access is None
    assert mgr.consume(pending) is None
    mgr.deny(pending.request_id)
    assert pending.status == DENIED
    assert pending.token is None
    with pytest.raises(EnrollmentError):
        mgr.approve(pending.request_id, access={"rosi": {"max-jobs": 1}})
    assert pending.access is None

    approved, _ = mgr.create("ci2", ("rosi",), None, None)
    mgr.approve(approved.request_id, access={"rosi": {"max-jobs": 1}})
    assert mgr.consume(approved) is not None
    assert mgr.consume(approved) is None
    other, _ = mgr.create("ci3", ("rosi",), None, None)
    mgr.approve(other.request_id, access={"rosi": {"max-jobs": 1}})
    assert other.token
    mgr.deny(other.request_id)
    assert other.status == DENIED and other.token is None
    assert mgr.consume(other) is None


# -- enrollment id CLI-safety regressions ------------------------------------

def test_generated_request_ids_never_start_with_dash():
    mgr = EnrollmentManager(max_pending=250)
    ids = [
        mgr.create(f"client-{i}", (), None, None)[0].request_id
        for i in range(200)
    ]
    assert all(not rid.startswith("-") for rid in ids)
    assert all(len(rid) == 12 for rid in ids)
    assert len(set(ids)) == len(ids)


def test_request_id_generation_rerolls_leading_dash(monkeypatch):
    import compute_mcp.enrollment as enrollment_module

    generated = iter(["-bad-id-0000", "safe-id-0001"])

    def fake_new_token(nbytes=32):
        if nbytes == 9:
            return next(generated)
        return "poll-secret"

    monkeypatch.setattr(enrollment_module, "new_token", fake_new_token)
    mgr = EnrollmentManager()
    pending, secret = mgr.create("ci", (), None, None)
    assert pending.request_id == "safe-id-0001"
    assert secret == "poll-secret"


def test_request_id_generation_rerolls_collision(monkeypatch):
    import compute_mcp.enrollment as enrollment_module

    generated = iter(["dup-id-00001", "dup-id-00001", "fresh-id-001"])

    def fake_new_token(nbytes=32):
        if nbytes == 9:
            return next(generated)
        return f"poll-secret-{nbytes}"

    monkeypatch.setattr(enrollment_module, "new_token", fake_new_token)
    mgr = EnrollmentManager()
    first, _ = mgr.create("ci", (), None, None)
    second, _ = mgr.create("ci2", (), None, None)
    assert first.request_id == "dup-id-00001"
    assert second.request_id == "fresh-id-001"


def test_legacy_request_id_starting_with_dash_is_readable_and_approvable():
    from compute_mcp.enrollment import PendingEnrollment, hash_token

    mgr = EnrollmentManager()
    legacy = PendingEnrollment(
        request_id="-legacy_req1",
        client_id="ci",
        targets=(),
        label=None,
        source=None,
        created_at=time.time(),
        expires_at=time.time() + 60,
        secret_hash=hash_token("secret"),
    )
    mgr._requests[legacy.request_id] = legacy
    assert mgr.get_by_id("-legacy_req1") is legacy
    assert mgr.get("-legacy_req1", "secret") is legacy
    mgr.approve("-legacy_req1", access={})
    assert legacy.status == APPROVED


def test_unknown_request_id_with_leading_dash_error_unchanged():
    mgr = EnrollmentManager()
    with pytest.raises(EnrollmentError, match="unknown enrollment request"):
        mgr.approve("-unknown_id")


def test_enrollment_never_accepts_or_sets_admin():
    mgr = EnrollmentManager()
    with pytest.raises(TypeError):
        mgr.create("ci", ("*",), None, None, admin=True)  # type: ignore[call-arg]
    pending, _ = mgr.create("ci", ("*",), None, None)
    assert not hasattr(pending, "admin")
    with pytest.raises(TypeError):
        mgr.approve(pending.request_id, admin=True)  # type: ignore[call-arg]
    mgr.approve(pending.request_id, access={})
    assert pending.targets == ("*",)
    assert not hasattr(pending, "admin")


def test_approve_v2_resource_limits_rejects_typos_and_unbounded_values():
    from compute_mcp.config import MAX_POLICY_COUNT

    mgr = EnrollmentManager()
    pending, _secret = mgr.create("limitci", ("rosi",), None, None)
    pending.access = {"rosi": {"max-jobs": 1}}
    pending.token = None
    cases = (
        {"rosi-site": {"max-active-job": 1}},
        {"rosi-site": {"max-total-nodes": MAX_POLICY_COUNT + 1}},
        {"rosi-site": {"max-total-gpus": 1 << 63}},
        {"rosi-site": {"max-total-cpus": -1}},
        {"rosi-site": {"max-total-memory": "not-a-memory"}},
        {"rosi-site": {"max-total-memory": 2**63}},
        {"bad pool": {"max-active-jobs": 1}},
    )
    for resource_limits in cases:
        with pytest.raises(EnrollmentError):
            mgr.approve(
                pending.request_id,
                access={"rosi": {"max-jobs": 1}},
                resource_limits=resource_limits,
            )
        assert pending.status == "pending"
        assert pending.token is None
        assert pending.resource_limits == {}
        assert pending.access == {"rosi": {"max-jobs": 1}}

    # All five config dimensions and exact memory remain accepted at bounds.
    mgr.approve(
        pending.request_id,
        access={"rosi": {"max-jobs": 1}},
        resource_limits={
            "rosi-site": {
                "max-active-jobs": MAX_POLICY_COUNT,
                "max-total-nodes": 0,
                "max-total-gpus": 0,
                "max-total-cpus": 0,
                "max-total-memory": "512M",
            }
        },
    )
    assert pending.status == "approved"
    assert pending.resource_limits["rosi-site"] == {
        "max-active-jobs": MAX_POLICY_COUNT,
        "max-total-nodes": 0,
        "max-total-gpus": 0,
        "max-total-cpus": 0,
        "max-total-memory": 512,
    }


# -- terminal history bounding and live pending listing ----------------------

def test_terminal_entries_are_bounded_and_not_listed_as_pending():
    mgr = EnrollmentManager(max_pending=2)
    for index in range(12):
        pending, secret = mgr.create(f"deny-{index}", (), None, None)
        assert [r.request_id for r in mgr.list_pending()] == [
            pending.request_id
        ]
        mgr.deny(pending.request_id)
        assert mgr.list_pending() == []
        # The latest terminal status remains observable for a poll.
        if index == 11:
            assert mgr.get(pending.request_id, secret).status == DENIED
        assert len(mgr._requests) <= 2
    for index in range(12):
        pending, secret = mgr.create(f"consume-{index}", (), None, None)
        mgr.approve(pending.request_id, access={})
        assert [r.request_id for r in mgr.list_pending()] == [
            pending.request_id
        ]
        assert mgr.consume(pending) is not None
        assert mgr.list_pending() == []
        if index == 11:
            assert mgr.get(pending.request_id, secret).status == "consumed"
        assert len(mgr._requests) <= 2


def test_approved_request_is_live_with_status_and_claim_blocks_deny():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", ("hal",), None, None)
    mgr.approve(pending.request_id, access={})
    live = mgr.list_pending()
    assert [r.request_id for r in live] == [pending.request_id]
    assert live[0].status == APPROVED

    other, _ = mgr.create("ci2", ("hal",), None, None)
    claimed = mgr.claim(other.request_id)
    assert claimed is other
    with pytest.raises(EnrollmentError):
        mgr.claim(other.request_id)
    with pytest.raises(EnrollmentError):
        mgr.deny(other.request_id)
    mgr.release_claim(other.request_id)
    assert mgr.deny(other.request_id).status == DENIED


def test_expired_terminal_history_is_pollable_and_bounded(monkeypatch):
    import compute_mcp.enrollment as enrollment_module

    class Clock:
        now = 1000.0

        @classmethod
        def time(cls):
            return cls.now

    monkeypatch.setattr(enrollment_module, "time", Clock)
    mgr = EnrollmentManager(ttl=10.0, max_pending=2)
    first, first_secret = mgr.create("first", (), None, None)
    Clock.now = 1001.0
    second, second_secret = mgr.create("second", (), None, None)
    Clock.now = 1012.0
    got = mgr.get(first.request_id, first_secret)
    assert got.status == "expired"
    assert got.token is None
    assert mgr.get_by_id(second.request_id).status == "expired"
    assert mgr.get(second.request_id, second_secret).status == "expired"
    assert mgr.list_pending() == []
    # Expired history is bounded: a new live request evicts the oldest
    # terminal entry while the newest expired status remains pollable.
    Clock.now = 1013.0
    mgr.create("third", (), None, None)
    with pytest.raises(EnrollmentError):
        mgr.get(first.request_id, first_secret)
    assert mgr.get(second.request_id, second_secret).status == "expired"
    assert len(mgr._requests) <= 2


def test_approved_enrollment_does_not_expire_into_orphaned_grant(monkeypatch):
    import compute_mcp.enrollment as enrollment_module

    class Clock:
        now = 2000.0

        @classmethod
        def time(cls):
            return cls.now

    monkeypatch.setattr(enrollment_module, "time", Clock)
    mgr = EnrollmentManager(ttl=10.0)
    pending, secret = mgr.create("ci", ("hal",), None, None)
    mgr.approve(pending.request_id, access={"hal": {"max-jobs": 1}})
    token = pending.token
    assert token
    # Approval persists a grant; the request must stay revocable/collectible
    # past enroll_ttl instead of turning EXPIRED and losing deny cleanup.
    Clock.now = 2001.0 + 10.0
    assert pending.is_expired()
    assert mgr.get_by_id(pending.request_id).status == APPROVED
    assert mgr.get(pending.request_id, secret).status == APPROVED
    assert [r.request_id for r in mgr.list_pending()] == [pending.request_id]
    assert mgr.consume(pending) == token
    assert pending.status == "consumed"


def test_approved_enrollment_past_ttl_can_still_be_denied_for_cleanup(monkeypatch):
    import compute_mcp.enrollment as enrollment_module

    class Clock:
        now = 3000.0

        @classmethod
        def time(cls):
            return cls.now

    monkeypatch.setattr(enrollment_module, "time", Clock)
    mgr = EnrollmentManager(ttl=10.0)
    pending, _ = mgr.create("ci", ("hal",), None, None)
    mgr.approve(pending.request_id, access={"hal": {"max-jobs": 1}})
    assert pending.token
    Clock.now = 3001.0 + 10.0
    assert mgr.get_by_id(pending.request_id).status == APPROVED
    assert mgr.begin_deny(pending.request_id) is pending
    # The gateway deny path uses begin_deny/finish_deny after _expire(); the
    # approved request must still reach DENIED so its config grant is removed.
    denied = mgr.finish_deny(pending.request_id)
    assert denied.status == DENIED
    assert denied.token is None
    assert mgr.consume(denied) is None


def test_pending_enrollment_still_expires_cleanly_after_ttl(monkeypatch):
    import compute_mcp.enrollment as enrollment_module

    class Clock:
        now = 4000.0

        @classmethod
        def time(cls):
            return cls.now

    monkeypatch.setattr(enrollment_module, "time", Clock)
    mgr = EnrollmentManager(ttl=10.0)
    pending, secret = mgr.create("ci", ("hal",), None, None)
    Clock.now = 4001.0 + 10.0
    gone = mgr.get(pending.request_id, secret)
    assert gone.status == "expired"
    assert gone.token is None
    assert gone.access is None
    assert mgr.list_pending() == []
    with pytest.raises(EnrollmentError):
        mgr.approve(pending.request_id, access={})


def test_reapproval_of_approved_or_consumed_preserves_grants_and_claim():
    mgr = EnrollmentManager()
    pending, _ = mgr.create("ci", ("rosi",), None, None)
    original_access = {"rosi": {"max-jobs": 1}}
    original_limits = {"rosi-site": {"max-active-jobs": 1}}
    mgr.approve(
        pending.request_id,
        access=original_access,
        resource_limits=original_limits,
    )
    token = pending.token
    assert token
    # Simulate an in-flight denial reservation; re-approval must not release it.
    assert mgr.begin_deny(pending.request_id) is pending
    assert pending.request_id in mgr._claimed
    with pytest.raises(EnrollmentError):
        mgr.approve(
            pending.request_id,
            access={"rosi": {"max-jobs": 9}},
            resource_limits={"rosi-site": {"max-active-jobs": 9}},
        )
    assert pending.status == APPROVED
    assert pending.token == token
    assert pending.access == original_access
    assert pending.resource_limits == original_limits
    assert pending.request_id in mgr._claimed
    mgr.abort_deny(pending.request_id)
    assert pending.request_id not in mgr._claimed

    assert mgr.consume(pending) == token
    assert pending.status == "consumed"
    with pytest.raises(EnrollmentError):
        mgr.approve(
            pending.request_id,
            access={"rosi": {"max-jobs": 9}},
            resource_limits={"rosi-site": {"max-active-jobs": 9}},
        )
    assert pending.status == "consumed"
    assert pending.token is None
    assert pending.access == original_access
    assert pending.resource_limits == original_limits
    assert pending.request_id not in mgr._claimed
