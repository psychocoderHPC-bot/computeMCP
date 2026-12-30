# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Focused tests for queue-gated Slurm placement overrides.

Covers the closed queue placement policy, native hostlist/constraint grammar,
operator constraint AND composition, digest/quota invariants, shared/preset/
draft/test rejection, sbatch-only rendering, helper parity and fail-closed
capability checks.
"""

from __future__ import annotations

import dataclasses
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

from compute_mcp import bundle as bundle_module
from compute_mcp import placement as placement_module
from compute_mcp.bundle import (
    SlurmOpsTransport,
    TestConstraints,
    TestOnlyRequest,
    load_bundle_manifest,
)
from compute_mcp.config import ConfigError, parse_config
from compute_mcp.control import _parse_overrides as parse_cli_overrides
from compute_mcp.gateway import Gateway
from compute_mcp.slurm_cli import validate_overrides
from compute_mcp.slurm_draft import validate_sbatch_test_request
from compute_mcp.slurm_policy import (
    PlanInput,
    PlanInvalid,
    PolicyError,
    load_policy_snapshot,
    resolve_effective_plan,
)
from test_config_v2 import _v2_raw

HELPER_PATH = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
    / "computemcp-slurm-ops.py"
)


def _load_helper():
    spec = importlib.util.spec_from_file_location(
        "computemcp_slurm_ops_placement", str(HELPER_PATH)
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _raw_with_placement(
    *,
    allowed=("gpu", "v100"),
    nodelist=("gv001", "gv002"),
    excludable=("gv001", "gv003", "gv004"),
    sbatch_extra=None,
):
    raw = _v2_raw()
    if sbatch_extra:
        raw["targets"]["site"]["slurm"]["sbatch"].update(sbatch_extra)
    raw["targets"]["site"]["queues"]["q1"]["placement"] = {
        "allowed-constraints": list(allowed),
        "nodelist-nodes": list(nodelist),
        "excludable-nodes": list(excludable),
    }
    return raw


def _snapshot(raw):
    return load_policy_snapshot(parse_config(raw))


def _plan(snapshot, overrides, *, queue="q1", environment="dev", mode="preview", kind="private"):
    return resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="ci",
            target="site",
            kind=kind,
            queue=queue,
            environment=environment,
            overrides=overrides,
        ),
        mode=mode,
    )


def _placement_raw(placement):
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["placement"] = placement
    return raw


def _testable_raw(placement=None, *, sbatch_extra=None):
    raw = _raw_with_placement(sbatch_extra=sbatch_extra)
    raw["targets"]["site"]["queues"]["q1"]["test"] = {
        "pairs": [{"account": "acct", "qos": "normal"}],
        "max-nodes": 2,
        "max-gpus-per-node": 4,
        "max-cpus-per-node": 48,
        "max-mem-per-node": "300000M",
        "max-time": "02:00:00",
        "max-attempts-per-draft": 5,
        "min-interval-seconds": 0,
    }
    raw["clients"]["ci"]["access"]["site"]["queues"]["q1"]["test"] = True
    if placement is not None:
        raw["targets"]["site"]["queues"]["q1"]["placement"] = placement
    return raw


def test_queue_placement_policy_absent_allows_and_empty_denies_overrides():
    snap = _snapshot(_v2_raw())
    queue = snap.targets["site"].queues["q1"]
    assert queue.placement.mode == "allow"
    assert queue.placement.allowed_constraints is None
    assert queue.placement.nodelist_nodes is None
    assert queue.placement.excludable_nodes is None
    # Any grammar-valid override is accepted when the placement table is absent.
    assert "--constraint=gpu|v100" in _plan(
        snap, {"constraint": "gpu|v100"}
    ).rendered.sbatch_argv
    assert "--exclude=gv001" in _plan(
        snap, {"exclude": "gv001"}
    ).rendered.sbatch_argv
    assert "--nodelist=gv001" in _plan(
        snap, {"nodelist": "gv001"}
    ).rendered.sbatch_argv

    # Grammar, bounds and plan invariants still apply without an allowlist.
    with pytest.raises(PolicyError):
        _plan(snap, {"constraint": "gpu;evil"})
    with pytest.raises(PolicyError):
        _plan(snap, {"exclude": "gv*"})
    with pytest.raises(PlanInvalid, match="cannot be combined"):
        _plan(snap, {"exclude": "gv001", "nodelist": "gv001"})
    with pytest.raises(PlanInvalid, match="effective node count"):
        _plan(snap, {"nodelist": "gv001,gv002"})

    # Allow mode per-key opt-out: an explicit empty list denies only that key.
    snap_optout = _snapshot(
        _placement_raw({"mode": "allow", "allowed-constraints": []})
    )
    with pytest.raises(PlanInvalid, match="not enabled"):
        _plan(snap_optout, {"constraint": "gpu"})
    assert "--exclude=gv001" in _plan(
        snap_optout, {"exclude": "gv001"}
    ).rendered.sbatch_argv
    assert "--nodelist=gv001" in _plan(
        snap_optout, {"nodelist": "gv001"}
    ).rendered.sbatch_argv

    snap_optout_hosts = _snapshot(
        _placement_raw(
            {"mode": "allow", "nodelist-nodes": [], "excludable-nodes": []}
        )
    )
    assert "--constraint=gpu" in _plan(
        snap_optout_hosts, {"constraint": "gpu"}
    ).rendered.sbatch_argv
    for override in ({"exclude": "gv001"}, {"nodelist": "gv001"}):
        with pytest.raises(PlanInvalid, match="not enabled"):
            _plan(snap_optout_hosts, override)

    assert _plan(_snapshot(_placement_raw({"mode": "allow"})), {"constraint": "gpu"})

    # A present table without mode keeps legacy #554 allowlist semantics.
    for placement in ({}, {"mode": "allowlist"}):
        snap_allowlist = _snapshot(_placement_raw(placement))
        assert snap_allowlist.targets["site"].queues["q1"].placement.mode == "allowlist"
        for override in (
            {"constraint": "gpu"},
            {"exclude": "gv001"},
            {"nodelist": "gv001"},
        ):
            with pytest.raises(PlanInvalid, match="not enabled"):
                _plan(snap_allowlist, override)

    for placement in (
        {
            "allowed-constraints": [],
            "excludable-nodes": ["gv001"],
        },
        {
            "mode": "allowlist",
            "allowed-constraints": [],
            "excludable-nodes": ["gv001"],
        },
    ):
        snap_partial = _snapshot(_placement_raw(placement))
        with pytest.raises(PlanInvalid, match="not enabled"):
            _plan(snap_partial, {"constraint": "gpu"})
        assert "--exclude=gv001" in _plan(
            snap_partial, {"exclude": "gv001"}
        ).rendered.sbatch_argv
        with pytest.raises(PlanInvalid, match="not approved"):
            _plan(snap_partial, {"exclude": "gv002"})
        with pytest.raises(PlanInvalid, match="not enabled"):
            _plan(snap_partial, {"nodelist": "gv001"})

    for placement in (
        {"allowed-constraints": ["gpu"]},
        {"mode": "allowlist", "allowed-constraints": ["gpu"]},
    ):
        snap_constraint = _snapshot(_placement_raw(placement))
        assert "--constraint=gpu" in _plan(
            snap_constraint, {"constraint": "gpu"}
        ).rendered.sbatch_argv
        with pytest.raises(PlanInvalid, match="unapproved"):
            _plan(snap_constraint, {"constraint": "v100"})
        with pytest.raises(PlanInvalid, match="not enabled"):
            _plan(snap_constraint, {"exclude": "gv003"})
        with pytest.raises(PlanInvalid, match="not enabled"):
            _plan(snap_constraint, {"nodelist": "gv003"})

    # Deny mode rejects all three overrides even with lists absent or empty.
    for placement in (
        {"mode": "deny"},
        {"mode": "deny", "allowed-constraints": [], "nodelist-nodes": []},
    ):
        snap_deny = _snapshot(_placement_raw(placement))
        assert snap_deny.targets["site"].queues["q1"].placement.mode == "deny"
        for override in (
            {"constraint": "gpu"},
            {"exclude": "gv001"},
            {"nodelist": "gv001"},
        ):
            with pytest.raises(PlanInvalid, match="not enabled"):
                _plan(snap_deny, override)

    # Closed mode enum and mode/list compatibility errors.
    for bad_placement, expected in (
        ({"mode": "ALLOW"}, "must be one of"),
        ({"mode": "off"}, "must be one of"),
        ({"mode": 1}, "must be one of"),
        (
            {"mode": "allow", "allowed-constraints": ["gpu"]},
            "use mode 'allowlist'",
        ),
        (
            {"mode": "deny", "excludable-nodes": ["gv001"]},
            "does not accept non-empty",
        ),
    ):
        with pytest.raises(ConfigError, match=expected):
            parse_config(_placement_raw(bad_placement))

    with pytest.raises(ConfigError) as item_error:
        parse_config(_placement_raw({"allowed-constraints": ["bad atom!"]}))
    message = str(item_error.value)
    assert message.startswith(
        "[targets.site.queues.q1.placement.allowed-constraints]:"
    )
    assert "[targets.site.queues.q1.placement]: [" not in message


def test_queue_placement_policy_closed_schema_and_canonical_revision():
    raw = _raw_with_placement(
        allowed=("v100", "gpu"),
        nodelist=("gv002", "gv001"),
        excludable=("gv004", "gv003", "gv001"),
    )
    cfg = parse_config(raw)
    snap = load_policy_snapshot(cfg)
    queue = snap.targets["site"].queues["q1"]
    assert queue.placement.mode == "allowlist"
    assert queue.placement.allowed_constraints == ("gpu", "v100")
    assert queue.placement.nodelist_nodes == ("gv001", "gv002")
    assert queue.placement.excludable_nodes == ("gv001", "gv003", "gv004")
    reordered = _raw_with_placement(
        allowed=("gpu", "v100"),
        nodelist=("gv001", "gv002"),
        excludable=("gv001", "gv003", "gv004"),
    )
    assert load_policy_snapshot(parse_config(reordered)).revision == snap.revision
    changed = _raw_with_placement(allowed=("gpu",))
    assert load_policy_snapshot(parse_config(changed)).revision != snap.revision

    for bad_placement, expected in (
        ({"unknown": []}, "unknown key"),
        ({"allowed-constraints": "gpu"}, "array"),
        ({"allowed-constraints": ["gpu", "gpu"]}, "duplicate"),
        ({"allowed-constraints": ["gpu&v100"]}, "valid feature atom"),
        ({"nodelist-nodes": ["gv[001-002]"]}, "valid literal host name"),
        ({"excludable-nodes": ["none"]}, "special token"),
        ({"nodelist-nodes": ["gv*"]}, "valid literal host name"),
        ({"mode": "invalid"}, "must be one of"),
    ):
        bad = _v2_raw()
        bad["targets"]["site"]["queues"]["q1"]["placement"] = bad_placement
        with pytest.raises(ConfigError, match=expected):
            parse_config(bad)

    # Queue-local environments cannot smuggle placement policy.
    env_raw = _raw_with_placement()
    env_raw["targets"]["site"]["queues"]["q1"]["environments"]["dev"][
        "placement"
    ] = {"allowed-constraints": ["gpu"]}
    with pytest.raises(ConfigError):
        parse_config(env_raw)


def test_placement_overrides_parse_canonicalize_and_render_sbatch_only():
    snap = _snapshot(_raw_with_placement())
    base = _plan(snap, {})
    constraint = _plan(snap, {"constraint": "(gpu|v100)&gpu"})
    assert "--constraint=(gpu|v100)&gpu" in constraint.rendered.sbatch_argv
    assert all("constraint" not in arg for arg in constraint.rendered.srun_argv)
    assert constraint.resources == base.resources

    nodelist = _plan(snap, {"nodelist": "gv[001-002]", "nodes": 2})
    assert "--nodelist=gv001,gv002" in nodelist.rendered.sbatch_argv
    assert nodelist.resources.nodes == 2
    assert all("nodelist" not in arg for arg in nodelist.rendered.srun_argv)

    exclude = _plan(snap, {"exclude": "gv[003-004]"})
    assert "--exclude=gv003,gv004" in exclude.rendered.sbatch_argv
    assert all("exclude" not in arg for arg in exclude.rendered.srun_argv)

    combined = _plan(
        snap, {"constraint": "gpu", "exclude": "gv003"}
    )
    assert "--constraint=gpu" in combined.rendered.sbatch_argv
    assert "--exclude=gv003" in combined.rendered.sbatch_argv


@pytest.mark.parametrize(
    "override",
    [
        {"nodelist": "gv001", "nodes": 2},
        {"nodelist": "gv001,gv002"},
        {"nodelist": "gv[001-003]", "nodes": 2},
        {"nodelist": "gv003", "nodes": 1},
        {"exclude": "gv002"},
        {"exclude": "gv001,gv002"},
        {"exclude": "gv[003-006]"},
        {"exclude": "gv003", "nodelist": "gv001"},
    ],
)
def test_placement_approval_count_and_conflict_rejections(override):
    snap = _snapshot(_raw_with_placement())
    with pytest.raises((PlanInvalid, PolicyError)):
        _plan(snap, override)


@pytest.mark.parametrize(
    "bad_hostlist",
    [
        "",
        "gv001,",
        ",gv001",
        "gv001,,gv002",
        "none",
        "(null)",
        "unknown",
        "n/a",
        "gv*",
        "gv?",
        "gv001 gv002",
        "gv001;rm",
        "'gv001'",
        "gv001\"",
        "-gv001",
        "gv[002-001]",
        "gv[001-002",
        "gv001]",
        "gv001,gv[001-002]",
        "gv[0-256]",
        "gv[1-2:0]",
        "gv[1-2:1:2]",
        "gv[0000000000000000001-2]",
        "gv[" + ",".join(str(i) for i in range(65)) + "]",
        ",".join(f"gv{i:03d}" for i in range(65)),
        "g" * 129,
    ],
)
def test_placement_hostlist_grammar_rejections(bad_hostlist):
    with pytest.raises(placement_module.PlacementError):
        placement_module.canonical_hostlist(bad_hostlist)


def test_placement_hostlist_native_expansion_and_limits():
    assert placement_module.canonical_hostlist("gv[006-007]") == "gv006,gv007"
    assert placement_module.canonical_hostlist("gv[8-11]") == "gv10,gv11,gv8,gv9"
    assert placement_module.canonical_hostlist("rack[1-2]n[01-02]") == (
        "rack1n01,rack1n02,rack2n01,rack2n02"
    )
    assert placement_module.canonical_hostlist("gv[00-04:2]") == "gv00,gv02,gv04"
    with pytest.raises(placement_module.PlacementError):
        placement_module.canonical_hostlist("n" * 126 + "[1-5]")


@pytest.mark.parametrize(
    "bad_constraint",
    [
        "gpu, v100",
        "gpu,v100",
        "gpu&&v100",
        "gpu||v100",
        "()",
        "(gpu",
        "gpu)",
        "!gpu",
        "~gpu",
        "gpu*1",
        "[gpu|v100]",
        "gpu v100",
        "gpu;id",
        "'gpu'",
        "-gpu",
        "gpu:bad/atom",
        "(" * 17 + "gpu" + ")" * 17,
        "a" * 65,
        "gpu&" + "v100&" * 110 + "gpu",
    ],
)
def test_placement_constraint_grammar_rejections(bad_constraint):
    with pytest.raises(placement_module.PlacementError):
        placement_module.validate_constraint_expression(
            bad_constraint, frozenset({"gpu", "v100"})
        )


def test_placement_constraint_allowlist_and_syntax():
    snap = _snapshot(_raw_with_placement())
    with pytest.raises(PlanInvalid, match="unapproved"):
        _plan(snap, {"constraint": "gpu&a100"})
    with pytest.raises(PolicyError):
        _plan(snap, {"constraint": "gpu&&v100"})
    for value in ((1,), ["gpu"], {"x": "y"}, None):
        with pytest.raises(PolicyError):
            _plan(snap, {"constraint": value})
    with pytest.raises(PolicyError):
        _plan(snap, {"exclude": 123})
    with pytest.raises(PolicyError):
        _plan(snap, {"nodelist": True})
    for bad in ("none", "gv*", "gv001,gv001", "gv[002-001]"):
        with pytest.raises(PolicyError):
            _plan(snap, {"exclude": bad})


def test_operator_constraint_and_composition_and_option_conflicts():
    snap = _snapshot(
        _raw_with_placement(sbatch_extra={"constraint": "gpu"})
    )
    plan = _plan(snap, {"constraint": "v100"})
    assert "--constraint=(gpu)&(v100)" in plan.rendered.sbatch_argv

    # Unrepresentable operator composition is rejected, never replaced.
    snap_paren = _snapshot(
        _raw_with_placement(sbatch_extra={"constraint": "(gpu|v100)"})
    )
    with pytest.raises(PlanInvalid, match="cannot be combined"):
        _plan(snap_paren, {"constraint": "v100"})

    # Same-option operator exclude/nodelist is a hard conflict.
    for key, value in (("exclude", "gv003"), ("nodelist", "gv001")):
        raw = _raw_with_placement()
        raw["targets"]["site"]["slurm"]["sbatch"][key] = value
        snap_op = _snapshot(raw)
        with pytest.raises(PlanInvalid, match="conflicts with the configured"):
            _plan(snap_op, {key: value})


def test_default_allow_operator_composition_conflicts_and_rejections():
    # Absent placement table (default allow) keeps operator constraint
    # composition and same-option operator hostlist conflicts.
    raw = _v2_raw()
    raw["targets"]["site"]["slurm"]["sbatch"]["constraint"] = "gpu"
    snap = _snapshot(raw)
    assert snap.targets["site"].queues["q1"].placement.mode == "allow"
    plan = _plan(snap, {"constraint": "v100"})
    assert "--constraint=(gpu)&(v100)" in plan.rendered.sbatch_argv

    raw_paren = _v2_raw()
    raw_paren["targets"]["site"]["slurm"]["sbatch"]["constraint"] = "(gpu|v100)"
    with pytest.raises(PlanInvalid, match="cannot be combined"):
        _plan(_snapshot(raw_paren), {"constraint": "v100"})

    for key, value in (("exclude", "gv003"), ("nodelist", "gv001")):
        raw_conflict = _v2_raw()
        raw_conflict["targets"]["site"]["slurm"]["sbatch"][key] = value
        snap_conflict = _snapshot(raw_conflict)
        with pytest.raises(PlanInvalid, match="conflicts with the configured"):
            _plan(snap_conflict, {key: value})

    # Shared jobs, discovery-stub tests, drafts and preset aliases still reject
    # placement under the absent-table default.
    absent = _snapshot(_v2_raw())
    shared_raw = _v2_raw()
    shared_raw["targets"]["site"]["slurm"]["shared-queue"] = "q1"
    shared_raw["clients"]["ci"]["access"]["site"]["queues"]["q1"][
        "shared-use"
    ] = True
    shared_snap = _snapshot(shared_raw)
    with pytest.raises(PolicyError) as shared_exc:
        _plan(shared_snap, {"constraint": "gpu"}, kind="shared")
    assert shared_exc.value.code == "invalid_request"
    with pytest.raises(PolicyError, match="scheduler tests"):
        _plan(
            absent,
            {"constraint": "gpu"},
            queue="q-next",
            environment=None,
            mode="test",
        )
    from compute_mcp.slurm_cli import build_draft_body
    from compute_mcp.slurm_policy import _validate_alias_envelope

    accepted_queue_test = validate_sbatch_test_request(
        {"queue": "q1", "overrides": {"constraint": "gpu"}}
    )
    assert accepted_queue_test["overrides"] == {"constraint": "gpu"}
    with pytest.raises(Exception):
        build_draft_body("p1", "name", overrides={"constraint": "gpu"})
    with pytest.raises(PolicyError, match="preset aliases"):
        _validate_alias_envelope(
            PlanInput(
                principal="ci",
                target="alias",
                overrides={"constraint": "gpu"},
            )
        )


def test_placement_rejected_on_shared_stub_draft_and_alias_paths():
    snap = _snapshot(_testable_raw())
    with pytest.raises(PolicyError):
        _plan(snap, {"constraint": "gpu"}, kind="shared")
    with pytest.raises(PolicyError, match="scheduler tests"):
        _plan(
            snap,
            {"constraint": "gpu"},
            queue="q-next",
            environment=None,
            mode="test",
        )
    # Queue test body accepts placement strings; the queue policy is enforced
    # by the resolver.
    from compute_mcp.slurm_cli import build_draft_body

    parsed = validate_sbatch_test_request(
        {
            "queue": "q1",
            "overrides": {"constraint": "gpu"},
        }
    )
    assert parsed["overrides"] == {"constraint": "gpu"}
    test_plan = _plan(
        snap,
        {"constraint": "gpu", "exclude": "gv003"},
        queue="q1",
        environment="dev",
        mode="test",
    )
    assert "--constraint=gpu" in test_plan.rendered.sbatch_argv
    assert "--exclude=gv003" in test_plan.rendered.sbatch_argv
    assert "--test-only" in test_plan.rendered.sbatch_argv
    # Draft creation remains closed (CLI builder and request normalizer).
    with pytest.raises(Exception):
        build_draft_body(
            "p1", "name", overrides={"constraint": "gpu"}
        )

    # Alias envelope rejects placement before any preset lock handling.
    from compute_mcp.slurm_policy import _validate_alias_envelope

    with pytest.raises(PolicyError, match="preset aliases"):
        _validate_alias_envelope(
            PlanInput(
                principal="ci",
                target="alias",
                overrides={"constraint": "gpu"},
            )
        )


def test_test_mode_placement_enforces_queue_policy(tmp_path):
    snap = _snapshot(_testable_raw())
    deny_snap = _snapshot(_testable_raw({"mode": "deny"}))
    for overrides in (
        {"constraint": "gpu"},
        {"exclude": "gv001"},
        {"nodelist": "gv001"},
    ):
        with pytest.raises(PlanInvalid, match="not enabled"):
            _plan(
                deny_snap,
                overrides,
                queue="q1",
                environment="dev",
                mode="test",
            )
    allowlist_snap = _snapshot(
        _testable_raw(
            {
                "mode": "allowlist",
                "allowed-constraints": ["gpu"],
                "nodelist-nodes": ["gv001"],
                "excludable-nodes": ["gv003"],
            }
        )
    )
    with pytest.raises(PlanInvalid):
        _plan(
            allowlist_snap,
            {"constraint": "v100"},
            queue="q1",
            environment="dev",
            mode="test",
        )
    with pytest.raises(PlanInvalid):
        _plan(
            allowlist_snap,
            {"exclude": "gv001"},
            queue="q1",
            environment="dev",
            mode="test",
        )
    with pytest.raises(PlanInvalid):
        _plan(
            allowlist_snap,
            {"nodelist": "gv002"},
            queue="q1",
            environment="dev",
            mode="test",
        )
    accepted = _plan(
        allowlist_snap,
        {"constraint": "gpu", "exclude": "gv003"},
        queue="q1",
        environment="dev",
        mode="test",
    )
    assert "--constraint=gpu" in accepted.rendered.sbatch_argv
    assert "--exclude=gv003" in accepted.rendered.sbatch_argv
    assert all(
        not arg.startswith(("--constraint=", "--exclude=", "--nodelist="))
        for arg in accepted.rendered.srun_argv
    )
    pinned = _plan(
        allowlist_snap,
        {"nodelist": "gv001"},
        queue="q1",
        environment="dev",
        mode="test",
    )
    assert "--nodelist=gv001" in pinned.rendered.sbatch_argv
    assert "--test-only" in pinned.rendered.sbatch_argv
    # Conflict/nodelist count rules are shared with submit.
    with pytest.raises(PlanInvalid, match="cannot be combined"):
        _plan(
            snap,
            {"exclude": "gv001", "nodelist": "gv001"},
            queue="q1",
            environment="dev",
            mode="test",
        )
    with pytest.raises(PlanInvalid, match="effective node count"):
        _plan(
            snap,
            {"nodelist": "gv001,gv002"},
            queue="q1",
            environment="dev",
            mode="test",
        )


def test_placement_digests_and_quota_unchanged():
    snap = _snapshot(_raw_with_placement())
    base = _plan(snap, {})
    placed = _plan(snap, {"constraint": "gpu"})
    placed_again = _plan(snap, {"constraint": "gpu"})
    excluded = _plan(snap, {"exclude": "gv003"})

    assert placed.resources == base.resources
    assert placed.queue_limits == base.queue_limits
    assert placed.intent_digest != base.intent_digest
    assert placed.plan_digest != base.plan_digest
    assert placed.plan_digest == placed_again.plan_digest
    assert placed.intent_digest == placed_again.intent_digest
    assert excluded.plan_digest != placed.plan_digest
    assert placed.placement_overrides == {"constraint": "gpu"}
    summary = __import__(
        "compute_mcp.slurm_policy", fromlist=["plan_summary"]
    ).plan_summary(placed)
    assert summary["placement_overrides"] == {"constraint": "gpu"}
    assert "--constraint=gpu" in summary["args"]["sbatch"]


def test_renderer_and_helper_parity_and_srun_rejection():
    helper = _load_helper()
    assert helper.RENDERER_REVISION == "computemcp-slurm-renderer-v3"
    assert helper.capabilities_payload()["placement_overrides_v1"] is True
    assert helper.capabilities_payload()["test_only_placement_verify_v1"] is True
    assert "exclude" not in helper.ALLOCATION_SBATCH_OPTIONS
    assert "nodelist" not in helper.ALLOCATION_SBATCH_OPTIONS
    assert {"exclude", "nodelist"} <= helper.SBATCH_ALLOCATION_OPTIONS

    parsed = helper.parse_sbatch_options(
        [
            "--account=acct",
            "--partition=p1",
            "--time=00:10:00",
            "--nodes=1",
            "--constraint=(gpu)&(v100)",
            "--exclude=gv[003-004]",
            "--parsable",
        ],
        helper.SUBMIT_SBATCH_OPTIONS,
        mode="submit",
    )
    assert parsed["constraint"] == "(gpu)&(v100)"
    assert parsed["exclude"] == "gv[003-004]"
    for argv in (
        ["--exclude=gv[002-001]"],
        ["--nodelist=none"],
        ["--nodelist=gv001,gv001"],
        ["--constraint=gpu;evil"],
    ):
        with pytest.raises(helper.RequestRejected) as exc:
            helper.parse_sbatch_options(
                argv, helper.SUBMIT_SBATCH_OPTIONS, mode="submit"
            )
        assert exc.value.code in ("invalid_option_value", "forbidden_option")

    for bad in ("--exclude=gv001", "--nodelist=gv001"):
        with pytest.raises(helper.RequestRejected) as exc:
            helper._validate_srun_args_text(bad)
        assert exc.value.code == "forbidden_option"
    # Operator srun constraint remains allowed; agent placement never renders there.
    helper._validate_srun_args_text("--constraint=gpu")

    # Config managed sbatch accepts placement, srun rejects it.
    raw = _raw_with_placement()
    raw["targets"]["site"]["slurm"]["sbatch"]["exclude"] = "gv[003-004]"
    parse_config(raw)
    raw_srun = _raw_with_placement()
    raw_srun["targets"]["site"]["slurm"]["srun"]["exclude"] = "gv003"
    with pytest.raises(ConfigError, match="exclude"):
        parse_config(raw_srun)
    raw_srun2 = _raw_with_placement()
    raw_srun2["targets"]["site"]["slurm"]["srun"]["nodelist"] = "gv001"
    with pytest.raises(ConfigError, match="nodelist"):
        parse_config(raw_srun2)

    # The managed operator constraint is a string only; other TOML scalar,
    # boolean or array values are rejected at config load with the field name.
    for bad_constraint in (True, False, 123, ["gpu"]):
        raw_bad_constraint = _raw_with_placement()
        raw_bad_constraint["targets"]["site"]["slurm"]["sbatch"][
            "constraint"
        ] = bad_constraint
        with pytest.raises(ConfigError) as excinfo:
            parse_config(raw_bad_constraint)
        assert "constraint" in str(excinfo.value)


def test_helper_constraints_verify_effective_placement():
    helper = _load_helper()
    snap = _snapshot(_raw_with_placement())
    plan = _plan(snap, {"constraint": "gpu&v100", "exclude": "gv003"})
    assert "--constraint=gpu&v100" in plan.rendered.sbatch_argv
    assert "--exclude=gv003" in plan.rendered.sbatch_argv

    constraints = SlurmOpsTransport._constraints_from_plan(plan)
    assert constraints.constraint == "gpu&v100"
    assert constraints.exclude == "gv003"
    assert constraints.nodelist is None

    gateway_constraints = Gateway._managed_submit_constraints(plan)
    assert gateway_constraints["constraint"] == "gpu&v100"
    assert gateway_constraints["exclude"] == "gv003"
    assert gateway_constraints["nodelist"] is None

    raw_constraints = {
        "account": "acct",
        "partition": "p1",
        "qos": "normal",
        "time_minutes": 120,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 12,
        "mem_mib_per_node": 75000,
        "use_site_account": False,
        "use_site_qos": False,
        "constraint": "gpu&v100",
        "exclude": "gv003",
    }
    validated = helper._validate_test_constraints(raw_constraints)
    assert validated["constraint"] == "gpu&v100"
    assert validated["exclude"] == "gv003"
    assert validated["nodelist"] is None

    for bad in (
        {"constraint": "gpu;evil"},
        {"exclude": "none"},
        {"nodelist": "gv*"},
        {"constraint": 123},
    ):
        with pytest.raises(helper.RequestRejected) as exc:
            helper._validate_test_constraints({**raw_constraints, **bad})
        assert exc.value.code == "invalid_constraints"

    # Mismatch or unexpected placement option fails verification.
    options = helper.parse_sbatch_options(
        list(plan.rendered.sbatch_argv),
        helper.SUBMIT_SBATCH_OPTIONS,
        mode="submit",
    )
    mismatched = {**validated, "constraint": "gpu"}
    with pytest.raises(helper.RequestRejected) as exc:
        helper._verify_placement_constraints(options, mismatched)
    assert exc.value.code == "constraint_mismatch"
    missing = {**validated, "exclude": None}
    with pytest.raises(helper.RequestRejected):
        helper._verify_placement_constraints(options, missing)


async def test_old_helper_capability_fails_closed_and_bundle_payload():
    class _PlacementGateway(Gateway):
        def __init__(self, helper):
            self.config = SimpleNamespace(
                targets={"site": SimpleNamespace()}
            )
            self._helper = helper

        async def _transport_capability_dict(self, target):
            return self._helper

    plan = SimpleNamespace(placement_overrides={"constraint": "gpu"})
    old_helper = {
        "available": True,
        "placement_overrides_v1": False,
        "operations": ["SUBMIT"],
    }
    with pytest.raises(PolicyError) as exc:
        await _PlacementGateway(old_helper)._require_placement_capability(
            "site", plan
        )
    assert exc.value.code == "unsupported_capability"
    new_helper = {**old_helper, "placement_overrides_v1": True}
    await _PlacementGateway(new_helper)._require_placement_capability(
        "site", plan
    )
    # Plans without placement never require the capability.
    await _PlacementGateway(old_helper)._require_placement_capability(
        "site", SimpleNamespace(placement_overrides={})
    )

    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.placement_overrides_v1 is True
    assert manifest.test_only_placement_verify_v1 is True
    old_manifest = dataclasses.replace(manifest, placement_overrides_v1=False)
    request = TestOnlyRequest(
        request_id="req-1",
        op="TEST_ONLY",
        plan_digest="sha256:" + "a" * 64,
        renderer_revision=manifest.renderer_revision,
        sbatch_argv=(
            "--account=acct",
            "--partition=p1",
            "--qos=normal",
            "--time=00:10:00",
            "--nodes=1",
            "--gres=gpu:1",
            "--cpus-per-task=1",
            "--mem=1024M",
            "--constraint=gpu",
            "--test-only",
        ),
        sbatch_script=b"#!/bin/sh\n",
        constraints=TestConstraints(
            account="acct",
            partition="p1",
            qos="normal",
            time_minutes=10,
            nodes=1,
            gpus_per_node=1,
            cpus_per_node=1,
            mem_mib_per_node=1024,
            use_site_account=False,
            use_site_qos=False,
            constraint="gpu",
        ),
        settings={"COMPUTEMCP_SRUN_ARGS": ""},
    )
    with pytest.raises(bundle_module._RequestRejected) as rejected:
        bundle_module._build_test_only_payload(request, old_manifest)
    assert rejected.value.code == "unsupported_capability"
    assert (
        bundle_module._build_test_only_payload(request, manifest)["constraints"][
            "constraint"
        ]
        == "gpu"
    )


def test_mcp_http_cli_parity_for_placement_overrides():
    from compute_mcp.schemas.gateway import ManagedOverrides
    from compute_mcp.schemas.mcp import DraftOverrides, PreservedOverrides, TestOverrides

    # MCP preserved overrides forward placement values as supplied.
    preserved = PreservedOverrides.model_validate(
        {
            "constraint": "gpu&v100",
            "exclude": "gv[003-004]",
            "nodelist": "gv001",
        }
    )
    assert preserved.constraint == "gpu&v100"
    assert preserved.exclude == "gv[003-004]"
    assert preserved.nodelist == "gv001"

    # Draft overrides stay closed; test overrides accept strict placement
    # strings and reject explicit nulls or invalid placement grammar.
    with pytest.raises(Exception):
        DraftOverrides.model_validate({"constraint": "gpu"})
    test_overrides = TestOverrides.model_validate(
        {
            "constraint": "gpu&v100",
            "exclude": "gv[003-004]",
            "nodelist": "gv001",
        }
    )
    assert test_overrides.constraint == "gpu&v100"
    assert test_overrides.exclude == "gv[003-004]"
    assert test_overrides.nodelist == "gv001"
    for key in ("constraint", "exclude", "nodelist"):
        with pytest.raises(Exception):
            TestOverrides.model_validate({key: None})
        with pytest.raises(Exception):
            TestOverrides.model_validate({key: 1})
    for bad in (
        {"constraint": "gpu;evil"},
        {"exclude": "none"},
        {"nodelist": "gv*"},
    ):
        with pytest.raises(Exception):
            TestOverrides.model_validate(bad)

    managed = ManagedOverrides.model_validate(
        {
            "constraint": "gpu",
            "exclude": "gv003",
            "nodelist": "gv001",
        }
    )
    assert managed.constraint == "gpu"

    parsed_http = Gateway._parse_managed_overrides(
        {
            "overrides": {
                "constraint": "gpu",
                "exclude": "gv003",
                "nodelist": "gv001",
            }
        }
    )
    assert parsed_http == {
        "constraint": "gpu",
        "exclude": "gv003",
        "nodelist": "gv001",
    }
    with pytest.raises(PolicyError):
        Gateway._parse_managed_overrides(
            {"parameters": {"set": {"constraint": "gpu"}}},
            allow_parameters=False,
        )
    parsed_params = Gateway._managed_overrides_from_parameters(
        parameters={"set": {"nodelist": "gv001"}},
        overrides=None,
    )
    assert parsed_params == {"nodelist": "gv001"}

    # CLI validate_overrides and gatewayctl --set preserve placement strings.
    assert validate_overrides(
        {"constraint": "gpu&v100", "exclude": "gv[003-004]", "nodelist": "gv001"}
    ) == {
        "constraint": "gpu&v100",
        "exclude": "gv[003-004]",
        "nodelist": "gv001",
    }
    for bad in (
        {"constraint": "gpu;evil"},
        {"exclude": "none"},
        {"nodelist": "gv*"},
        {"constraint": 123},
    ):
        with pytest.raises(Exception):
            validate_overrides(bad)
    with pytest.raises(Exception):
        validate_overrides({"constraint": "gpu"}, allow_placement=False)
    cli = parse_cli_overrides(
        ["constraint=gpu&v100", "exclude=gv[003-004]", "nodelist=123"]
    )
    assert cli == {
        "constraint": "gpu&v100",
        "exclude": "gv[003-004]",
        "nodelist": "123",
    }


def test_placement_frozen_test_only_and_bound_argv():
    from compute_mcp.slurm_policy import (
        bind_submit_rendering,
        render_plan,
        verify_rendered_plan,
    )

    snap = _snapshot(_raw_with_placement())
    plan = _plan(snap, {"constraint": "gpu", "exclude": "gv003"})
    test_rendered = render_plan(plan, mode="test_only")
    assert "--constraint=gpu" in test_rendered.sbatch_argv
    assert "--exclude=gv003" in test_rendered.sbatch_argv
    assert "--test-only" in test_rendered.sbatch_argv
    assert "--parsable" not in test_rendered.sbatch_argv
    assert test_rendered.renderer_revision == "computemcp-slurm-renderer-v3"

    job_id = "job-" + "a" * 32
    settings_path = f"/state/jobs/{job_id}/srun-site.settings"
    bound = bind_submit_rendering(
        plan, managed_job_id=job_id, settings_path=settings_path
    )
    assert "--constraint=gpu" in bound.sbatch_argv
    assert "--exclude=gv003" in bound.sbatch_argv
    assert any(arg.startswith("--job-name=computemcp-") for arg in bound.sbatch_argv)
    assert "--parsable" in bound.sbatch_argv
    verify_rendered_plan(plan, bound)


def test_rendered_hostlist_canonical_length_parity_config_policy_bundle_helper():
    helper = _load_helper()
    for long_raw in ("n" * 126 + "[1-5]", "node[1-100]"):
        assert len(long_raw.encode("utf-8")) <= 512
        with pytest.raises(placement_module.PlacementError):
            placement_module.canonical_hostlist(long_raw)
        with pytest.raises(placement_module.PlacementError):
            placement_module.validate_rendered_hostlist(long_raw)
        with pytest.raises(helper.ParserError):
            helper.expand_placement_hostlist(long_raw)
        with pytest.raises(helper.RequestRejected) as long_exc:
            helper.parse_sbatch_options(
                [f"--nodelist={long_raw}"],
                helper.SUBMIT_SBATCH_OPTIONS,
                mode="submit",
            )
        assert long_exc.value.code == "invalid_option_value"
    long_raw = "n" * 126 + "[1-5]"
    assert len(long_raw.encode("utf-8")) <= 512
    with pytest.raises(placement_module.PlacementError):
        placement_module.canonical_hostlist(long_raw)
    with pytest.raises(placement_module.PlacementError):
        placement_module.validate_rendered_hostlist(long_raw)
    with pytest.raises(helper.ParserError):
        helper.expand_placement_hostlist(long_raw)
    with pytest.raises(helper.RequestRejected) as exc:
        helper.parse_sbatch_options(
            [f"--nodelist={long_raw}"],
            helper.SUBMIT_SBATCH_OPTIONS,
            mode="submit",
        )
    assert exc.value.code == "invalid_option_value"

    for key in ("exclude", "nodelist"):
        raw = _raw_with_placement()
        raw["targets"]["site"]["slurm"]["sbatch"][key] = long_raw
        with pytest.raises(ConfigError):
            parse_config(raw)
        snap = _snapshot(_raw_with_placement())
        with pytest.raises(PolicyError):
            _plan(snap, {key: long_raw})

    from compute_mcp import slurm_policy as policy_module

    for key in ("exclude", "nodelist"):
        with pytest.raises(policy_module.PlanInvalid):
            policy_module._validate_argv(
                (f"--{key}={long_raw}", "--parsable"),
                stage="sbatch",
                mode="submit",
                managed=True,
            )

    constraints = TestConstraints(
        account="acct",
        partition="p1",
        qos="normal",
        time_minutes=10,
        nodes=1,
        gpus_per_node=1,
        cpus_per_node=1,
        mem_mib_per_node=1024,
        use_site_account=False,
        use_site_qos=False,
        nodelist=long_raw,
    )
    with pytest.raises(bundle_module._RequestRejected) as exc:
        bundle_module._constraints_dict(constraints)
    assert exc.value.code == "invalid_constraints"
    raw_constraints = {
        "account": "acct",
        "partition": "p1",
        "qos": "normal",
        "time_minutes": 10,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 1,
        "mem_mib_per_node": 1024,
        "use_site_account": False,
        "use_site_qos": False,
        "nodelist": long_raw,
    }
    with pytest.raises(helper.RequestRejected) as exc:
        helper._validate_test_constraints(raw_constraints)
    assert exc.value.code == "invalid_constraints"


@pytest.mark.parametrize(
    "operator_expression",
    [
        "gpu ",
        "gpu|(v100)",
        "!gpu",
        "~gpu",
        "gpu*2",
        "gpu,v100",
        "[gpu|v100]",
        "(gpu",
        "gpu)",
    ],
)
def test_operator_constraint_composition_rejections(operator_expression):
    with pytest.raises(placement_module.PlacementError):
        placement_module.compose_constraint_with_operator(
            operator_expression, "v100"
        )
    raw = _raw_with_placement(
        sbatch_extra={"constraint": operator_expression}
    )
    if operator_expression in ("gpu ", "(gpu", "gpu)"):
        with pytest.raises(ConfigError):
            parse_config(raw)
        return
    snap = _snapshot(raw)
    with pytest.raises(PlanInvalid, match="cannot be combined"):
        _plan(snap, {"constraint": "v100"})


def test_operator_constraint_and_e2e_helper_parity_and_exclude_retention():
    helper = _load_helper()
    snap = _snapshot(_raw_with_placement(sbatch_extra={"constraint": "gpu"}))
    plan = _plan(snap, {"constraint": "v100", "exclude": "gv003"})
    assert "--constraint=(gpu)&(v100)" in plan.rendered.sbatch_argv
    assert "--exclude=gv003" in plan.rendered.sbatch_argv
    constraints = SlurmOpsTransport._constraints_from_plan(plan)
    assert constraints.constraint == "(gpu)&(v100)"
    assert constraints.exclude == "gv003"
    gateway_constraints = Gateway._managed_submit_constraints(plan)
    assert gateway_constraints["constraint"] == "(gpu)&(v100)"
    assert gateway_constraints["exclude"] == "gv003"
    raw_constraints = {
        "account": "acct",
        "partition": "p1",
        "qos": "normal",
        "time_minutes": 120,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 12,
        "mem_mib_per_node": 75000,
        "use_site_account": False,
        "use_site_qos": False,
        "constraint": "(gpu)&(v100)",
        "exclude": "gv003",
    }
    validated = helper._validate_test_constraints(raw_constraints)
    options = helper.parse_sbatch_options(
        list(plan.rendered.sbatch_argv),
        helper.SUBMIT_SBATCH_OPTIONS,
        mode="submit",
    )
    helper._verify_placement_constraints(options, validated)
    with pytest.raises(helper.RequestRejected) as exc:
        helper._verify_placement_constraints(
            options, {**validated, "constraint": "gpu"}
        )
    assert exc.value.code == "constraint_mismatch"

    # Operator constraint is retained unchanged when an agent adds a nodelist.
    plan_nodelist = _plan(
        snap, {"nodelist": "gv[001-002]", "nodes": 2}
    )
    assert "--constraint=gpu" in plan_nodelist.rendered.sbatch_argv
    assert "--nodelist=gv001,gv002" in plan_nodelist.rendered.sbatch_argv
    assert all("nodelist" not in arg for arg in plan_nodelist.rendered.srun_argv)


def test_positive_nodelist_constraints_transport_gateway_helper():
    helper = _load_helper()
    snap = _snapshot(_raw_with_placement())
    plan = _plan(snap, {"nodes": 2, "nodelist": "gv[001-002]"})
    assert "--nodelist=gv001,gv002" in plan.rendered.sbatch_argv
    assert all("nodelist" not in arg for arg in plan.rendered.srun_argv)
    constraints = SlurmOpsTransport._constraints_from_plan(plan)
    assert constraints.nodelist == "gv001,gv002"
    assert constraints.constraint is None
    assert constraints.exclude is None
    gateway_constraints = Gateway._managed_submit_constraints(plan)
    assert gateway_constraints["nodelist"] == "gv001,gv002"
    raw_constraints = {
        "account": "acct",
        "partition": "p1",
        "qos": "normal",
        "time_minutes": 120,
        "nodes": 2,
        "gpus_per_node": 4,
        "cpus_per_node": 48,
        "mem_mib_per_node": 300000,
        "use_site_account": False,
        "use_site_qos": False,
        "nodelist": "gv001,gv002",
    }
    validated = helper._validate_test_constraints(raw_constraints)
    options = helper.parse_sbatch_options(
        list(plan.rendered.sbatch_argv),
        helper.SUBMIT_SBATCH_OPTIONS,
        mode="submit",
    )
    helper._verify_placement_constraints(options, validated)
    with pytest.raises(helper.RequestRejected) as exc:
        helper._verify_placement_constraints(
            options, {**validated, "nodelist": "gv001"}
        )
    assert exc.value.code == "constraint_mismatch"
    with pytest.raises(helper.RequestRejected):
        helper._verify_placement_constraints(
            options, {**validated, "nodelist": None}
        )


def test_hostlist_constraint_boundary_and_parser_parity_matrix():
    helper = _load_helper()
    from compute_mcp import slurm_policy as policy_module

    def _helper_hostlist(raw):
        return helper.expand_placement_hostlist(raw)

    def _module_hostlist(raw):
        return placement_module.canonical_hostlist(raw)

    def _policy_argv(key, value):
        policy_module._validate_argv(
            (f"--{key}={value}", "--parsable"),
            stage="sbatch",
            mode="submit",
            managed=True,
        )

    for raw, expected in (
        ("gv[01-02,06]", "gv01,gv02,gv06"),
        ("gv[0-02]", "gv00,gv01,gv02"),
    ):
        assert _module_hostlist(raw) == expected
        assert _helper_hostlist(raw) == expected
        _policy_argv("exclude", raw)

    # 64 comma groups valid; 65 rejected by module/helper/policy.
    groups_64 = ",".join(f"n{i}" for i in range(64))
    groups_65 = ",".join(f"n{i}" for i in range(65))
    canonical = _module_hostlist(groups_64)
    assert canonical == _helper_hostlist(groups_64)
    assert len(canonical.split(",")) == 64
    for raw in (groups_65,):
        with pytest.raises(placement_module.PlacementError):
            _module_hostlist(raw)
        with pytest.raises(helper.ParserError):
            _helper_hostlist(raw)
        with pytest.raises(policy_module.PlanInvalid):
            _policy_argv("exclude", raw)

    # 64 range items valid; 65 rejected.
    items_64 = "gv[" + ",".join(str(i) for i in range(1, 65)) + "]"
    items_65 = "gv[" + ",".join(str(i) for i in range(1, 66)) + "]"
    assert _module_hostlist(items_64) == _helper_hostlist(items_64)
    for raw in (items_65,):
        with pytest.raises(placement_module.PlacementError):
            _module_hostlist(raw)
        with pytest.raises(helper.ParserError):
            _helper_hostlist(raw)
        with pytest.raises(policy_module.PlanInvalid):
            _policy_argv("exclude", raw)

    # 256 expanded nodes are accepted by the expansion helper but their
    # canonical literal hostlist exceeds 512 bytes; 257 exceeds the node cap.
    assert len(placement_module.expand_hostlist("gv[0-255]")) == 256
    long_canonical = "gv[0-255]"
    with pytest.raises(placement_module.PlacementError):
        placement_module.canonical_hostlist(long_canonical)
    with pytest.raises(helper.ParserError):
        helper.expand_placement_hostlist(long_canonical)
    with pytest.raises(placement_module.PlacementError):
        placement_module.expand_hostlist("gv[0-256]")
    with pytest.raises(helper.ParserError):
        helper.expand_placement_hostlist("gv[0-256]")

    # Raw and canonical >512 bytes rejected consistently.
    raw_over = "a" * 513
    for raw in (raw_over, "n" * 126 + "[1-5]"):
        with pytest.raises(placement_module.PlacementError):
            _module_hostlist(raw)
        with pytest.raises(helper.ParserError):
            _helper_hostlist(raw)
        with pytest.raises(policy_module.PlanInvalid):
            _policy_argv("nodelist", raw)

    for raw in ("gv\u00e9", "gv[\u00e9]", "gv[002-001]", "gv**"):
        with pytest.raises(placement_module.PlacementError):
            _module_hostlist(raw)
        with pytest.raises(helper.ParserError):
            _helper_hostlist(raw)

    # Constraint depth 16/17 and atom 64/65 parity across module/helper/policy.
    depth_16 = "(" * 16 + "gpu" + ")" * 16
    depth_17 = "(" * 17 + "gpu" + ")" * 17
    atom_64 = "a" * 64
    atom_65 = "a" * 65
    for expr in (depth_16, atom_64, "gpu&v100", "gpu|v100"):
        assert (
            placement_module.validate_constraint_expression(expr, None) == expr
        )
        assert helper.validate_rendered_constraint_token(expr) == expr
        _policy_argv("constraint", expr)
        helper.parse_sbatch_options(
            [f"--constraint={expr}", "--parsable"],
            helper.SUBMIT_SBATCH_OPTIONS,
            mode="submit",
        )
    for expr in (depth_17, atom_65, "gpu&&v100", "()", "gpu;evil", "gpu v100"):
        with pytest.raises(placement_module.PlacementError):
            placement_module.validate_constraint_expression(expr, None)
        with pytest.raises(helper.ParserError):
            helper.validate_rendered_constraint_token(expr)
        with pytest.raises(policy_module.PlanInvalid):
            _policy_argv("constraint", expr)
        with pytest.raises(helper.RequestRejected):
            helper.parse_sbatch_options(
                [f"--constraint={expr}", "--parsable"],
                helper.SUBMIT_SBATCH_OPTIONS,
                mode="submit",
            )


def test_config_placement_edge_cases():
    # An empty placement table defaults to legacy allowlist mode and denies.
    raw = _v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["placement"] = {}
    snap = _snapshot(raw)
    placement = snap.targets["site"].queues["q1"].placement
    assert placement.mode == "allowlist"
    assert placement.allowed_constraints is None
    assert placement.nodelist_nodes is None
    assert placement.excludable_nodes is None
    with pytest.raises(PlanInvalid, match="not enabled"):
        _plan(snap, {"constraint": "gpu"})

    too_many = {
        "allowed-constraints": [f"c{i}" for i in range(257)],
    }
    bad_tables = [
        "not-a-table",
        too_many,
        {"allowed-constraints": "gpu"},
        {"allowed-constraints": [1]},
        {"allowed-constraints": [None]},
        {"nodelist-nodes": {"gv001": True}},
        {"excludable-nodes": ["gv001", "gv001"]},
    ]
    for placement in bad_tables:
        bad = _v2_raw()
        bad["targets"]["site"]["queues"]["q1"]["placement"] = placement
        with pytest.raises(ConfigError):
            parse_config(bad)

    # Discovery stubs cannot declare placement policy.
    stub = _v2_raw()
    stub["targets"]["site"]["queues"]["q-stub"] = {
        "placement": {"allowed-constraints": ["gpu"]}
    }
    with pytest.raises(ConfigError):
        parse_config(stub)

    for key, value in (
        ("exclude", "none"),
        ("exclude", "gv*"),
        ("nodelist", "gv[002-001]"),
        ("nodelist", "n" * 126 + "[1-5]"),
        ("exclude", 123),
        ("nodelist", True),
        ("exclude", ["gv001"]),
    ):
        bad = _raw_with_placement()
        bad["targets"]["site"]["slurm"]["sbatch"][key] = value
        with pytest.raises(ConfigError):
            parse_config(bad)

    for value in ("gpu;evil", "(" * 17 + "gpu" + ")" * 17, "a" * 65, "gpu v100"):
        bad = _raw_with_placement()
        bad["targets"]["site"]["slurm"]["sbatch"]["constraint"] = value
        with pytest.raises(ConfigError):
            parse_config(bad)


@pytest.mark.parametrize("value", [True, False, 123, ["gpu"], {"x": "y"}])
def test_operator_stage_constraint_requires_string(value):
    raw = _raw_with_placement()
    raw["targets"]["site"]["slurm"]["sbatch"]["constraint"] = value
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw)
    assert "constraint" in str(excinfo.value)


@pytest.mark.parametrize("operator_value", [True, False, 123, ["gpu"], None])
def test_operator_constraint_composition_requires_string(operator_value):
    with pytest.raises(
        placement_module.PlacementError, match="operator constraint must be a string"
    ):
        placement_module.compose_constraint_with_operator(
            operator_value, "v100"
        )


def test_plan_placement_constraints_follow_renderer_string_semantics():
    from compute_mcp.slurm_policy import plan_placement_constraints

    for value, expected in (
        ("gpu", "gpu"),
        (123, "123"),
        (False, None),
        (True, None),
        (["gpu"], None),
    ):
        plan = SimpleNamespace(
            stages={
                "sbatch": SimpleNamespace(options={"constraint": value}),
                "srun": SimpleNamespace(options={"constraint": value}),
            }
        )
        result = plan_placement_constraints(plan)
        assert result["constraint"] == expected
        assert result["srun_constraint"] == expected


def _constraint_expression_of_length(length: int) -> str:
    for first_len in range(1, min(64, length) + 1):
        remaining = length - first_len
        if remaining >= 0 and remaining % 2 == 0:
            return "g" * first_len + "&g" * (remaining // 2)
    raise AssertionError(f"cannot build constraint of length {length}")


def test_combined_operator_agent_constraint_limits():
    operator = "gpu"
    wrapper_bytes = len(operator) + 5
    max_agent_bytes = placement_module.MAX_PLACEMENT_VALUE_BYTES - wrapper_bytes
    at_limit = _constraint_expression_of_length(max_agent_bytes)
    over_limit = _constraint_expression_of_length(max_agent_bytes + 1)
    combined = placement_module.compose_constraint_with_operator(
        operator, at_limit
    )
    assert len(combined.encode("utf-8")) == 512
    with pytest.raises(
        placement_module.PlacementError, match="combined.*512-byte"
    ):
        placement_module.compose_constraint_with_operator(operator, over_limit)

    depth_15 = "(" * 15 + "v100" + ")" * 15
    depth_16 = "(" * 16 + "v100" + ")" * 16
    assert placement_module.compose_constraint_with_operator(
        operator, depth_15
    ) == f"({operator})&({depth_15})"
    with pytest.raises(
        placement_module.PlacementError, match="combined.*16-level"
    ):
        placement_module.compose_constraint_with_operator(operator, depth_16)


def test_operator_composition_plan_boundary_both_sides():
    helper = _load_helper()
    snap = _snapshot(
        _raw_with_placement(
            allowed=("g", "gg", "v100"), sbatch_extra={"constraint": "gpu"}
        )
    )
    max_agent_bytes = placement_module.MAX_PLACEMENT_VALUE_BYTES - len("gpu") - 5
    at_limit = _constraint_expression_of_length(max_agent_bytes)
    plan = _plan(snap, {"constraint": at_limit})
    expected = f"--constraint=(gpu)&({at_limit})"
    assert expected in plan.rendered.sbatch_argv
    assert len(f"(gpu)&({at_limit})".encode("utf-8")) == 512
    helper.parse_sbatch_options(
        list(plan.rendered.sbatch_argv),
        helper.SUBMIT_SBATCH_OPTIONS,
        mode="submit",
    )
    over_limit = _constraint_expression_of_length(max_agent_bytes + 1)
    with pytest.raises(PlanInvalid, match="combined.*512-byte"):
        _plan(snap, {"constraint": over_limit})

    depth_15 = "(" * 15 + "v100" + ")" * 15
    depth_16 = "(" * 16 + "v100" + ")" * 16
    depth_plan = _plan(snap, {"constraint": depth_15})
    assert f"--constraint=(gpu)&({depth_15})" in depth_plan.rendered.sbatch_argv
    helper.parse_sbatch_options(
        list(depth_plan.rendered.sbatch_argv),
        helper.SUBMIT_SBATCH_OPTIONS,
        mode="submit",
    )
    with pytest.raises(PlanInvalid, match="combined.*16-level"):
        _plan(snap, {"constraint": depth_16})


def test_empty_placement_policy_does_not_rotate_canonical_policy():
    from compute_mcp.slurm_policy import _canonical_target_policy

    raw = _v2_raw()
    snap = _snapshot(raw)
    canonical_queue = _canonical_target_policy(
        snap.targets["site"]
    )["queues"]["q1"]
    assert "placement" not in canonical_queue

    explicit_allow_raw = _v2_raw()
    explicit_allow_raw["targets"]["site"]["queues"]["q1"]["placement"] = {
        "mode": "allow"
    }
    explicit_allow_snap = load_policy_snapshot(parse_config(explicit_allow_raw))
    assert explicit_allow_snap.revision == snap.revision
    explicit_allow_queue = _canonical_target_policy(
        explicit_allow_snap.targets["site"]
    )["queues"]["q1"]
    assert "placement" not in explicit_allow_queue

    # A present empty table defaults to allowlist mode (deny) and rotates.
    empty_raw = _v2_raw()
    empty_raw["targets"]["site"]["queues"]["q1"]["placement"] = {}
    empty_snap = load_policy_snapshot(parse_config(empty_raw))
    assert empty_snap.revision != snap.revision
    empty_queue = _canonical_target_policy(
        empty_snap.targets["site"]
    )["queues"]["q1"]
    assert empty_queue["placement"] == {
        "mode": "allowlist",
        "allowed_constraints": None,
        "nodelist_nodes": None,
        "excludable_nodes": None,
    }

    placed_snap = _snapshot(
        _raw_with_placement(allowed=("gpu",), nodelist=(), excludable=())
    )
    placed_queue = _canonical_target_policy(
        placed_snap.targets["site"]
    )["queues"]["q1"]
    assert placed_queue["placement"] == {
        "mode": "allowlist",
        "allowed_constraints": ["gpu"],
        "nodelist_nodes": [],
        "excludable_nodes": [],
    }
    assert placed_snap.revision != snap.revision

    # Partial configuration serializes the effective mode and distinguishes
    # omitted keys (None) from explicit empty lists.
    partial_raw = _v2_raw()
    partial_raw["targets"]["site"]["queues"]["q1"]["placement"] = {
        "mode": "allow",
        "allowed-constraints": ["gpu"],
        "nodelist-nodes": [],
    }
    with pytest.raises(ConfigError, match="use mode 'allowlist'"):
        parse_config(partial_raw)
    partial_raw["targets"]["site"]["queues"]["q1"]["placement"] = {
        "mode": "allow",
        "allowed-constraints": [],
    }
    partial_snap = _snapshot(partial_raw)
    partial_queue = _canonical_target_policy(
        partial_snap.targets["site"]
    )["queues"]["q1"]
    assert partial_queue["placement"] == {
        "mode": "allow",
        "allowed_constraints": [],
        "nodelist_nodes": None,
        "excludable_nodes": None,
    }
    assert partial_snap.revision != snap.revision
    with pytest.raises(PlanInvalid, match="not enabled"):
        _plan(partial_snap, {"constraint": "gpu"})
    assert "--exclude=gv003" in _plan(
        partial_snap, {"exclude": "gv003"}
    ).rendered.sbatch_argv

    # Mode changes never share a canonical policy revision.
    allowlist_empty = _snapshot(
        _placement_raw({"mode": "allowlist", "allowed-constraints": []})
    )
    deny_snap = _snapshot(_placement_raw({"mode": "deny"}))
    revisions = {
        snapsnap.revision
        for snapsnap in (snap, partial_snap, allowlist_empty, deny_snap)
    }
    assert len(revisions) == 4
    assert _snapshot(_placement_raw({"mode": "allow"})).revision == snap.revision


@pytest.mark.parametrize("value", ["a,,b", "a^b"])
def test_operator_stage_constraint_rejects_previously_accepted_forms(value):
    raw = _raw_with_placement()
    raw["targets"]["site"]["slurm"]["sbatch"]["constraint"] = value
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_job_record_schema7_placement_gate_and_rewrite():
    from compute_mcp import jobs

    record = jobs.JobRecord(
        job_id="job-" + "a" * 32,
        request_id="placement-schema7",
        owner_client_id="alpaka",
        target="rosi",
        kind="private",
        schema_version=7,
        placement_overrides={"constraint": "gpu"},
    )
    payload = record.to_dict()
    assert payload["schema_version"] == 7
    assert payload["placement_overrides"] == {"constraint": "gpu"}
    reloaded = jobs.JobRecord.from_dict(payload)
    assert reloaded.schema_version == 7
    assert reloaded.placement_overrides == {"constraint": "gpu"}
    for schema_version in (3, 5, 6):
        downgraded = dict(payload)
        downgraded["schema_version"] = schema_version
        with pytest.raises(jobs.JobError, match="schema_version 7"):
            jobs.JobRecord.from_dict(downgraded)
        with pytest.raises(Exception):
            __import__(
                "compute_mcp.schemas.records", fromlist=["load_record_model"]
            ).load_record_model(downgraded)
    # Schema 4 rejects the nonempty placement field as well (its preset
    # validation runs first when the preset is incomplete).
    schema4 = dict(payload)
    schema4["schema_version"] = 4
    with pytest.raises(jobs.JobError):
        jobs.JobRecord.from_dict(schema4)
    # Replaying the stored record without placement overrides cannot match the
    # frozen schema-7 placement plan digest.
    cleared = dict(payload)
    cleared["placement_overrides"] = {}
    assert jobs.JobRecord.from_dict(cleared).placement_overrides == {}


def test_rejection_exact_error_codes_and_canonical_digest_equivalence():
    from compute_mcp.slurm_policy import _validate_alias_envelope

    snap = _snapshot(_raw_with_placement())
    shared_raw = _raw_with_placement()
    shared_raw["targets"]["site"]["slurm"]["shared-queue"] = "q1"
    shared_raw["clients"]["ci"]["access"]["site"]["queues"]["q1"][
        "shared-use"
    ] = True
    shared_snap = _snapshot(shared_raw)
    with pytest.raises(PolicyError) as exc:
        _plan(shared_snap, {"constraint": "gpu"}, kind="shared")
    assert exc.value.code == "invalid_request"
    with pytest.raises(PolicyError) as exc:
        _plan(
            snap,
            {"constraint": "gpu"},
            queue="q-next",
            environment=None,
            mode="test",
        )
    assert exc.value.code == "invalid_request"
    accepted = validate_sbatch_test_request(
        {"queue": "q1", "overrides": {"constraint": "gpu"}}
    )
    assert accepted["overrides"] == {"constraint": "gpu"}
    with pytest.raises(PolicyError) as exc:
        _validate_alias_envelope(
            PlanInput(
                principal="ci",
                target="alias",
                overrides={"constraint": "gpu"},
            )
        )
    assert exc.value.code == "invalid_request"
    from compute_mcp.slurm_cli import InterfaceError, build_draft_body

    with pytest.raises(InterfaceError):
        build_draft_body("p1", "name", overrides={"constraint": "gpu"})

    # Equivalent native hostlist spellings canonicalize to the same argv,
    # normalized override, intent digest and plan digest.
    first = _plan(snap, {"exclude": "gv[003-004]"})
    second = _plan(snap, {"exclude": "gv004,gv003"})
    assert first.placement_overrides == second.placement_overrides == {
        "exclude": "gv003,gv004"
    }
    assert first.rendered.sbatch_argv == second.rendered.sbatch_argv
    assert first.intent_digest == second.intent_digest
    assert first.plan_digest == second.plan_digest
    constraint_plan = _plan(snap, {"constraint": "gpu"})
    assert constraint_plan.intent_digest != first.intent_digest
    assert constraint_plan.plan_digest != first.plan_digest
    assert _plan(
        snap, {"constraint": "v100"}
    ).plan_digest != constraint_plan.plan_digest


def test_operator_srun_constraint_binding_and_agent_leak_rejection():
    helper = _load_helper()
    raw = _raw_with_placement(sbatch_extra={"constraint": "gpu"})
    raw["targets"]["site"]["slurm"]["srun"]["constraint"] = "gpu"
    snap = _snapshot(raw)

    # Valid operator config with the same constraint on sbatch and srun and no
    # agent placement succeeds with identical rendered constraints.
    identity_plan = _plan(snap, {})
    assert "--constraint=gpu" in identity_plan.rendered.sbatch_argv
    assert "--constraint=gpu" in identity_plan.rendered.srun_argv
    identity_constraints = SlurmOpsTransport._constraints_from_plan(identity_plan)
    assert identity_constraints.constraint == "gpu"
    assert identity_constraints.srun_constraint == "gpu"
    gateway_identity = Gateway._managed_submit_constraints(identity_plan)
    assert gateway_identity["constraint"] == "gpu"
    assert gateway_identity["srun_constraint"] == "gpu"
    identity_raw = {
        "account": "acct",
        "partition": "p1",
        "qos": "normal",
        "time_minutes": 120,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 12,
        "mem_mib_per_node": 75000,
        "use_site_account": False,
        "use_site_qos": False,
        "constraint": "gpu",
        "srun_constraint": "gpu",
    }
    identity_validated = helper._validate_test_constraints(identity_raw)
    helper._verify_srun_placement_against_constraints(
        "--ntasks-per-node=1\n--constraint=gpu", identity_validated
    )
    helper._verify_placement_constraints(
        helper.parse_sbatch_options(
            list(identity_plan.rendered.sbatch_argv),
            helper.SUBMIT_SBATCH_OPTIONS,
            mode="submit",
        ),
        identity_validated,
    )

    # Operator sbatch constraint + agent constraint AND composition: srun
    # keeps the operator constraint and helper constraints carry both values.
    composed_plan = _plan(snap, {"constraint": "v100"})
    assert "--constraint=(gpu)&(v100)" in composed_plan.rendered.sbatch_argv
    assert "--constraint=gpu" in composed_plan.rendered.srun_argv
    composed_constraints = SlurmOpsTransport._constraints_from_plan(composed_plan)
    assert composed_constraints.constraint == "(gpu)&(v100)"
    assert composed_constraints.srun_constraint == "gpu"
    gateway_composed = Gateway._managed_submit_constraints(composed_plan)
    assert gateway_composed["constraint"] == "(gpu)&(v100)"
    assert gateway_composed["srun_constraint"] == "gpu"
    composed_raw = {
        **identity_raw,
        "constraint": "(gpu)&(v100)",
        "srun_constraint": "gpu",
    }
    composed_validated = helper._validate_test_constraints(composed_raw)
    helper._verify_srun_placement_against_constraints(
        "--ntasks-per-node=1\n--constraint=gpu", composed_validated
    )
    helper._verify_placement_constraints(
        helper.parse_sbatch_options(
            list(composed_plan.rendered.sbatch_argv),
            helper.SUBMIT_SBATCH_OPTIONS,
            mode="submit",
        ),
        composed_validated,
    )

    # Agent placement must never leak into srun: agent-only atoms, effective
    # composed sbatch expressions, duplicate constraints and hostlists reject.
    for srun_text in (
        "--ntasks-per-node=1\n--constraint=v100",
        "--ntasks-per-node=1\n--constraint=(gpu)&(v100)",
        "--ntasks-per-node=1\n--constraint=gpu\n--constraint=v100",
        "--ntasks-per-node=1\n--constraint=gpu\n--constraint=gpu",
        "--ntasks-per-node=1\n--exclude=gv003",
        "--ntasks-per-node=1\n--nodelist=gv001",
        "--ntasks-per-node=1",
    ):
        with pytest.raises(helper.RequestRejected) as exc:
            helper._verify_srun_placement_against_constraints(
                srun_text, composed_validated
            )
        assert exc.value.code == "constraint_mismatch"

    # When no srun constraint is configured, any srun constraint is unexpected.
    no_srun_raw = _raw_with_placement(sbatch_extra={"constraint": "gpu"})
    no_srun_snap = _snapshot(no_srun_raw)
    no_srun_plan = _plan(no_srun_snap, {"constraint": "v100"})
    assert "--constraint=(gpu)&(v100)" in no_srun_plan.rendered.sbatch_argv
    assert all("constraint" not in arg for arg in no_srun_plan.rendered.srun_argv)
    no_srun_constraints = SlurmOpsTransport._constraints_from_plan(no_srun_plan)
    assert no_srun_constraints.srun_constraint is None
    no_srun_validated = helper._validate_test_constraints(
        {
            **composed_raw,
            "srun_constraint": None,
        }
    )
    helper._verify_srun_placement_against_constraints(
        "--ntasks-per-node=1", no_srun_validated
    )
    with pytest.raises(helper.RequestRejected) as exc:
        helper._verify_srun_placement_against_constraints(
            "--ntasks-per-node=1\n--constraint=v100", no_srun_validated
        )
    assert exc.value.code == "constraint_mismatch"

    # Operator srun constraint is invalidated if its rendered token is bad.
    with pytest.raises(helper.RequestRejected) as exc:
        helper._validate_srun_args_text("--constraint=gpu&&v100")
    assert exc.value.code == "invalid_settings"
