# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Draft regressions: pagination cap, path root, installer root mode,
source-revision completeness and stale/orphan draft indexes."""

from __future__ import annotations

import copy
import dataclasses
import errno
import tomllib
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_slurm_draft_v2 as d
import test_slurm_installer as inst
from compute_mcp import slurm_draft as draft_module
from compute_mcp.slurm_draft import (
    InstallerError,
    PolicyError,
    _atomic_write_json_file,
    installer_apply,
    installer_preview,
    validate_sbatch_test_request,
)


def _assoc_raw() -> dict:
    raw = copy.deepcopy(d.raw_without_hooks())
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "associations"
    ] = True
    raw["targets"]["rosi"]["queues"]["q-v100"]["test"]["pairs"].append(
        {"account": "project123", "qos": "debug"}
    )
    return raw


def _assoc(account: str, qos: str) -> dict:
    return {
        "source": "sacctmgr",
        "user": "alice",
        "account": account,
        "partition": "gpu-v100-int",
        "qos": qos,
        "default_qos": qos,
        "max_nodes": None,
        "max_nodes_unlimited": True,
    }


def _assoc_handler(target, request):
    if request.kind == "discover_partitions":
        return d.result(
            [d.node_record("gpu-v100-int", **d.PARTITION_NODES["gpu-v100-int"])]
        )
    return d.result([])


@pytest.mark.parametrize(
    "marker",
    [
        "code",
        "truncated",
        "incomplete",
        "cap_exceeded",
        "pagination_incomplete",
        "complete_false",
        "has_more",
        "exception",
    ],
)
async def test_association_pagination_fails_closed_on_incomplete_marker(
    tmp_path, marker
):
    env = d.make_v2_env(
        tmp_path / marker, raw=_assoc_raw(), handler=_assoc_handler
    )
    real_inspect = env.service._inspection.inspect

    async def fake_inspect(*args, **kwargs):
        operation = args[3] if len(args) > 3 else kwargs.get("operation")
        if operation != "own_associations":
            return await real_inspect(*args, **kwargs)
        if marker == "exception":
            raise PolicyError(
                "cursor_cap_exceeded", "association result exceeds pagination cap"
            )
        page = SimpleNamespace(
            operation="own_associations",
            observed_at=d.OBSERVED,
            stale=False,
            policy_revision=env.snapshot.revision,
            rows=(_assoc("project123", "normal"),),
            next_cursor=None,
            unavailable=False,
            zero_capacity=False,
            selection=None,
            code=None,
        )
        if marker == "code":
            page.code = "pagination_incomplete"
        elif marker == "complete_false":
            page.complete = False
        elif marker == "pagination_incomplete":
            page.pagination_incomplete = True
        else:
            setattr(page, marker, True)
        return page

    env.service._inspection.inspect = fake_inspect
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        f"rosi-paged-{marker.replace('_', '-')}",
        association_confirmed=False,
        now=env.clock.now(),
    )
    # The partial first page must never be treated as the complete
    # own-associations view; fail closed leaves both policy candidates.
    assert "ambiguous_association" in draft.unresolved
    assert "own_associations=unavailable" in draft.artifacts.report
    assert "candidate=project123/normal" in draft.artifacts.report
    assert "candidate=project123/debug" in draft.artifacts.report


async def test_inspector_cursor_cap_marker_fails_draft_closed(tmp_path):
    raw = _assoc_raw()
    raw["pagination"] = {
        "default": 1,
        "max": 1,
        "cursor-max-offset": 1,
    }

    def handler(target, request):
        if request.kind == "discover_partitions":
            return d.result(
                [
                    d.node_record(
                        "gpu-v100-int", **d.PARTITION_NODES["gpu-v100-int"]
                    )
                ]
            )
        if request.kind == "own_associations":
            return d.result(
                [
                    _assoc("project123", "normal"),
                    _assoc("project123", "debug"),
                    _assoc("project456", "normal"),
                ]
            )
        return d.result([])

    env = d.make_v2_env(
        tmp_path / "cursor-cap", raw=raw, handler=handler
    )
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-cursor-cap",
        association_confirmed=False,
        now=env.clock.now(),
    )
    assert "ambiguous_association" in draft.unresolved
    assert "own_associations=unavailable" in draft.artifacts.report
    assert "candidate=project123/normal" in draft.artifacts.report
    assert "candidate=project123/debug" in draft.artifacts.report


async def test_root_home_base_collision_is_detected(tmp_path):
    raw = copy.deepcopy(d.raw_without_hooks())
    foreign = copy.deepcopy(raw["targets"]["rosi"])
    raw["targets"]["foreign-root"] = foreign
    env = d.make_v2_env(tmp_path / "root-collision", raw=raw)
    # Model a pre-existing/runtime snapshot target whose root home_base would
    # now be rejected at config load; draft collision handling must still
    # detect it defensively without naming the foreign target.
    targets = dict(env.snapshot.config.targets)
    targets["foreign-root"] = dataclasses.replace(
        targets["foreign-root"], home_base="/"
    )
    snapshot = dataclasses.replace(
        env.snapshot,
        config=dataclasses.replace(env.snapshot.config, targets=targets),
    )
    draft = await env.service.create(
        snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-root-v100",
        now=env.clock.now(),
    )
    assert "path_collision:home_base" in draft.unresolved
    assert "home_base path collision with another target" in (
        draft.artifacts.toml_fragment
    )
    assert "foreign-root" not in draft.artifacts.report


def test_installer_rejects_group_or_world_writable_root_dir(tmp_path):
    root = tmp_path / "rootdir"
    root.mkdir(mode=0o700)
    config = inst.write_config(root)
    revision = inst.current_revision(config)
    before = config.read_bytes()
    for mode in (0o770, 0o707):
        root.chmod(mode)
        assert (root.stat().st_mode & 0o777) == mode
        with pytest.raises(InstallerError) as unsafe:
            installer_preview(
                config,
                inst.FRAGMENT,
                target_name="rosi-long",
                expected_revision=revision,
            )
        assert unsafe.value.code == "unsafe_permissions"
        assert config.read_bytes() == before
    root.chmod(0o700)

@pytest.mark.parametrize(
    "field,value",
    [
        ("client_key", "/home/operator/.ssh/rotated-key"),
        ("client_public_key", "/home/operator/.ssh/rotated-key.pub"),
        ("agent_path", "/tmp/rotated-agent.sock"),
        ("client_key_sha256", "SHA256:" + "A" * 43),
        ("known_hosts", "/home/operator/.ssh/known_hosts_rotated"),
        ("host_key_sha256", d.PIN_A),
        ("route_host_key_sha256", d.PIN_B),
        ("host_key_check", "off"),
        ("host_key_algorithms", ("ssh-ed25519",)),
        ("connect_mode", "dedicated"),
        ("auto_connect", True),
        ("interactive_auth", True),
        ("node_info", ("GPU nvidia", "x86 CPU")),
        ("provision_timeout", 300.0),
        ("connect_command_mode", "always"),
        ("route_control", "operator"),
    ],
)
async def test_source_revision_digests_rendered_target_fields(
    tmp_path, field, value
):
    raw = d.raw_without_hooks()
    if field == "client_key_sha256":
        del raw["targets"]["rosi"]["client_key"]
        raw["targets"]["rosi"]["agent_path"] = "/run/agent.sock"
    env = d.make_v2_env(tmp_path / field, raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-source",
        now=env.clock.now(),
    )
    changed_target = dataclasses.replace(
        env.snapshot.config.targets["rosi"], **{field: value}
    )
    changed_revision = draft_module._source_revision_for(
        changed_target, env.snapshot.targets["rosi"]
    )
    assert changed_revision != draft.source_revision
    changed_config = dataclasses.replace(
        env.snapshot.config,
        targets={**env.snapshot.config.targets, "rosi": changed_target},
    )
    changed_snapshot = dataclasses.replace(env.snapshot, config=changed_config)
    with pytest.raises(PolicyError) as stale_export:
        env.service.export_artifacts(
            draft.draft_id,
            source_target="rosi",
            snapshot=changed_snapshot,
            now=env.clock.now() + 1,
        )
    assert stale_export.value.code == "stale_policy"
    with pytest.raises(PolicyError) as stale_validation:
        await env.service.validate_offline(
            draft,
            principal="alpaka",
            snapshot=changed_snapshot,
            now=env.clock.now() + 1,
        )
    assert stale_validation.value.code == "stale_policy"


async def test_rotated_client_key_blocks_unredacted_export_and_install(tmp_path):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-source",
        now=env.clock.now(),
    )
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert d.CLIENT_KEY_PATH in full.toml_fragment
    changed_target = dataclasses.replace(
        env.snapshot.config.targets["rosi"], client_key="/home/operator/.ssh/new"
    )
    changed_config = dataclasses.replace(
        env.snapshot.config,
        targets={**env.snapshot.config.targets, "rosi": changed_target},
    )
    changed_snapshot = dataclasses.replace(env.snapshot, config=changed_config)
    with pytest.raises(PolicyError) as stale:
        env.service.export_artifacts(
            draft.draft_id,
            source_target="rosi",
            snapshot=changed_snapshot,
            now=env.clock.now() + 1,
        )
    assert stale.value.code == "stale_policy"

    config_path = tmp_path / "install-source" / "config.toml"
    config_path.parent.mkdir()
    changed_raw = d.raw_without_hooks()
    changed_raw["targets"]["rosi"]["client_key"] = "/home/operator/.ssh/new"
    config_path.write_text(
        d._render_generic_toml(changed_raw), encoding="utf-8"
    )
    config_path.chmod(0o600)
    with pytest.raises(InstallerError) as stale_install:
        installer_preview(
            config_path,
            full.toml_fragment,
            target_name=draft.name,
        )
    assert stale_install.value.code == "stale_revision"


async def test_source_revision_digests_recipe_and_environment_build_revision(
    tmp_path,
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-source",
        now=env.clock.now(),
    )
    target = env.snapshot.config.targets["rosi"]
    policy = env.snapshot.targets["rosi"]

    recipe = target.environment_recipes["development"]
    changed_recipe = dataclasses.replace(recipe, build_revision="rev-2")
    changed_target = dataclasses.replace(
        target,
        environment_recipes={
            **target.environment_recipes,
            "development": changed_recipe,
        },
    )
    assert (
        draft_module._source_revision_for(changed_target, policy)
        != draft.source_revision
    )
    changed_config = dataclasses.replace(
        env.snapshot.config,
        targets={**env.snapshot.config.targets, "rosi": changed_target},
    )
    changed_snapshot = dataclasses.replace(env.snapshot, config=changed_config)
    with pytest.raises(PolicyError) as stale_recipe:
        env.service.export_artifacts(
            draft.draft_id,
            source_target="rosi",
            snapshot=changed_snapshot,
            now=env.clock.now() + 1,
        )
    assert stale_recipe.value.code == "stale_policy"

    queue = policy.queues["q-v100"]
    queue_env = queue.environments["development"]
    changed_env = dataclasses.replace(queue_env, build_revision="env-2")
    changed_queue = dataclasses.replace(
        queue,
        environments={**queue.environments, "development": changed_env},
    )
    changed_policy = dataclasses.replace(
        policy, queues={**policy.queues, "q-v100": changed_queue}
    )
    assert (
        draft_module._source_revision_for(target, changed_policy)
        != draft.source_revision
    )


async def test_draft_store_reconciles_untracked_records_and_prunes_orphan(
    tmp_path,
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft_a = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-index-a",
        now=env.clock.now(),
    )
    draft_b = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-index-b",
        now=env.clock.now(),
    )
    store = env.service._store
    entry_a = store._entry_for_record(store.load(draft_a.draft_id))
    entry_b = store._entry_for_record(store.load(draft_b.draft_id))
    # Simulate a crash after the record-file write but before the index write.
    store._write_index("alpaka", [entry_a])
    listed = env.service.list_drafts("alpaka", now=env.clock.now())
    ids = {item.draft_id for item in listed}
    assert ids == {draft_a.draft_id, draft_b.draft_id}
    indexed = {entry["draft_id"] for entry in store._load_index("alpaka")}
    assert indexed == {draft_a.draft_id, draft_b.draft_id}

    # An untracked record past expiry+grace is recovered then pruned without
    # touching the still-valid indexed drafts.
    draft_c = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-index-c",
        now=env.clock.now(),
    )
    record_c = store.load(draft_c.draft_id)
    assert isinstance(record_c, dict)
    record_c["expires_at"] = (
        env.clock.now() - draft_module.DRAFT_PRUNE_GRACE_SECONDS - 10
    )
    _atomic_write_json_file(
        store.draft_path(draft_c.draft_id), record_c, mode=0o600
    )
    store._write_index("alpaka", [entry_a, entry_b])
    listed_valid = env.service.list_drafts("alpaka", now=env.clock.now())
    valid_ids = {item.draft_id for item in listed_valid}
    assert valid_ids == {draft_a.draft_id, draft_b.draft_id}
    assert not store.draft_path(draft_c.draft_id).exists()


async def test_failed_index_write_leaves_no_unrecovered_orphan(
    tmp_path, monkeypatch
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft_a = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-crash-a",
        now=env.clock.now(),
    )
    store = env.service._store
    real_write_index = store._write_index
    state = {"failed": False}

    def failing_write_index(principal, entries):
        if not state["failed"]:
            state["failed"] = True
            raise OSError("injected draft index write failure")
        return real_write_index(principal, entries)

    monkeypatch.setattr(store, "_write_index", failing_write_index)
    with pytest.raises(OSError):
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            "rosi-crash-b",
            now=env.clock.now(),
        )
    assert state["failed"] is True
    draft_files = sorted(store.root.glob("draft-*.json"))
    assert len(draft_files) == 2  # the valid record was already committed
    listed = env.service.list_drafts("alpaka", now=env.clock.now())
    listed_ids = {item.draft_id for item in listed}
    assert draft_a.draft_id in listed_ids
    assert len(listed_ids) == len(draft_files) == 2
    assert len(store._load_index("alpaka")) == 2


def test_installer_fragment_rejects_include_and_unsupported_top_level(tmp_path):
    root = tmp_path / "fragment-include"
    root.mkdir()
    config = inst.write_config(root)
    revision = inst.current_revision(config)
    before = config.read_bytes()
    evil = root / "evil.toml"
    evil.write_text(
        '[clients.injected]\ntoken = "injected-token"\naccess = {}\n\n'
        '[presets.injected]\ntarget = "rosi"\n\n'
        '[targets.extra]\ntransport = "tunnel"\n'
        'ssh_targets = ["rosi"]\nuser = "agent"\n'
        'client_key = "/home/operator/.ssh/computemcp"\n',
        encoding="utf-8",
    )
    include_fragment = f'include = ["{evil}"]\n' + inst.FRAGMENT
    for call in ("preview", "apply"):
        with pytest.raises(InstallerError) as included:
            if call == "preview":
                installer_preview(
                    config,
                    include_fragment,
                    target_name="rosi-long",
                    expected_revision=revision,
                )
            else:
                installer_apply(
                    config,
                    include_fragment,
                    target_name="rosi-long",
                    expected_revision=revision,
                    confirm_digest=draft_module._sha256_text(include_fragment),
                )
        assert included.value.code == "invalid_fragment"
    assert config.read_bytes() == before
    assert not (root / "systems").exists()

    bad_top_level = (
        '[pagination]\ndefault = 5\nmax = 10\n'
        'cursor-max-offset = 10\n'
    ) + inst.FRAGMENT
    with pytest.raises(InstallerError) as unsupported:
        installer_preview(
            config,
            bad_top_level,
            target_name="rosi-long",
            expected_revision=revision,
        )
    assert unsupported.value.code == "invalid_fragment"
    assert config.read_bytes() == before


def test_installer_preview_stages_outside_readonly_config_dir_and_maps_oserror(
    tmp_path, monkeypatch
):
    root = tmp_path / "readonly-preview"
    root.mkdir(mode=0o700)
    config = inst.write_config(root)
    revision = inst.current_revision(config)
    before = config.read_bytes()
    root.chmod(0o500)
    try:
        preview = installer_preview(
            config,
            inst.FRAGMENT,
            target_name="rosi-long",
            expected_revision=revision,
        )
    finally:
        root.chmod(0o700)
    assert preview.status == "ready"
    assert preview.validated is True
    assert config.read_bytes() == before
    assert not (root / "systems").exists()
    assert inst.leftovers(root) == []

    def failing_mkdtemp(*_args, **_kwargs):
        raise PermissionError("injected staging permission failure")

    monkeypatch.setattr(draft_module.tempfile, "mkdtemp", failing_mkdtemp)
    with pytest.raises(InstallerError) as staged:
        installer_preview(
            config,
            inst.FRAGMENT,
            target_name="rosi-long",
            expected_revision=revision,
        )
    assert staged.value.code == "validation_failed"
    assert config.read_bytes() == before


def test_installer_apply_post_replace_fsync_failure_restores_root_and_removes_fragment(
    tmp_path, monkeypatch
):
    root = tmp_path / "fsync-root"
    root.mkdir()
    config = inst.write_config(root)
    revision = inst.current_revision(config)
    before = config.read_bytes()
    real_fsync_dir = draft_module._fsync_dir
    root_calls = {"count": 0}

    def failing_fsync_dir(path):
        if Path(path) == root:
            root_calls["count"] += 1
            if root_calls["count"] == 2:
                raise OSError(errno.EIO, "injected post-replace fsync failure")
        return real_fsync_dir(path)

    monkeypatch.setattr(draft_module, "_fsync_dir", failing_fsync_dir)
    with pytest.raises(InstallerError) as failed:
        installer_apply(
            config,
            inst.FRAGMENT,
            target_name="rosi-long",
            expected_revision=revision,
            confirm_digest=draft_module._sha256_text(inst.FRAGMENT),
        )
    assert failed.value.code == "apply_failed"
    assert any("restored" in note for note in failed.value.recovery_notes)
    assert any(
        "staged fragment removed" in note for note in failed.value.recovery_notes
    )
    assert config.read_bytes() == before
    assert not (root / "systems" / "rosi-long.toml").exists()
    assert inst.leftovers(root) == []

    monkeypatch.setattr(draft_module, "_fsync_dir", real_fsync_dir)
    retry = installer_apply(
        config,
        inst.FRAGMENT,
        target_name="rosi-long",
        expected_revision=revision,
        confirm_digest=draft_module._sha256_text(inst.FRAGMENT),
    )
    assert retry.status == "installed"
    assert "rosi-long" in inst.load_config(config).targets


@pytest.mark.parametrize(
    "overrides",
    [
        {"sbatch": {"mem": ["8G"]}},
        {"nodes": ["2"]},
        {"mem-per-node": ["8G"]},
    ],
)
async def test_draft_preview_and_validate_reject_invalid_stored_overrides(
    tmp_path, overrides
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-invalid-overrides",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    store = env.service._store
    record = store.load(draft.draft_id)
    rev = record["revisions"]["1"]
    render = rev["render"]
    render["spec"]["overrides"] = copy.deepcopy(overrides)
    rev["spec"]["overrides"] = copy.deepcopy(overrides)
    payload = rev["digest_payload"]
    payload["overrides"] = copy.deepcopy(overrides)
    digest = draft_module._digest_value(payload)
    rev["digest"] = digest
    render["digest"] = digest
    store.save(record)

    with pytest.raises(PolicyError) as validation:
        await env.service.validate_offline(
            draft,
            principal="alpaka",
            snapshot=env.snapshot,
            now=env.clock.now(),
        )
    assert validation.value.code == "invalid_request"
    with pytest.raises(PolicyError) as preview:
        env.service.render_installer_artifacts(
            draft,
            redact=False,
            principal="alpaka",
            snapshot=env.snapshot,
            now=env.clock.now(),
        )
    assert preview.value.code == "invalid_request"
    with pytest.raises(PolicyError) as got:
        env.service.get(
            "alpaka",
            draft.draft_id,
            snapshot=env.snapshot,
            now=env.clock.now(),
        )
    assert got.value.code == "invalid_request"


@pytest.mark.parametrize("bad_spec", [[], "invalid-spec", 7])
async def test_draft_integrity_rejects_non_mapping_stored_spec(tmp_path, bad_spec):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-bad-spec",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    store = env.service._store
    record = store.load(draft.draft_id)
    rev = record["revisions"]["1"]
    rev["render"]["spec"] = copy.deepcopy(bad_spec)
    store.save(record)
    with pytest.raises(PolicyError) as corrupted:
        env.service.get(
            "alpaka",
            draft.draft_id,
            snapshot=env.snapshot,
            now=env.clock.now(),
        )
    assert corrupted.value.code == "stale_draft"


def test_installer_preview_maps_loader_oserror_to_installer_error(
    tmp_path, monkeypatch
):
    root = tmp_path / "loader-oserror"
    root.mkdir()
    config = inst.write_config(root)
    revision = inst.current_revision(config)
    before = config.read_bytes()
    real_load = draft_module.load_config

    def failing_load(path, *args, **kwargs):
        if Path(path) != config:
            raise PermissionError("injected unreadable include or token file")
        return real_load(path, *args, **kwargs)

    monkeypatch.setattr(draft_module, "load_config", failing_load)
    with pytest.raises(InstallerError) as failed:
        installer_preview(
            config,
            inst.FRAGMENT,
            target_name="rosi-long",
            expected_revision=revision,
        )
    assert failed.value.code == "validation_failed"
    assert config.read_bytes() == before


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("walltime", "10"),
        ("walltime_minutes", 11),
    ],
)
async def test_draft_preview_rejects_noncanonical_or_inconsistent_walltime(
    tmp_path, key, value
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-bad-walltime",
        walltime="00:10:00",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    store = env.service._store
    record = store.load(draft.draft_id)
    rev = record["revisions"]["1"]
    render = rev["render"]
    render["spec"][key] = value
    rev["spec"][key] = value
    if key == "walltime":
        rev["digest_payload"]["walltime"] = value
        digest = draft_module._digest_value(rev["digest_payload"])
        rev["digest"] = digest
        render["digest"] = digest
    store.save(record)
    with pytest.raises(PolicyError) as invalid:
        await env.service.validate_offline(
            draft,
            principal="alpaka",
            snapshot=env.snapshot,
            now=env.clock.now(),
        )
    assert invalid.value.code == "invalid_request"


@pytest.mark.parametrize(
    "overrides",
    [
        {"nodes": 2},
        {"gpus-per-node": 3},
        {"cpus-per-node": 25},
        {"mem-per-node": "150001M"},
    ],
)
async def test_draft_create_rejects_out_of_bounds_override_with_blocker(
    tmp_path, overrides
):
    env = d.make_v2_env(
        tmp_path / next(iter(overrides)),
        raw=d.raw_without_hooks(),
    )
    with pytest.raises(PolicyError) as invalid:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            "rosi-oob",
            association={"account": "project123", "qos": "normal"},
            overrides=overrides,
            now=env.clock.now(),
        )
    assert invalid.value.code == "plan_invalid"
    assert env.service.list_drafts("alpaka", now=env.clock.now()) == ()


async def test_confirm_association_preserves_validation_and_untested_shapes(
    tmp_path,
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-confirm-validation",
        association={"account": "project123", "qos": "normal"},
        walltime="00:30:00",
        now=env.clock.now(),
    )
    confirmed = env.service.confirm_association(
        draft.draft_id,
        snapshot=env.snapshot,
        now=env.clock.now() + 1,
    )
    report = confirmed.artifacts.report
    assert "syntax=ok (isolated candidate config accepted by real loader)" in report
    assert "plan_preview=ok" in report
    assert "default_plan=ok" in report
    assert "untested: nodes=1,gpus=1,cpus=12,memory_mib=75000,time_minutes=60" in report


async def test_confirm_association_revalidates_before_promotion(tmp_path):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-confirm-fail",
        association={"account": "project123", "qos": "normal"},
        now=env.clock.now(),
    )

    def fail_plan(**kwargs):
        raise draft_module.PlanInvalid("forced validation failure")

    original = draft_module._resolve_candidate_plan
    draft_module._resolve_candidate_plan = fail_plan
    try:
        with pytest.raises(PolicyError) as failed:
            env.service.confirm_association(
                draft.draft_id,
                snapshot=env.snapshot,
                now=env.clock.now() + 1,
            )
    finally:
        draft_module._resolve_candidate_plan = original
    assert failed.value.code == "plan_invalid"
    unchanged = env.service.get(
        "alpaka",
        draft.draft_id,
        snapshot=env.snapshot,
        now=env.clock.now() + 2,
    )
    assert "association_operator_confirmation_required" in unchanged.unresolved
    full = env.service.render_installer_artifacts(
        unchanged,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now() + 2,
    )
    assert full.installer is None


async def test_confirm_association_keeps_incomplete_validation_error(tmp_path):
    def handler(target, request):
        if request.kind == "discover_partitions":
            record = d.node_record(
                "gpu-v100-int", **d.PARTITION_NODES["gpu-v100-int"]
            )
            record["memory_mib"] = None
            return d.result([record])
        return d.result([])

    env = d.make_v2_env(
        tmp_path / "env", raw=d.raw_without_hooks(), handler=handler
    )
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-confirm-incomplete",
        association={"account": "project123", "qos": "normal"},
        now=env.clock.now(),
    )
    assert "missing_memory" in draft.unresolved

    def fail_plan(**kwargs):
        raise draft_module.PlanInvalid("forced validation failure")

    original = draft_module._resolve_candidate_plan
    draft_module._resolve_candidate_plan = fail_plan
    try:
        confirmed = env.service.confirm_association(
            draft.draft_id,
            snapshot=env.snapshot,
            now=env.clock.now() + 1,
        )
    finally:
        draft_module._resolve_candidate_plan = original
    assert confirmed.status == "incomplete"
    assert "missing_memory" in confirmed.unresolved
    assert "offline_validation=incomplete" in confirmed.artifacts.report
    assert confirmed.artifacts.installer is None


async def test_validate_offline_distinguishes_syntax_load_and_plan_errors(
    tmp_path, monkeypatch
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-syntax",
        now=env.clock.now(),
    )
    original = draft_module._resolve_candidate_plan

    def invalid_toml(**kwargs):
        kwargs["fragment_text"] = "not = ["
        return original(**kwargs)

    monkeypatch.setattr(draft_module, "_resolve_candidate_plan", invalid_toml)
    toml_validation = await env.service.validate_offline(
        draft,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert toml_validation["syntax_ok"] is False
    assert toml_validation["plan_valid"] is False
    assert toml_validation["issues"] == ["plan_invalid"]

    def loader_failure(path):
        raise draft_module.ConfigError("candidate loader rejected config")

    monkeypatch.setattr(draft_module, "_resolve_candidate_plan", original)
    monkeypatch.setattr(draft_module, "load_config", loader_failure)
    loader_validation = await env.service.validate_offline(
        draft,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert loader_validation["syntax_ok"] is False
    assert loader_validation["plan_valid"] is False
    assert loader_validation["issues"] == ["plan_invalid"]

    def semantic_failure(**kwargs):
        raise draft_module.PlanInvalid("override 'nodes' is out of range")

    monkeypatch.setattr(draft_module, "_resolve_candidate_plan", semantic_failure)
    semantic_validation = await env.service.validate_offline(
        draft,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert semantic_validation["syntax_ok"] is True
    assert semantic_validation["plan_valid"] is False
    assert semantic_validation["issues"] == ["plan_invalid"]


def test_validate_sbatch_test_request_rejects_trailing_newline_draft_id():
    with pytest.raises(PolicyError) as invalid:
        validate_sbatch_test_request(
            {"draft_id": "draft-" + "a" * 24 + "\n", "revision": 1}
        )
    assert invalid.value.code == "invalid_request"


def test_validate_sbatch_test_request_rejects_bad_memory_override():
    with pytest.raises(PolicyError) as invalid:
        validate_sbatch_test_request(
            {"queue": "next", "overrides": {"mem-per-node": "1.5M"}}
        )
    assert invalid.value.code == "invalid_request"


def test_toml_quote_escapes_delete_character():
    quoted = draft_module._toml_quote("a\x7fb")
    assert quoted == '"a\\u007fb"'
    rendered = draft_module._render_generic_toml({"value": "a\x7fb"})
    assert "\\u007f" in rendered
    assert tomllib.loads(rendered) == {"value": "a\x7fb"}


async def test_non_default_target_scalars_preserved_in_draft_fragment(tmp_path):
    raw = d.raw_without_hooks()
    target_raw = raw["targets"]["rosi"]
    target_raw["connect_backoff_initial"] = 30.0
    target_raw["connect_backoff_max"] = 300.0
    target_raw["agent"] = [{"agent": "opencode", "model": "test-model"}]
    target_raw["close_command_timeout"] = 45.0
    target_raw["connect_command_timeout"] = 55.0
    env = d.make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-scalars",
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    rendered = parsed["targets"]["rosi-scalars"]
    assert rendered["connect_backoff_initial"] == 30.0
    assert rendered["connect_backoff_max"] == 300.0
    assert rendered["agent"] == [{"agent": "opencode", "model": "test-model"}]
    assert rendered["close_command_timeout"] == 45.0
    assert rendered["connect_command_timeout"] == 55.0

    policy = env.snapshot.targets["rosi"]
    source_target = env.snapshot.config.targets["rosi"]
    for field, value in (
        ("connect_backoff_initial", 31.0),
        ("connect_backoff_max", 301.0),
        ("agent", (("opencode", "other-model"),)),
        ("close_command_timeout", 46.0),
        ("connect_command_timeout", 56.0),
    ):
        changed = dataclasses.replace(source_target, **{field: value})
        assert (
            draft_module._source_revision_for(changed, policy)
            != draft.source_revision
        )


async def test_non_default_route_control_preserved_in_draft_fragment(tmp_path):
    raw = d.raw_without_hooks()
    raw["targets"]["rosi"]["route_control"] = "operator"
    env = d.make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-route",
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    assert parsed["targets"]["rosi-route"]["route_control"] == "operator"


async def test_draft_drops_manual_mem_per_gpu_for_injected_memory_mapping(
    tmp_path,
):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    target = env.snapshot.config.targets["rosi"]
    stage = dataclasses.replace(
        target.slurm.sbatch,
        options={**target.slurm.sbatch.options, "mem-per-gpu": "8G"},
    )
    modified_target = dataclasses.replace(
        target, slurm=dataclasses.replace(target.slurm, sbatch=stage)
    )
    modified_config = dataclasses.replace(
        env.snapshot.config,
        targets={**env.snapshot.config.targets, "rosi": modified_target},
    )
    snapshot = dataclasses.replace(env.snapshot, config=modified_config)
    draft = await env.service.create(
        snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-mem",
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    sbatch = parsed["targets"]["rosi-mem"]["slurm"]["sbatch"]
    assert "mem-per-gpu" not in sbatch
    assert sbatch["mapping"]["memory-per-node"] == "mem"
    assert draft_module._clean_stage_options(
        {"mem": "2G", "mem-per-gpu": "8G"}
    ) == {}


@pytest.mark.parametrize("now", [10**400, 1e20, -1e20])
async def test_out_of_range_now_rejected_as_invalid_request(tmp_path, now):
    env = d.make_v2_env(tmp_path / "env", raw=d.raw_without_hooks())
    with pytest.raises(PolicyError) as invalid:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            "rosi-bad-now",
            now=now,
        )
    assert invalid.value.code == "invalid_request"
