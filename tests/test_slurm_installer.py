# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Installer artifact preview/apply/recovery tests (S4b, D05).

All operations run against per-test temporary roots; nothing touches a live
configuration, ACL, scheduler or gateway reload.  Every test asserts that
preview is read-only and that apply is explicit, idempotent and rolls back.
"""

from __future__ import annotations

import errno
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from compute_mcp.config import ConfigError, load_config
from compute_mcp.slurm_draft import (
    InstallerError,
    SlurmDraftService,
    _render_generic_toml,
    _render_installer_script,
    _sha256_text,
    installer_apply,
    installer_preview,
)

FRAGMENT = """# computeMCP draft target fragment for rosi-long.
[targets.rosi-long]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 2222
user = "agent"
job_transport = "direct"
sharing = "unknown"
cluster_id = "rosi-cluster"

[targets.rosi-long.container]
runtime = "apptainer"
storage-root = "/scratch/agent/computemcp"
image = "docker://ubuntu:24.04"

[targets.rosi-long.node]
cpus = 64
gpus = 4
memory = "64000M"

[targets.rosi-long.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 1

[targets.rosi-long.slurm]
resource-pool = "rosi-pool"
default-queue = "gpu-long"

[targets.rosi-long.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi-long.slurm.sbatch-map]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"

[targets.rosi-long.slurm.srun]
ntasks-per-node = 1

[targets.rosi-long.slurm.srun-map]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.rosi-long.slurm.queues.gpu-long]
partition = "gpu-long"
account = "proj-a"
qos = "normal"
max-nodes = 1
max-gpus-per-node = 4
max-cpus-per-node = 64
max-mem-per-node = "64000M"
max-time = "01:00:00"
default-time = "00:10:00"
"""

def config_raw() -> dict:
    return {
        "clients": {
            "A": {
                "token": "tok-a",
                "targets": ["rosi"],
                "job_limits": {"rosi": 1},
                "allowed_queues": {"rosi": ["q"]},
            }
        },
        "resource_pools": {
            "rosi-pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 16,
                "max-total-cpus": 256,
                "max-total-memory": "512000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "rosi": {
                "transport": "direct",
                "user": "agent",
                "cluster_id": "rosi-cluster",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/computemcp",
                    "image": "docker://ubuntu:24.04",
                },
                "node": {"cpus": 64, "gpus": 4, "memory": "64000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 1,
                },
                "slurm": {
                    "resource-pool": "rosi-pool",
                    "default-queue": "q",
                    "sbatch": {
                        "partition": "gpu-debug",
                        "account": "proj",
                        "qos": "normal",
                        "time": "00:10:00",
                        "ntasks-per-node": 1,
                    },
                    "sbatch-map": {
                        "nodes": "nodes",
                        "gpus-per-node": "gres",
                        "cpus-per-node": "cpus-per-task",
                        "memory-per-node": "mem",
                    },
                    "srun": {"ntasks-per-node": 1},
                    "srun-map": {
                        "nodes": "nodes",
                        "cpus-per-node": "cpus-per-task",
                    },
                    "queues": {
                        "q": {
                            "partition": "gpu-debug",
                            "account": "proj",
                            "qos": "normal",
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:10:00",
                            "default-time": "00:10:00",
                        }
                    },
                },
            }
        },
    }


def write_config(tmp_path: Path, *, raw=None, include=None) -> Path:
    path = tmp_path / "config.toml"
    text = _render_generic_toml(raw if raw is not None else config_raw())
    if include:
        quoted = ", ".join(json.dumps(entry) for entry in include)
        text = f"include = [{quoted}]\n\n" + text
    path.write_text(text, encoding="utf-8")
    path.chmod(0o600)
    return path


def current_revision(config_path: Path) -> str:
    config = load_config(config_path)
    assert config.policy_snapshot is not None
    return str(config.policy_snapshot.revision)


def leftovers(tmp_path: Path) -> list[str]:
    return sorted(
        name
        for name in os.listdir(tmp_path)
        if name.startswith(".computemcp-") or ".install.lock" in name or ".tmp-" in name
    )


def test_d05_installer_preview_is_read_only_and_redacted(tmp_path):
    config_path = write_config(tmp_path)
    before = config_path.read_bytes()
    revision = current_revision(config_path)
    fragment = FRAGMENT.replace(
        'cluster_id = "rosi-cluster"',
        'cluster_id = "rosi-cluster"\n'
        'host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"',
    )
    preview = installer_preview(
        config_path,
        fragment,
        target_name="rosi-long",
        expected_revision=revision,
        redacted=True,
    )
    assert preview.validated is True
    assert preview.status == "ready"
    assert preview.redacted is True
    assert preview.destination_exists is False
    assert preview.include_present is False
    assert preview.config_revision_before == revision
    assert preview.config_revision_after is not None
    assert preview.changed_files == ("systems/rosi-long.toml", "config.toml")
    assert "SHA256:abcdefghijklmnopqrstuvwxyz0123456789" not in preview.diff
    assert "SHA256:REDACTED" in preview.diff
    assert "--- /dev/null" in preview.diff
    assert preview.target_name == "rosi-long"
    assert preview.include_entry == "systems/rosi-long.toml"
    # Preview leaves the config and filesystem untouched.
    assert config_path.read_bytes() == before
    assert not (tmp_path / "systems").exists()
    assert leftovers(tmp_path) == []

    # Non-redacted preview shows the full value (operator view).
    operator_preview = installer_preview(
        config_path,
        fragment,
        target_name="rosi-long",
        expected_revision=revision,
        redacted=False,
    )
    assert "SHA256:abcdefghijklmnopqrstuvwxyz0123456789" in operator_preview.diff
    assert config_path.read_bytes() == before
    assert leftovers(tmp_path) == []

    with pytest.raises(InstallerError) as stale:
        installer_preview(
            config_path,
            FRAGMENT,
            target_name="rosi-long",
            expected_revision="sha256:stale",
        )
    assert stale.value.code == "stale_revision"
    with pytest.raises(InstallerError) as digest:
        installer_preview(
            config_path,
            FRAGMENT,
            target_name="rosi-long",
            expected_digest="sha256:" + "0" * 64,
        )
    assert digest.value.code == "digest_mismatch"
    assert config_path.read_bytes() == before

    # A redacted/unresolved draft artifact is refused rather than installed.
    redacted_fragment = FRAGMENT.replace(
        'cluster_id = "rosi-cluster"',
        'cluster_id = "rosi-cluster"\nhost_key_sha256 = "SHA256:REDACTED"',
    )
    with pytest.raises(InstallerError) as redacted_artifact:
        installer_preview(
            config_path, redacted_fragment, target_name="rosi-long"
        )
    assert redacted_artifact.value.code == "unresolved_artifact"
    with pytest.raises(InstallerError) as redacted_apply:
        installer_apply(
            config_path,
            redacted_fragment,
            target_name="rosi-long",
            expected_revision=revision,
            confirm_digest=_sha256_text(redacted_fragment),
        )
    assert redacted_apply.value.code == "unresolved_artifact"
    assert config_path.read_bytes() == before
    assert leftovers(tmp_path) == []


def test_d05_installer_apply_atomic_idempotent_and_no_acl_write(tmp_path):
    config_path = write_config(tmp_path)
    before_config = config_path.read_bytes()
    before_loaded = load_config(config_path)
    revision = current_revision(config_path)
    preview = installer_preview(
        config_path, FRAGMENT, target_name="rosi-long", expected_revision=revision
    )
    assert preview.status == "ready"
    result = installer_apply(
        config_path,
        FRAGMENT,
        target_name="rosi-long",
        expected_revision=revision,
        confirm_digest=preview.fragment_digest,
    )
    assert result.status == "installed"
    assert result.config_revision_before == revision
    assert result.config_revision_after != revision
    destination = tmp_path / "systems" / "rosi-long.toml"
    assert destination.is_file()
    assert stat.S_IMODE(destination.stat().st_mode) == 0o600
    assert destination.read_text(encoding="utf-8") == FRAGMENT
    assert "systems/rosi-long.toml" in config_path.read_text(encoding="utf-8")
    loaded = load_config(config_path)
    assert "rosi-long" in loaded.targets
    # ACLs are never edited automatically: the client entry is unchanged.
    assert loaded.clients["A"].targets == before_loaded.clients["A"].targets
    assert loaded.clients["A"].job_limits == before_loaded.clients["A"].job_limits
    assert "rosi-long" not in loaded.clients["A"].targets
    assert leftovers(tmp_path) == []

    after_bytes = config_path.read_bytes()
    rerun = installer_apply(
        config_path,
        FRAGMENT,
        target_name="rosi-long",
        expected_revision=result.config_revision_after,
        confirm_digest=preview.fragment_digest,
    )
    assert rerun.status == "already_installed"
    assert rerun.changed_files == ()
    assert rerun.diff == ""
    assert config_path.read_bytes() == after_bytes
    preview2 = installer_preview(
        config_path, FRAGMENT, target_name="rosi-long"
    )
    assert preview2.status == "already_installed"
    assert preview2.changed_files == ()
    assert preview2.diff == ""
    assert config_path.read_bytes() == after_bytes
    assert leftovers(tmp_path) == []

    # Explicit operator safeguards.
    with pytest.raises(InstallerError) as no_confirm:
        installer_apply(
            config_path,
            FRAGMENT,
            target_name="rosi-long",
            expected_revision=result.config_revision_after,
        )
    assert no_confirm.value.code == "confirmation_required"
    with pytest.raises(InstallerError) as wrong_confirm:
        installer_apply(
            config_path,
            FRAGMENT,
            target_name="rosi-long",
            expected_revision=result.config_revision_after,
            confirm_digest="sha256:" + "1" * 64,
        )
    assert wrong_confirm.value.code == "confirmation_required"
    with pytest.raises(InstallerError) as no_revision:
        installer_apply(
            config_path,
            FRAGMENT,
            target_name="rosi-long",
            expected_revision=None,
            confirm_digest=preview.fragment_digest,
        )
    assert no_revision.value.code == "expected_revision_required"
    assert config_path.read_bytes() == after_bytes


def test_d05_installer_recovers_interrupted_stage_and_rolls_back(tmp_path):
    # (a) Crash after fragment write, before root include update: apply
    # recovers by completing the include, then reruns are idempotent.
    root_a = tmp_path / "recover"
    root_a.mkdir()
    config_a = write_config(root_a)
    systems = root_a / "systems"
    systems.mkdir()
    systems.chmod(0o755)
    staged = systems / "rosi-long.toml"
    staged.write_text(FRAGMENT, encoding="utf-8")
    staged.chmod(0o600)
    before_revision = current_revision(config_a)
    recovered = installer_apply(
        config_a,
        FRAGMENT,
        target_name="rosi-long",
        expected_revision=before_revision,
        confirm_digest=_sha256_text(FRAGMENT),
    )
    assert recovered.status == "installed"
    assert "systems/rosi-long.toml" in config_a.read_text(encoding="utf-8")
    assert "rosi-long" in load_config(config_a).targets
    rerun = installer_apply(
        config_a,
        FRAGMENT,
        target_name="rosi-long",
        expected_revision=recovered.config_revision_after,
        confirm_digest=_sha256_text(FRAGMENT),
    )
    assert rerun.status == "already_installed"

    # (b) Injected failure while atomically rewriting the root include: the
    # staged fragment and backup are removed and the config is unchanged.
    root_b = tmp_path / "fail_write"
    root_b.mkdir()
    config_b = write_config(root_b)
    original_b = config_b.read_bytes()
    revision_b = current_revision(config_b)
    import compute_mcp.slurm_draft as draft_module

    real_atomic = draft_module._atomic_write_text

    def failing_atomic(path, text, *, mode=0o600):
        if Path(path) == config_b:
            raise OSError(errno.EIO, "injected write failure")
        return real_atomic(path, text, mode=mode)

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(draft_module, "_atomic_write_text", failing_atomic)
    try:
        with pytest.raises(InstallerError) as failed:
            installer_apply(
                config_b,
                FRAGMENT,
                target_name="rosi-long",
                expected_revision=revision_b,
                confirm_digest=_sha256_text(FRAGMENT),
            )
    finally:
        monkeypatch.undo()
    assert failed.value.code == "apply_failed"
    assert any("staged fragment removed" in n for n in failed.value.recovery_notes)
    assert config_b.read_bytes() == original_b
    assert not (root_b / "systems" / "rosi-long.toml").exists()
    assert leftovers(root_b) == []
    # Unpatched rerun succeeds.
    clean = installer_apply(
        config_b,
        FRAGMENT,
        target_name="rosi-long",
        expected_revision=revision_b,
        confirm_digest=_sha256_text(FRAGMENT),
    )
    assert clean.status == "installed"
    assert "rosi-long" in load_config(config_b).targets

    # (c) Injected failure after the root include was replaced: rollback
    # restores the original config and removes the staged fragment.
    root_c = tmp_path / "fail_validate"
    root_c.mkdir()
    config_c = write_config(root_c)
    original_c = config_c.read_bytes()
    revision_c = current_revision(config_c)
    real_load = draft_module.load_config
    calls = {"config": 0}

    def failing_load(path, *args, **kwargs):
        if Path(path) == config_c:
            calls["config"] += 1
            if calls["config"] >= 2:
                raise ConfigError("injected post-install validation failure")
        return real_load(path, *args, **kwargs)

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(draft_module, "load_config", failing_load)
    try:
        with pytest.raises(InstallerError) as failed_c:
            installer_apply(
                config_c,
                FRAGMENT,
                target_name="rosi-long",
                expected_revision=revision_c,
                confirm_digest=_sha256_text(FRAGMENT),
            )
    finally:
        monkeypatch.undo()
    assert failed_c.value.code == "validation_failed"
    assert any("restored" in n for n in failed_c.value.recovery_notes)
    assert config_c.read_bytes() == original_c
    assert not (root_c / "systems" / "rosi-long.toml").exists()
    assert leftovers(root_c) == []
    retry = installer_apply(
        config_c,
        FRAGMENT,
        target_name="rosi-long",
        expected_revision=revision_c,
        confirm_digest=_sha256_text(FRAGMENT),
    )
    assert retry.status == "installed"
    assert "rosi-long" in load_config(config_c).targets


def test_d05_installer_rejects_symlink_traversal_duplicate_and_unsafe(tmp_path):
    root = tmp_path / "reject"
    root.mkdir()
    config = write_config(root)
    before = config.read_bytes()
    revision = current_revision(config)

    # Target / include path injection and traversal.
    for bad_target in ("../evil", "a/b", "", "x y"):
        with pytest.raises(InstallerError) as bad:
            installer_preview(
                config, FRAGMENT, target_name=bad_target, expected_revision=revision
            )
        assert bad.value.code == "invalid_target"
    for bad_include in (
        "../escape.toml",
        "/abs/path.toml",
        "systems/../x.toml",
        "systems/x.sh",
        "systems/x.toml; rm -rf /",
        "systems//x.toml",
        "",
    ):
        with pytest.raises(InstallerError) as bad:
            installer_preview(
                config,
                FRAGMENT,
                target_name="rosi-long",
                include_entry=bad_include,
                expected_revision=revision,
            )
        assert bad.value.code == "invalid_include_path"
        assert config.read_bytes() == before

    # Symlinked config file is rejected.
    link_config = root / "link-config.toml"
    link_config.symlink_to(config)
    with pytest.raises(InstallerError) as symlink_config:
        installer_preview(link_config, FRAGMENT, target_name="rosi-long")
    assert symlink_config.value.code == "symlink_rejected"

    # Symlinked include directory and destination are rejected.
    other = root / "other"
    other.mkdir()
    systems_link = root / "systems"
    systems_link.symlink_to(other)
    with pytest.raises(InstallerError) as symlink_dir:
        installer_preview(config, FRAGMENT, target_name="rosi-long")
    assert symlink_dir.value.code == "symlink_rejected"
    systems_link.unlink()
    systems = root / "systems"
    systems.mkdir(mode=0o755)
    target_file = root / "target.txt"
    target_file.write_text("x")
    dest_link = systems / "rosi-long.toml"
    dest_link.symlink_to(target_file)
    with pytest.raises(InstallerError) as symlink_dest:
        installer_preview(config, FRAGMENT, target_name="rosi-long")
    assert symlink_dest.value.code == "symlink_rejected"
    dest_link.unlink()

    # Existing destination with different content conflicts; no overwrite.
    dest_link.write_text(FRAGMENT + "# other\n", encoding="utf-8")
    dest_link.chmod(0o600)
    with pytest.raises(InstallerError) as conflict:
        installer_preview(config, FRAGMENT, target_name="rosi-long")
    assert conflict.value.code == "conflict"
    assert dest_link.read_text(encoding="utf-8").startswith(FRAGMENT)
    dest_link.unlink()

    # Unsafe permissions on config, destination or include directory.
    config.chmod(0o666)
    with pytest.raises(InstallerError) as unsafe_config:
        installer_preview(config, FRAGMENT, target_name="rosi-long")
    assert unsafe_config.value.code == "unsafe_permissions"
    config.chmod(0o600)
    dest_link.write_text(FRAGMENT, encoding="utf-8")
    dest_link.chmod(0o666)
    with pytest.raises(InstallerError) as unsafe_dest:
        installer_preview(config, FRAGMENT, target_name="rosi-long")
    assert unsafe_dest.value.code == "unsafe_permissions"
    dest_link.unlink()
    systems.chmod(0o777)
    with pytest.raises(InstallerError) as unsafe_dir:
        installer_preview(config, FRAGMENT, target_name="rosi-long")
    assert unsafe_dir.value.code == "unsafe_permissions"
    systems.chmod(0o755)

    # Duplicate target defined by another include file.
    other_fragment = FRAGMENT.replace("rosi-long", "rosi-long")
    other_file = systems / "other.toml"
    other_file.write_text(other_fragment, encoding="utf-8")
    other_file.chmod(0o600)
    dup_root = tmp_path / "dup_target"
    dup_root.mkdir()
    dup_config = write_config(dup_root, include=["../reject/systems/other.toml"])
    with pytest.raises(InstallerError) as duplicate:
        installer_preview(
            dup_config,
            FRAGMENT,
            target_name="rosi-long",
            include_entry="systems/rosi-long.toml",
        )
    assert duplicate.value.code == "duplicate_target"
    assert not (dup_root / "systems").exists()

    # Duplicate include entry when destination already matches.
    dup_inc_root = tmp_path / "dup_include"
    dup_inc_root.mkdir()
    dup_config_inc = write_config(
        dup_inc_root, include=["systems/rosi-long.toml", "systems/rosi-long.toml"]
    )
    systems_inc = dup_inc_root / "systems"
    systems_inc.mkdir(mode=0o755)
    dest_inc = systems_inc / "rosi-long.toml"
    dest_inc.write_text(FRAGMENT, encoding="utf-8")
    dest_inc.chmod(0o600)
    with pytest.raises(InstallerError) as duplicate_include:
        installer_preview(
            dup_config_inc, FRAGMENT, target_name="rosi-long"
        )
    assert duplicate_include.value.code == "duplicate_include"
    assert config.read_bytes() == before
    assert leftovers(root) == []


def test_d05_staged_installer_script_preview_and_apply_gating(tmp_path):
    root = tmp_path / "script"
    root.mkdir()
    config = write_config(root)
    before = config.read_bytes()
    revision = current_revision(config)
    digest = _sha256_text(FRAGMENT)
    script_text = _render_installer_script(
        target_name="rosi-long",
        include_entry="systems/rosi-long.toml",
        fragment_digest=digest,
        expected_revision=revision,
        fragment=FRAGMENT,
    )
    script = root / "configure-rosi-long.sh"
    script.write_text(script_text, encoding="utf-8")
    script.chmod(0o700)
    env = {
        **os.environ,
        "COMPUTEMCP_PYTHON": sys.executable,
        "TMPDIR": str(tmp_path),
    }
    preview = subprocess.run(
        ["sh", str(script), str(config)],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert preview.returncode == 0, preview.stderr
    payload = json.loads(preview.stdout)
    assert payload["status"] == "ready"
    assert payload["validated"] is True
    assert config.read_bytes() == before
    assert not (root / "systems").exists()

    refused = subprocess.run(
        ["sh", str(script), str(config), "--apply"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert refused.returncode == 3
    assert "COMPUTEMCP_INSTALL_CONFIRM" in refused.stderr
    assert config.read_bytes() == before
    assert not (root / "systems").exists()

    applied = subprocess.run(
        ["sh", str(script), str(config), "--apply"],
        env={**env, "COMPUTEMCP_INSTALL_CONFIRM": digest},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert applied.returncode == 0, applied.stderr
    applied_payload = json.loads(applied.stdout)
    assert applied_payload["status"] == "installed"
    assert (root / "systems" / "rosi-long.toml").read_text() == FRAGMENT
    assert "rosi-long" in load_config(config).targets
    rerun = subprocess.run(
        ["sh", str(script), str(config), "--apply"],
        env={**env, "COMPUTEMCP_INSTALL_CONFIRM": digest},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert rerun.returncode == 0, rerun.stderr
    assert json.loads(rerun.stdout)["status"] == "already_installed"
    assert leftovers(root) == []


def test_legacy_installer_accepts_fragment_trust_absent_and_rejects_mixed_payloads(tmp_path):
    root = tmp_path / "legacy"
    root.mkdir()
    config = write_config(root)
    revision = current_revision(config)
    preview = installer_preview(
        config, FRAGMENT, target_name="rosi-long", expected_revision=revision
    )
    assert preview.status == "ready"
    assert preview.validated is True
    assert preview.trust_status is None
    assert "trust_status" not in preview.to_dict()
    result = installer_apply(
        config,
        FRAGMENT,
        target_name="rosi-long",
        expected_revision=revision,
        confirm_digest=preview.fragment_digest,
    )
    assert result.status == "installed"
    assert result.trust_status is None
    assert "trust_status" not in result.to_dict()
    assert "rosi-long" in load_config(config).targets

    fresh = tmp_path / "reject"
    fresh.mkdir()
    config2 = write_config(fresh)
    before = config2.read_bytes()
    with pytest.raises(InstallerError) as acl_fragment:
        installer_preview(
            config2,
            FRAGMENT + '\n[clients.injected]\ntoken = "t"\naccess = {}\n',
            target_name="rosi-long",
        )
    assert acl_fragment.value.code == "acl_not_in_fragment"
    with pytest.raises(InstallerError) as version_fragment:
        installer_preview(
            config2,
            "config-version = 2\n" + FRAGMENT,
            target_name="rosi-long",
        )
    assert version_fragment.value.code == "invalid_fragment"
    assert config2.read_bytes() == before
    assert not (fresh / "systems").exists()


def test_installer_rejects_root_presets_in_target_fragment(tmp_path):
    config_path = write_config(tmp_path)
    revision = current_revision(config_path)
    before = config_path.read_bytes()
    with pytest.raises(InstallerError) as rejected:
        installer_preview(
            config_path,
            FRAGMENT
            + '\n[presets.rosi-short]\n'
            + 'target = "rosi"\n',
            target_name="rosi-long",
            expected_revision=revision,
        )
    assert rejected.value.code == "invalid_fragment"
    with pytest.raises(InstallerError) as client_rejected:
        installer_preview(
            config_path,
            FRAGMENT
            + '\n[clients.ci.presets.rosi-short]\n'
            + 'max-jobs = 1\n',
            target_name="rosi-long",
            expected_revision=revision,
        )
    assert client_rejected.value.code == "acl_not_in_fragment"
    assert config_path.read_bytes() == before
    assert not (tmp_path / "systems").exists()
