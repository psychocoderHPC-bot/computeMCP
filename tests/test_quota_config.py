# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Per-client, per-target private-job quota configuration.

These tests cover the configuration foundation only: parsing ``job_limits``,
the effective-limit accessor, the approval helper, and writing limits through
``append_client``.  Quota enforcement and reservation are out of scope.
"""

from __future__ import annotations

import json
import textwrap
import tomllib
from pathlib import Path

import pytest

from compute_mcp.auth import AuthError, Authenticator, hash_token
from compute_mcp.config import (
    DEFAULT_JOB_LIMIT,
    ClientConfig,
    ConfigError,
    append_client,
    append_token_hash,
    load_config,
    parse_config,
    parse_job_limits,
    reload_policy_atomic,
)
from compute_mcp.enrollment import EnrollmentManager
from compute_mcp.setup import (
    QueueProfileAnswers,
    ResourcePoolAnswers,
    TargetAnswers,
    TestPolicyAnswers,
    render_gateway_config,
    target_relative_path,
    write_target_file,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    StalePolicy,
    resolve_effective_plan,
)

TARGET_BLOCK = """
[targets.hal]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 2222
user = "agent"
host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
native_access = true
"""


def _raw(job_limits=None, targets=("hal",), allow_all=False):
    client = {
        "token": "agent-token",
        "targets": ["*"] if allow_all else list(targets),
    }
    if job_limits is not None:
        client["job_limits"] = job_limits
    return {
        "server": {"listen": "127.0.0.1", "port": 2222},
        "auth": {},
        "clients": {"agent": client},
        "targets": {
            "hal": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 2222,
                "user": "agent",
                "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
                "native_access": True,
            }
        },
    }


# -- effective limit ---------------------------------------------------------

def test_client_config_default_limit_is_one():
    client = ClientConfig(client_id="a", token_sha256="sha256:x", targets=("hal",))
    assert client.job_limit("hal") == DEFAULT_JOB_LIMIT == 1
    assert client.job_limit("anything-else") == 1


def test_client_config_configured_limit_and_zero():
    client = ClientConfig(
        client_id="a",
        token_sha256="sha256:x",
        targets=("hal",),
        job_limits={"hal": 0},
    )
    assert client.job_limit("hal") == 0


# -- config parsing ----------------------------------------------------------

def test_job_limits_inline_table_parsed():
    cfg = parse_config(_raw(job_limits={"hal": 3}))
    assert cfg.clients["agent"].job_limits == {"hal": 3}
    assert cfg.clients["agent"].job_limit("hal") == 3


def test_job_limits_nested_table_parsed(config_loader):
    cfg = config_loader(
        f"""
        [clients.agent]
        token = "agent-token"
        targets = ["hal"]

        [clients.agent.job_limits]
        hal = 2
        """ + TARGET_BLOCK
    )
    assert cfg.clients["agent"].job_limits == {"hal": 2}
    assert cfg.clients["agent"].job_limit("hal") == 2


def test_job_limits_absent_defaults_to_one():
    cfg = parse_config(_raw())
    assert cfg.clients["agent"].job_limits == {}
    assert cfg.clients["agent"].job_limit("hal") == 1


def test_job_limits_unknown_target_rejected():
    with pytest.raises(ConfigError, match="unknown target"):
        parse_config(_raw(job_limits={"nope": 1}))


def test_job_limits_unauthorized_target_rejected():
    raw = _raw(job_limits={"other": 1})
    raw["targets"]["other"] = dict(raw["targets"]["hal"])
    with pytest.raises(ConfigError, match="not in the client's targets list"):
        parse_config(raw)


def test_job_limits_admin_wildcard_may_name_any_configured_target():
    raw = _raw(job_limits={"hal": 0}, allow_all=True)
    cfg = parse_config(raw)
    assert cfg.clients["agent"].job_limit("hal") == 0


@pytest.mark.parametrize(
    "value", [-1, True, False, 1.5, "2", [1], {"n": 1}, None]
)
def test_job_limits_invalid_value_rejected(value):
    with pytest.raises(ConfigError, match="non-negative integer"):
        parse_config(_raw(job_limits={"hal": value}))


def test_job_limits_must_be_a_table():
    with pytest.raises(ConfigError, match="job_limits must be a table"):
        parse_config(_raw(job_limits=3))


# -- CLI-style parser --------------------------------------------------------

def test_parse_job_limits_pairs():
    assert parse_job_limits(["hal=2", "fwk394=0"]) == {"hal": 2, "fwk394": 0}


def test_parse_job_limits_last_duplicate_wins():
    assert parse_job_limits(["hal=2", "hal=0"]) == {"hal": 0}


def test_parse_job_limits_absent_is_empty():
    assert parse_job_limits(None) == {}
    assert parse_job_limits([]) == {}


@pytest.mark.parametrize("entry", ["hal", "=2", "hal=", "hal=two", "hal=-1"])
def test_parse_job_limits_invalid_entry_rejected(entry):
    with pytest.raises(ConfigError):
        parse_job_limits([entry])


def test_parse_job_limits_invalid_target_name_rejected():
    with pytest.raises(ConfigError):
        parse_job_limits(["bad target=1"])


# -- append_client -----------------------------------------------------------

def _seed_config(tmp_path: Path) -> tuple[Path, Path]:
    cfg = tmp_path / "config.toml"
    tokens = tmp_path / "tokens.toml"
    cfg.write_text(
        textwrap.dedent(
            """
            # operator comment, must be preserved
            [clients.ci]
            token = "ci-secret"
            targets = ["hal"]
            """
        )
        + TARGET_BLOCK
    )
    return cfg, tokens


def test_append_client_writes_job_limits_and_reloads(tmp_path):
    cfg, tokens = _seed_config(tmp_path)
    append_token_hash(tokens, "newci", "plain", create=True)
    append_client(cfg, "newci", ("hal",), job_limits={"hal": 2})
    text = cfg.read_text()
    assert "# operator comment, must be preserved" in text
    assert 'job_limits = { "hal" = 2 }' in text
    loaded = load_config(cfg, token_file=str(tokens))
    assert loaded.clients["newci"].job_limit("hal") == 2


def test_append_client_multi_target_job_limits_are_sorted(tmp_path):
    cfg, tokens = _seed_config(tmp_path)
    cfg.write_text(
        cfg.read_text()
        + '\n[targets.secondTarget]\ntransport = "direct"\nuser = "agent"\n'
        'host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\n'
        "native_access = true\n"
    )
    append_token_hash(tokens, "newci", "plain", create=True)
    append_client(
        cfg,
        "newci",
        ("hal", "secondTarget"),
        job_limits={"secondTarget": 0, "hal": 3},
    )
    text = cfg.read_text()
    assert 'job_limits = { "hal" = 3, "secondTarget" = 0 }' in text
    loaded = load_config(cfg, token_file=str(tokens))
    assert loaded.clients["newci"].job_limits == {"hal": 3, "secondTarget": 0}


def test_append_client_job_limits_unknown_target_rejected(tmp_path):
    cfg, _ = _seed_config(tmp_path)
    before = cfg.read_text()
    with pytest.raises(ConfigError, match="unknown target"):
        append_client(cfg, "newci", ("hal",), job_limits={"nope": 1})
    assert cfg.read_text() == before


def test_append_client_job_limits_unauthorized_target_rejected(tmp_path):
    cfg, _ = _seed_config(tmp_path)
    cfg.write_text(
        cfg.read_text()
        + '\n[targets.other]\ntransport = "direct"\nuser = "agent"\n'
        'host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\n'
        "native_access = true\n"
    )
    before = cfg.read_text()
    with pytest.raises(ConfigError, match="not in client"):
        append_client(cfg, "newci", ("hal",), job_limits={"other": 1})
    assert cfg.read_text() == before


@pytest.mark.parametrize("value", [-1, True, 1.5, "2"])
def test_append_client_job_limits_invalid_value_rejected(tmp_path, value):
    cfg, _ = _seed_config(tmp_path)
    before = cfg.read_text()
    with pytest.raises(ConfigError, match="non-negative integer"):
        append_client(cfg, "newci", ("hal",), job_limits={"hal": value})
    assert cfg.read_text() == before


# ---------------------------------------------------------------------------
# Legacy non-policy config compatibility
# ---------------------------------------------------------------------------

def test_c01_legacy_config_keeps_permissive_unknown_and_empty_grants():
    raw = _raw(job_limits={"hal": 2})
    raw["unknown_top_level"] = {"legacy": True}
    raw["clients"]["agent"]["unknown_client_key"] = "ignored"
    cfg = parse_config(raw)
    assert cfg.config_version == 1
    assert cfg.targets["hal"].slurm_policy is None
    policy = cfg.clients["agent"].slurm_policy
    assert policy.access == {}
    assert policy.resource_limits == {}
    assert cfg.clients["agent"].job_limit("hal") == 2
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    caps = snapshot.capabilities("agent", "hal")
    assert caps.queue_profiles == {}
    assert caps.drafts is False
    assert caps.scheduler_test is False
    assert caps.shared_create is False


# ---------------------------------------------------------------------------
# Config v2 access approval / wizard / rotation / reload (QE01/QE04/QE22/QE23)
# ---------------------------------------------------------------------------


def _v2_target_answers(*, promote_cpu_new: bool = False):
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        TestPolicyAnswers,
    )

    cpu_new = (
        QueueProfileAnswers(
            name="cpu-new",
            partition="cpu-new",
            account="project123",
            qos="normal",
            max_nodes=1,
            max_gpus_per_node=0,
            max_cpus_per_node=24,
            max_mem_per_node="64000M",
            max_time="00:30:00",
            default_time="00:10:00",
            default_environment="development",
            environments=(
                QueueEnvironmentAnswers(
                    name="development",
                    architecture="x86_64",
                    cpus_per_node=1,
                    mem_per_node="2000M",
                    walltime="00:10:00",
                ),
            ),
            node_cpus=48,
            node_gpus=0,
            node_memory="300000M",
            allocation_single="cpu-proportional",
        )
        if promote_cpu_new
        else QueueProfileAnswers(
            name="cpu-new", partition="cpu-new", stub=True
        )
    )
    return TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="site-login",
        client_key="/home/operator/.ssh/computemcp",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/operator/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia",),
        bundle=True,
        bundle_provision_env=("module load apptainer",),
        use_slurm=True,
        node_cpus=48,
        node_gpus=4,
        node_memory="300000M",
        allocation_single="gpu-proportional",
        allocation_multi="full",
        allocation_max_nodes=2,
        sbatch_time="01:00:00",
        srun_cpu_bind="none",
        resource_pool="rosi-site",
        default_queue="gpu-v100",
        queue_profiles=(
            QueueProfileAnswers(
                name="gpu-v100",
                partition="gpu-v100-int",
                account="project123",
                qos="normal",
                max_nodes=2,
                max_gpus_per_node=4,
                max_cpus_per_node=48,
                max_mem_per_node="300000M",
                max_time="12:00:00",
                default_time="01:00:00",
                default_environment="development",
                environments=(
                    QueueEnvironmentAnswers(
                        name="development",
                        architecture="x86_64",
                        root_mode="fakeroot",
                        gpus_per_node=1,
                        walltime="02:00:00",
                    ),
                    QueueEnvironmentAnswers(
                        name="benchmark",
                        architecture="x86_64",
                        gpus_per_node=4,
                        walltime="06:00:00",
                    ),
                ),
                provision_env_login=("module load apptainer",),
                provision_env_compute=(
                    "module load apptainer",
                    "module load openmpi/4.1",
                ),
                node_cpus=48,
                node_gpus=4,
                node_memory="300000M",
            ),
            QueueProfileAnswers(
                name="gpu-h100",
                partition="gpu-h100",
                account="project123",
                qos="normal",
                max_nodes=1,
                max_gpus_per_node=8,
                max_cpus_per_node=128,
                max_mem_per_node="1024000M",
                max_time="04:00:00",
                default_time="00:30:00",
                default_environment="development",
                environments=(
                    QueueEnvironmentAnswers(
                        name="development",
                        architecture="x86_64",
                        build_location="compute",
                        gpus_per_node=2,
                        walltime="01:00:00",
                    ),
                ),
                node_cpus=128,
                node_gpus=8,
                node_memory="1024000M",
            ),
            cpu_new,
            QueueProfileAnswers(
                name="next",
                partition="gpu-next",
                stub=True,
                test=TestPolicyAnswers(
                    partition="gpu-next",
                    pairs=(("project123", "normal"),),
                    max_nodes=1,
                    max_gpus_per_node=1,
                    max_cpus_per_node=16,
                    max_mem_per_node="64000M",
                    max_time="00:10:00",
                ),
            ),
        ),
        inspect_operations=("partitions", "jobs", "accounting", "diagnose"),
        inspect_timeout_seconds=10,
        inspect_max_output_bytes=262144,
        inspect_cache_seconds=30,
        discovery_fields=(
            "partition-limits",
            "node-shapes",
            "gpu-types",
            "own-associations",
        ),
        config_version=2,
        environment_recipes=(
            QueueEnvironmentAnswers(
                name="development",
                image="docker://ubuntu:24.04",
                gpus=("nvidia",),
                container_user="developer",
                build_location="login",
            ),
        ),
    )


def _v2_alpaka_access():
    return {
        "rosi": {
            "max-jobs": 2,
            "queues": {
                "gpu-v100": {
                    "environments": ["development", "benchmark"],
                    "max-jobs": 2,
                },
                "gpu-h100": {"environments": ["development"], "max-jobs": 1},
                "cpu-new": {},
                "next": {"test": True, "associations": True},
            },
            "environment-limits": {"development": 2},
        }
    }


def _v2_restricted_access():
    return {
        "rosi": {
            "max-jobs": 1,
            "queues": {
                "gpu-v100": {"environments": ["development"], "max-jobs": 1}
            },
        }
    }


def _write_v2_config(tmp_path, *, promote_cpu_new=False, access=None):
    from compute_mcp.setup import render_gateway_config, target_relative_path

    answers = _v2_target_answers(promote_cpu_new=promote_cpu_new)
    write_target_file(tmp_path, answers, config_version=2)
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n'
        '"alpaka" = "' + hash_token("alpaka-v2-token") + '"\n'
        '"restricted" = "' + hash_token("restricted-v2-token") + '"\n'
    )
    config = tmp_path / "config.toml"
    text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label="Alpaka development",
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        config_version=2,
        client_access=_v2_alpaka_access(),
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    config.write_text(text)
    return config, tokens, text


def test_qe23_v2_wizard_load_approval_roundtrip_rotation_reload_no_widening(
    tmp_path,
):
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        render_effective_rights,
    )

    config, tokens, text = _write_v2_config(tmp_path)
    # Config v2 entry, no secrets and no legacy grant keys rendered.
    assert text.startswith("# computeMCP gateway configuration.")
    assert "config-version = 2" in text
    assert "alpaka-v2-token" not in text
    assert "token =" not in text
    assert "allowed_queues" not in text.split("[clients.alpaka]")[1]
    assert "config-version" not in (tmp_path / "systems" / "rosi.toml").read_text()
    loaded = load_config(config, token_file=str(tokens))
    assert loaded.config_version == 2
    snapshot = loaded.policy_snapshot
    assert set(snapshot.targets["rosi"].queues) == {
        "gpu-v100",
        "gpu-h100",
        "cpu-new",
        "next",
    }
    assert snapshot.targets["rosi"].queues["gpu-v100"].default_environment == (
        "development"
    )
    assert snapshot.targets["rosi"].inspect.fields == frozenset(
        {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
    )
    assert snapshot.targets["rosi"].queues["next"].test is not None

    auth = Authenticator(loaded.clients)
    alpaka = auth.authenticate_bearer("Bearer alpaka-v2-token")
    assert alpaka.uses_v2_access is True
    assert alpaka.job_limit("rosi") == 2
    assert alpaka.allowed_queues("rosi") == frozenset(
        {"gpu-v100", "gpu-h100", "cpu-new", "next"}
    )
    assert alpaka.environments("rosi", "gpu-v100") == frozenset(
        {"development", "benchmark"}
    )
    assert alpaka.may_use_queue_environment("rosi", "gpu-v100", "benchmark")
    assert not alpaka.may_use_queue_environment("rosi", "gpu-h100", "benchmark")
    assert alpaka.queue_limit("rosi", "gpu-h100") == 1
    assert alpaka.environment_limit("rosi", "development") == 2
    assert alpaka.queue_test("rosi", "next") is True
    assert alpaka.queue_associations("rosi", "next") is True
    assert alpaka.may_use_queue_environment("rosi", "cpu-new", "development") is False
    summary = alpaka.effective_rights_summary(snapshot)
    assert summary["rosi"]["queues"]["next"]["can_test"] is True
    assert summary["rosi"]["queues"]["cpu-new"]["reasons"] == [
        "stub_not_runnable"
    ]

    # Restricted client: only gpu-v100/development; hidden names never leak.
    append_client(
        config,
        "restricted",
        (),
        label="Development only",
        access=_v2_restricted_access(),
        config_version=2,
    )
    updated = load_config(config, token_file=str(tokens))
    auth.replace_clients(updated.clients)
    restricted = auth.authenticate_bearer("Bearer restricted-v2-token")
    assert restricted.allowed_queues("rosi") == frozenset({"gpu-v100"})
    assert restricted.environments("rosi", "gpu-v100") == frozenset(
        {"development"}
    )
    assert not restricted.may_use_queue_environment(
        "rosi", "gpu-v100", "benchmark"
    )
    assert not restricted.may_use_queue("rosi", "gpu-h100")
    restricted_lines = "\n".join(
        render_effective_rights(updated.policy_snapshot, "restricted").splitlines()
    )
    assert "gpu-v100" in restricted_lines
    assert "development" in restricted_lines
    assert "gpu-h100" not in restricted_lines
    assert "benchmark" not in restricted_lines
    assert "cpu-new" not in restricted_lines
    alpaka_summary = "\n".join(
        render_effective_rights(updated.policy_snapshot, "alpaka").splitlines()
    )
    assert "target rosi: max-jobs=2" in alpaka_summary
    assert "environment-limits: development=2" in alpaka_summary
    assert "reasons=stub_not_runnable" in alpaka_summary

    # Operator approval persists an exact v2 access tree through append_client.
    mgr = EnrollmentManager()
    pending, _ = mgr.create("newci", ("rosi",), "New CI", "10.0.0.1")
    approved_access = {
        "rosi": {
            "max-jobs": 1,
            "environment-limits": {"development": 1},
            "queues": {
                "gpu-v100": {
                    "environments": ["development"],
                    "max-jobs": 1,
                    "test": False,
                    "associations": False,
                    "shared-use": False,
                }
            },
        }
    }
    mgr.approve(
        pending.request_id,
        access=approved_access,
        resource_limits={"rosi-site": {"max-active-jobs": 1}},
    )
    kwargs = pending.client_grant_kwargs()
    assert set(kwargs) == {"access", "resource_limits"}
    append_token_hash(tokens, "newci", "newci-synthetic-token")
    append_client(
        config,
        "newci",
        (),
        pending.label,
        access=kwargs["access"],
        resource_limits=kwargs["resource_limits"],
        config_version=2,
    )
    after_approval = load_config(config, token_file=str(tokens))
    newci = Authenticator(after_approval.clients).authenticate_bearer(
        "Bearer newci-synthetic-token"
    )
    assert newci.job_limit("rosi") == 1
    assert newci.allowed_queues("rosi") == frozenset({"gpu-v100"})
    assert newci.environments("rosi", "gpu-v100") == frozenset({"development"})
    assert not newci.may_use_queue("rosi", "gpu-h100")
    assert newci.environment_limit("rosi", "development") == 1
    assert newci.resource_limit("rosi-site", "max-active-jobs") == 1
    # Existing alpaka grant unchanged; appended block has no legacy keys/secrets.
    after_alpaka = Authenticator(after_approval.clients).authenticate_bearer(
        "Bearer alpaka-v2-token"
    )
    assert after_alpaka.allowed_queues("rosi") == frozenset(
        {"gpu-v100", "gpu-h100", "cpu-new", "next"}
    )
    appended = config.read_text().split("[clients.newci]", 1)[1]
    assert "newci-synthetic-token" not in appended
    assert "targets =" not in appended
    assert "allowed_queues" not in appended
    assert "job_limits" not in appended
    assert "[clients.newci.access.rosi]" in appended

    # Invalid append (unknown queue / mixed legacy keys) rolls back atomically.
    before_bad = config.read_text()
    with pytest.raises(ConfigError):
        append_client(
            config,
            "bad",
            (),
            access={"rosi": {"queues": {"missing": {}}}},
        )
    assert config.read_text() == before_bad
    with pytest.raises(ConfigError):
        append_client(
            config,
            "bad",
            ("rosi",),
            access={"rosi": {}},
            config_version=2,
        )
    assert config.read_text() == before_bad
    with pytest.raises(ConfigError):
        append_client(
            config,
            "bad",
            (),
            access={"rosi": {}},
            allowed_queues={"rosi": ["gpu-v100"]},
        )
    assert config.read_text() == before_bad

    # Token rotation changes credentials only; grants and policy revision stay.
    pre_rotation = load_config(config, token_file=str(tokens))
    revision = pre_rotation.policy_snapshot.revision
    append_token_hash(tokens, "alpaka", "alpaka-rotated-token")
    revoked = load_config(config, token_file=str(tokens))
    assert revoked.policy_snapshot.revision == revision
    assert revoked.clients["alpaka"].slurm_policy == (
        pre_rotation.clients["alpaka"].slurm_policy
    )
    rotated_auth = Authenticator(revoked.clients)
    with pytest.raises(AuthError):
        rotated_auth.authenticate_bearer("Bearer alpaka-v2-token")
    rotated = rotated_auth.authenticate_bearer("Bearer alpaka-rotated-token")
    assert rotated.allowed_queues("rosi") == alpaka.allowed_queues("rosi")
    assert rotated.environments("rosi", "gpu-v100") == alpaka.environments(
        "rosi", "gpu-v100"
    )
    # Atomic client table replacement keeps the rotated grants and never widens.
    rotated_auth.replace_clients(revoked.clients)
    assert rotated_auth.authenticate_bearer(
        "Bearer alpaka-rotated-token"
    ).allowed_queues("rosi") == frozenset(
        {"gpu-v100", "gpu-h100", "cpu-new", "next"}
    )

    # Mixed legacy/canonical ACLs or a removed version marker fail atomically.
    good_text = config.read_text()
    mixed = good_text.replace(
        "[clients.alpaka.access.rosi]\n",
        'allowed_queues = { "rosi" = ["gpu-v100"] }\n\n[clients.alpaka.access.rosi]\n',
    )
    assert mixed != good_text
    config.write_text(mixed)
    with pytest.raises(ConfigError):
        load_config(config, token_file=str(tokens))
    with pytest.raises(ConfigError):
        reload_policy_atomic(config, expected_revision=revision)
    assert revoked.policy_snapshot.revision == revision
    # The previously loaded snapshot still resolves the authorized queue.
    assert _resolve_v2_preview(revoked.policy_snapshot, "alpaka", "gpu-v100")
    versionless = good_text.replace("config-version = 2\n", "")
    config.write_text(versionless)
    with pytest.raises(ConfigError):
        load_config(config, token_file=str(tokens))
    config.write_text(good_text)
    assert load_config(config, token_file=str(tokens)).config_version == 2

    # Promoting the discovery-only stub adds no client submission/environment
    # grant: the existing empty client queue entry stays empty.
    write_target_file(
        tmp_path, _v2_target_answers(promote_cpu_new=True), config_version=2
    )
    promoted = load_config(config, token_file=str(tokens))
    promoted_auth = Authenticator(promoted.clients)
    promoted_alpaka = promoted_auth.authenticate_bearer(
        "Bearer alpaka-rotated-token"
    )
    assert promoted_alpaka.may_use_queue("rosi", "cpu-new") is True
    assert promoted_alpaka.environments("rosi", "cpu-new") == frozenset()
    assert not promoted_alpaka.may_use_queue_environment(
        "rosi", "cpu-new", "development"
    )
    assert promoted.policy_snapshot.targets["rosi"].queues["cpu-new"].environments
    promoted_summary = promoted_alpaka.effective_rights_summary(
        promoted.policy_snapshot
    )
    reasons = promoted_summary["rosi"]["queues"]["cpu-new"]["reasons"]
    assert "no_environments_granted" in reasons
    assert promoted_summary["rosi"]["queues"]["cpu-new"]["can_submit"] is False
    # Newci had no cpu-new entry at all; it remains hidden after promotion.
    promoted_newci = promoted_auth.authenticate_bearer(
        "Bearer newci-synthetic-token"
    )
    assert not promoted_newci.may_use_queue("rosi", "cpu-new")
    assert "cpu-new" not in promoted_newci.effective_rights_summary(
        promoted.policy_snapshot
    )["rosi"]["queues"]


def _resolve_v2_preview(snapshot, principal, queue, environment=None):
    from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan

    return resolve_effective_plan(
        snapshot,
        PlanInput(
            principal=principal,
            target="rosi",
            kind="private",
            queue=queue,
            walltime=None,
            overrides={},
            root_mode=None,
            home=None,
            request_id=None,
            environment=environment,
        ),
        mode="preview",
    )


def test_qe22_v2_split_include_aliases_dotted_access_wildcard_and_no_secrets(
    tmp_path,
):
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        render_v2_access_block,
        render_v2_queue_block,
    )

    # Split include: where a client's grant on one alias never union-widens a
    # second alias of the same physical partition; dotted names roundtrip.
    physical = "gpu-v100-int"
    alias_a = QueueProfileAnswers(
        name="gpu-v100",
        partition=physical,
        account="project123",
        qos="normal",
        max_mem_per_node="300000M",
        default_environment="development",
        environments=(
            QueueEnvironmentAnswers(name="development", gpus_per_node=1),
        ),
    )
    alias_b = QueueProfileAnswers(
        name="gpu-v100-alt",
        partition=physical,
        account="project123",
        qos="normal",
        max_mem_per_node="300000M",
        default_environment="development",
        environments=(
            QueueEnvironmentAnswers(name="development", gpus_per_node=1),
        ),
    )
    target_text = (
        render_v2_queue_block("rosi", alias_a)
        + "\n"
        + render_v2_queue_block("rosi", alias_b)
    )
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "queues.toml").write_text(target_text)
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"ci" = "' + hash_token("ci-synthetic-token") + '"\n'
    )
    access_text = render_v2_access_block(
        "ci",
        {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "gpu-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                    }
                },
            }
        },
    )
    dotted_text = render_v2_access_block(
        "ci",
        {
            "site.dev": {
                "max_jobs": 1,
                "queues": {"q.one": {"environments": ["env.one"], "max-jobs": 1}},
            }
        },
    )
    assert '"site.dev"' in dotted_text
    assert '"q.one"' in dotted_text
    parsed_dotted = tomllib.loads(dotted_text)
    assert parsed_dotted["clients"]["ci"]["access"]["site.dev"]["max-jobs"] == 1
    assert parsed_dotted["clients"]["ci"]["access"]["site.dev"]["queues"]["q.one"][
        "environments"
    ] == ["env.one"]
    assert "ci-synthetic-token" not in dotted_text
    assert "ci-synthetic-token" not in access_text
    main = tmp_path / "config.toml"
    main.write_text(
        textwrap.dedent(
            f"""\
            config-version = 2

            [auth]
            token_file = {json.dumps(str(tokens))}

            [resource_pools.rosi-site]
            max-active-jobs = 8
            max-total-nodes = 8
            max-total-gpus = 32
            max-total-cpus = 768
            max-total-memory = "8192000M"
            max-submissions-per-minute = 10
            max-inspections-per-minute = 30
            max-tests-per-minute = 4

            [targets.rosi]
            ssh_targets = ["rosi"]
            user = "site-login"
            client_key = "/k"
            host_key_sha256 = "SHA256:{"a" * 40}"
            auto_connect = false
            root_mode = "fakeroot"

            [targets.rosi.bundle]
            source = "computemcp-container"

            [targets.rosi.container]
            runtime = "apptainer"
            storage-root = "/scratch/operator/computemcp"
            image = "docker://ubuntu:24.04"
            gpus = ["nvidia"]
            build-location = "login"

            [targets.rosi.node]
            cpus = 48
            gpus = 4
            memory = "300000M"

            [targets.rosi.allocation]
            single-node = "gpu-proportional"
            multi-node = "full"
            max-nodes = 2

            [targets.rosi.slurm]
            resource-pool = "rosi-site"
            default-queue = "gpu-v100"

            [targets.rosi.slurm.sbatch]
            ntasks-per-node = 1

            [targets.rosi.slurm.srun]
            ntasks-per-node = 1
            cpu-bind = "none"

            [clients.ci]
            resource_limits = {{ "rosi-site" = {{ "max-active-jobs" = 2 }} }}
            """
        )
        + "\n"
        + access_text
    )
    # Include the queue fragment at root via include key on the same file.
    main_text = main.read_text().replace(
        "config-version = 2\n",
        'config-version = 2\ninclude = ["systems/queues.toml"]\n',
        1,
    )
    main.write_text(main_text)
    cfg = load_config(main, token_file=str(tokens))
    assert cfg.config_version == 2
    ci = Authenticator(cfg.clients).authenticate_bearer(
        "Bearer ci-synthetic-token"
    )
    assert ci.resource_limit("rosi-site", "max-active-jobs") == 2
    assert set(cfg.targets["rosi"].slurm_policy.queues) == {"gpu-v100", "gpu-v100-alt"}

    # Add a real access grant on alias_a and a separate client on alias_b; no
    # union across aliases or into hidden names.
    append_token_hash(tokens, "ci2", "ci2-synthetic-token")
    append_client(
        main,
        "ci2",
        (),
        access={
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "gpu-v100": {"environments": ["development"], "max-jobs": 1}
                },
            }
        },
        resource_limits={"rosi-site": {"max-active-jobs": 1}},
        config_version=2,
    )
    loaded = load_config(main, token_file=str(tokens))
    ci = Authenticator(loaded.clients).authenticate_bearer(
        "Bearer ci-synthetic-token"
    )
    assert ci.allowed_queues("rosi") == frozenset({"gpu-v100"})
    ci2 = Authenticator(loaded.clients).authenticate_bearer(
        "Bearer ci2-synthetic-token"
    )
    assert ci2.resource_limit("rosi-site", "max-active-jobs") == 1
    assert ci2.allowed_queues("rosi") == frozenset({"gpu-v100"})
    assert ci2.environments("rosi", "gpu-v100") == frozenset({"development"})
    assert not ci2.may_use_queue("rosi", "gpu-v100-alt")
    assert not ci2.may_use_queue_environment(
        "rosi", "gpu-v100-alt", "development"
    )
    # Physical selector is ambiguous across the two aliases; client must name
    # the logical alias rather than union grants.
    from compute_mcp.slurm_policy import PlanInvalid, resolve_partition_selector

    with pytest.raises(PlanInvalid):
        resolve_partition_selector(
            loaded.policy_snapshot.targets["rosi"],
            physical,
            permitted_queues=frozenset({"gpu-v100"}),
        )
    # Even a client granted one alias cannot resolve via the physical name.
    with pytest.raises(PolicyError):
        _resolve_v2_preview(
            loaded.policy_snapshot, "ci2", physical, "development"
        )
    # The logical alias still resolves for the granted environment.
    plan = _resolve_v2_preview(
        loaded.policy_snapshot, "ci2", "gpu-v100", "development"
    )
    assert plan.queue == "gpu-v100"
    assert plan.environment == "development"
    # Wildcards are rejected by access rendering, append_client and enrollment.
    with pytest.raises(ConfigError):
        render_v2_access_block("ci", {"*": {}})
    with pytest.raises(ConfigError):
        render_v2_access_block(
            "ci", {"rosi": {"queues": {"*": {"environments": ["*"]}}}}
        )
    with pytest.raises(ConfigError):
        append_client(main, "bad", (), access={"rosi": {"queues": {"*": {}}}})
    from compute_mcp.enrollment import EnrollmentError

    mgr = EnrollmentManager()
    pending, _ = mgr.create("wildci", ("rosi",), None, None)
    with pytest.raises(EnrollmentError):
        mgr.approve(pending.request_id, access={"rosi": {"queues": {"*": {}}}})
    assert pending.status == "pending"
    # No synthetic token ever appears in the config file.
    assert "ci2-synthetic-token" not in main.read_text()
    assert "ci-synthetic-token" not in main.read_text()
