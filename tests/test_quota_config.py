# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Per-client, per-target private-job quota configuration.

These tests cover the configuration foundation only: parsing ``job_limits``,
the effective-limit accessor, the approval helper, and writing limits through
``append_client``.  Quota enforcement and reservation are out of scope.
"""

from __future__ import annotations

import textwrap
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
    render_discovery_block,
    render_gateway_config,
    render_inspect_block,
    render_queue_profile_block,
    render_resource_pool_block,
    render_tests_block,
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
# Managed policy grants, wizard/approval/token/reload round-trips (C02/C03/P05)
# ---------------------------------------------------------------------------

def _managed_answers():
    return TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="$HOME/computemcp",
        bundle=True,
        use_slurm=True,
        node_cpus=96,
        node_gpus=4,
        node_memory="256000M",
        allocation_single="gpu-proportional",
        allocation_multi="full",
        allocation_max_nodes=2,
        sbatch_partition="gpu",
        sbatch_time="01:00:00",
        sbatch_account="proj",
        srun_cpu_bind="none",
        cluster_id="rosi-cluster",
        resource_pool="rosi-site",
        default_queue="short",
        shared_queue="short",
        shared_create=True,
        queue_profiles=(
            QueueProfileAnswers(
                name="short",
                partition="gpu-debug",
                account="proj",
                qos="debug",
                max_nodes=1,
                max_gpus_per_node=1,
                max_cpus_per_node=24,
                max_mem_per_node="64000M",
                max_time="00:30:00",
                default_time="00:10:00",
            ),
            QueueProfileAnswers(
                name="long",
                partition="gpu",
                account="proj",
                qos="normal",
                max_nodes=2,
                max_gpus_per_node=4,
                max_cpus_per_node=96,
                max_mem_per_node="256000M",
                max_time="08:00:00",
                default_time="01:00:00",
            ),
        ),
        inspect_operations=("partitions", "jobs", "accounting", "diagnose"),
        discovery_partitions=("gpu-debug", "gpu-long"),
        discovery_fields=(
            "partition-limits",
            "node-shapes",
            "gpu-types",
            "own-associations",
        ),
        test_policies=(
            TestPolicyAnswers(
                partition="gpu-long",
                pairs=(("proj", "normal"),),
                max_nodes=1,
                max_gpus_per_node=4,
                max_cpus_per_node=96,
                max_mem_per_node="256000M",
                max_time="01:00:00",
            ),
        ),
    )


def _managed_grants():
    return {
        "allowed_queues": {"rosi": ["short", "long"]},
        "queue_limits": {"rosi": {"short": 1, "long": 1}},
        "slurm_discovery": {"rosi": ["gpu-debug", "gpu-long"]},
        "slurm_tests": {"rosi": ["gpu-long"]},
        "shared_create": {"rosi": True},
        "resource_limits": {"rosi-site": {"max-active-jobs": 2, "max-total-gpus": 8}},
    }


def _write_managed_config(tmp_path: Path, *, grants=None, include_files=None):
    """Write the managed target + pool + main config; return paths and text."""
    grants = _managed_grants() if grants is None else grants
    write_target_file(tmp_path, _managed_answers())
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-token") + '"\n'
        '"restricted" = "' + hash_token("restricted-token") + '"\n'
    )
    config = tmp_path / "config.toml"
    includes = include_files or [target_relative_path("rosi")]
    text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=("rosi",),
        client_label=None,
        token_file=str(tokens),
        include=list(includes),
        client_grants=grants,
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    config.write_text(text)
    return config, tokens, text, grants


def _grant_view(policy):
    return {
        "allowed_queues": {
            k: set(v) for k, v in policy.allowed_queues.items()
        },
        "queue_limits": {
            k: dict(v) for k, v in policy.queue_limits.items()
        },
        "slurm_discovery": {
            k: set(v) for k, v in policy.slurm_discovery.items()
        },
        "slurm_tests": {k: set(v) for k, v in policy.slurm_tests.items()},
        "shared_create": dict(policy.shared_create),
        "resource_limits": {
            k: dict(v) for k, v in policy.resource_limits.items()
        },
    }


def _resolve_preview(snapshot, principal, queue):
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
        ),
        mode="preview",
    )


def test_c01_legacy_config_keeps_permissive_unknown_and_empty_grants():
    raw = _raw(job_limits={"hal": 2})
    raw["unknown_top_level"] = {"legacy": True}
    raw["clients"]["agent"]["unknown_client_key"] = "ignored"
    cfg = parse_config(raw)
    assert cfg.targets["hal"].slurm_policy is None
    policy = cfg.clients["agent"].slurm_policy
    assert policy.allowed_queues == {}
    assert policy.queue_limits == {}
    assert policy.slurm_discovery == {}
    assert policy.slurm_tests == {}
    assert policy.shared_create == {}
    assert policy.resource_limits == {}
    assert cfg.clients["agent"].job_limit("hal") == 2
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    caps = snapshot.capabilities("agent", "hal")
    assert caps.queue_profiles == {}
    assert caps.drafts is False
    assert caps.scheduler_test is False
    assert caps.shared_create is False


def test_c02_wizard_policy_snippets_roundtrip_exact_grants(tmp_path):
    config, tokens, _, grants = _write_managed_config(tmp_path)
    cfg = load_config(config, token_file=str(tokens))
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    expected = {
        "allowed_queues": {"rosi": {"short", "long"}},
        "queue_limits": {"rosi": {"short": 1, "long": 1}},
        "slurm_discovery": {"rosi": {"gpu-debug", "gpu-long"}},
        "slurm_tests": {"rosi": {"gpu-long"}},
        "shared_create": {"rosi": True},
        "resource_limits": {
            "rosi-site": {"max-active-jobs": 2, "max-total-gpus": 8}
        },
    }
    assert _grant_view(cfg.clients["alpaka"].slurm_policy) == expected
    assert _grant_view(snapshot.clients["alpaka"]) == expected
    target = cfg.targets["rosi"]
    assert target.slurm_policy.resource_pool == "rosi-site"
    assert target.slurm_policy.default_queue == "short"
    assert target.slurm_policy.shared_queue == "short"
    assert target.slurm_policy.shared_create_default is True
    assert set(target.slurm_policy.queues) == {"short", "long"}
    assert set(target.slurm_policy.tests) == {"gpu-long"}
    assert target.slurm_policy.discovery.fields >= {"own-associations"}
    caps = snapshot.capabilities("alpaka", "rosi")
    assert set(caps.queue_profiles) == {"short", "long"}
    assert caps.shared_create is True
    assert caps.scheduler_test is True
    assert _resolve_preview(snapshot, "alpaka", "long").queue == "long"
    assert _resolve_preview(snapshot, "alpaka", "short").queue == "short"
    # A second client with a subset grant does not inherit anything.
    append_client(
        config,
        "restricted",
        ("rosi",),
        allowed_queues={"rosi": ["short"]},
    )
    restricted_cfg = load_config(config, token_file=str(tokens))
    assert restricted_cfg.clients["alpaka"].slurm_policy.allowed_queues[
        "rosi"
    ] == frozenset({"short", "long"})
    assert restricted_cfg.clients["restricted"].slurm_policy.allowed_queues[
        "rosi"
    ] == frozenset({"short"})
    restricted_caps = restricted_cfg.policy_snapshot.capabilities(
        "restricted", "rosi"
    )
    assert set(restricted_caps.queue_profiles) == {"short"}
    with pytest.raises(PolicyError) as excinfo:
        _resolve_preview(restricted_cfg.policy_snapshot, "restricted", "long")
    assert excinfo.value.code == "not_found"


def test_c02_merge_split_policy_includes_and_reject_duplicate_leaf(tmp_path):
    # Base target file carries only legacy keys; queue/discovery/test/pool
    # snippets live in separate included files like an operator merge.
    base = _managed_answers()
    base.resource_pool = None
    base.default_queue = None
    base.shared_queue = None
    base.shared_create = False
    base.queue_profiles = ()
    base.inspect_operations = ()
    base.discovery_partitions = ()
    base.discovery_fields = ()
    base.test_policies = ()
    # Keep cluster_id so the pooled target satisfies config validation.
    systems = tmp_path / "systems"
    systems.mkdir()
    write_target_file(tmp_path, base)
    (systems / "pool.toml").write_text(
        render_resource_pool_block(ResourcePoolAnswers(name="rosi-site"))
    )
    policy_text = "\n".join(
        [
            "[targets.rosi.slurm]",
            'resource-pool = "rosi-site"',
            'default-queue = "short"',
            'shared-queue = "short"',
            "shared-create = true",
            render_target_queue_rest(),
        ]
    )
    (systems / "policy.toml").write_text(policy_text)
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-token") + '"\n'
    )
    config = tmp_path / "config.toml"
    config.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=("rosi",),
            client_label=None,
            token_file=str(tokens),
            include=[
                "systems/rosi.toml",
                "systems/pool.toml",
                "systems/policy.toml",
            ],
            client_grants=_managed_grants(),
        )
    )
    cfg = load_config(config, token_file=str(tokens))
    assert _grant_view(cfg.clients["alpaka"].slurm_policy) == {
        "allowed_queues": {"rosi": {"short", "long"}},
        "queue_limits": {"rosi": {"short": 1, "long": 1}},
        "slurm_discovery": {"rosi": {"gpu-debug", "gpu-long"}},
        "slurm_tests": {"rosi": {"gpu-long"}},
        "shared_create": {"rosi": True},
        "resource_limits": {
            "rosi-site": {"max-active-jobs": 2, "max-total-gpus": 8}
        },
    }
    assert set(cfg.targets["rosi"].slurm_policy.queues) == {"short", "long"}
    assert "rosi-site" in cfg.resource_pools
    active_revision = cfg.policy_snapshot.revision
    # A duplicate leaf across includes is rejected before activation.
    (systems / "duplicate.toml").write_text(
        '[targets.rosi.slurm]\ndefault-queue = "long"\n'
    )
    duplicate_config = tmp_path / "duplicate.toml"
    duplicate_config.write_text(
        'include = ["systems/rosi.toml", "systems/pool.toml", '
        '"systems/policy.toml", "systems/duplicate.toml"]\n'
        '[clients.alpaka]\n'
        'targets = ["rosi"]\n'
    )
    with pytest.raises(ConfigError, match="duplicate configuration value"):
        load_config(duplicate_config, token_file=str(tokens))
    # The already-loaded snapshot remains active and unchanged.
    assert cfg.policy_snapshot.revision == active_revision
    assert _resolve_preview(cfg.policy_snapshot, "alpaka", "long").queue == "long"


def render_target_queue_rest():
    return "\n".join(
        [
            render_queue_profile_block(
                "rosi", item
            ).rstrip("\n")
            for item in _managed_answers().queue_profiles
        ]
        + [
            render_inspect_block(
                "rosi",
                _managed_answers().inspect_operations,
            ).rstrip("\n"),
            render_discovery_block(
                "rosi",
                _managed_answers().discovery_partitions,
                _managed_answers().discovery_fields,
            ).rstrip("\n"),
            render_tests_block(
                "rosi", _managed_answers().test_policies[0]
            ).rstrip("\n"),
        ]
    )


def test_c02_approval_token_rotation_reload_preserves_grants(tmp_path):
    config, tokens, original_text, _ = _write_managed_config(tmp_path)
    active = load_config(config, token_file=str(tokens))
    initial_revision = active.policy_snapshot.revision
    alpaka_grants = _grant_view(active.clients["alpaka"].slurm_policy)

    # Operator approval persists exactly the approved subset; pending carried
    # no grants before it.
    mgr = EnrollmentManager()
    pending, _ = mgr.create("newci", ("rosi",), "New CI", "10.0.0.1")
    assert pending.client_grant_kwargs() == {
        "allowed_queues": {},
        "queue_limits": {},
        "slurm_discovery": {},
        "slurm_tests": {},
        "shared_create": {},
        "resource_limits": {},
    }
    approved_grants = {
        "allowed_queues": {"rosi": ["short"]},
        "queue_limits": {"rosi": {"short": 1}},
        "slurm_discovery": {"rosi": ["gpu-long"]},
        "slurm_tests": {"rosi": ["gpu-long"]},
        "shared_create": {"rosi": False},
        "resource_limits": {"rosi-site": {"max-active-jobs": 1}},
    }
    mgr.approve(
        pending.request_id,
        job_limits={"rosi": 1},
        **approved_grants,
    )
    append_token_hash(tokens, "newci", "newci-token")
    append_client(
        config,
        "newci",
        pending.targets,
        pending.label,
        job_limits=pending.job_limits,
        **pending.client_grant_kwargs(),
    )
    managed_text = config.read_text()
    after_approval = load_config(config, token_file=str(tokens))
    newci_policy = after_approval.clients["newci"].slurm_policy
    assert _grant_view(newci_policy) == {
        "allowed_queues": {"rosi": {"short"}},
        "queue_limits": {"rosi": {"short": 1}},
        "slurm_discovery": {"rosi": {"gpu-long"}},
        "slurm_tests": {"rosi": {"gpu-long"}},
        "shared_create": {"rosi": False},
        "resource_limits": {"rosi-site": {"max-active-jobs": 1}},
    }
    assert _grant_view(after_approval.clients["alpaka"].slurm_policy) == alpaka_grants
    assert after_approval.policy_snapshot.revision != initial_revision
    auth = Authenticator(after_approval.clients)
    newci_client = auth.authenticate_bearer("Bearer newci-token")
    assert newci_client.allowed_queues("rosi") == frozenset({"short"})
    with pytest.raises(PolicyError):
        _resolve_preview(after_approval.policy_snapshot, "newci", "long")

    # Token rotation changes only credentials: policy revision and grants are
    # byte-for-byte stable and the old token is revoked immediately.
    pre_rotation = load_config(config, token_file=str(tokens))
    pre_rotation_revision = pre_rotation.policy_snapshot.revision
    append_token_hash(tokens, "alpaka", "alpaka-rotated-token")
    rotated = load_config(config, token_file=str(tokens))
    assert rotated.policy_snapshot.revision == pre_rotation_revision
    assert _grant_view(rotated.clients["alpaka"].slurm_policy) == alpaka_grants
    assert _grant_view(rotated.clients["newci"].slurm_policy) == _grant_view(
        pre_rotation.clients["newci"].slurm_policy
    )
    rotated_auth = Authenticator(rotated.clients)
    with pytest.raises(AuthError):
        rotated_auth.authenticate_bearer("Bearer alpaka-token")
    principal = rotated_auth.authenticate_bearer("Bearer alpaka-rotated-token")
    assert principal.client_id == "alpaka"
    assert principal.allowed_queues("rosi") == frozenset({"short", "long"})
    assert rotated_auth.known_client("newci-token").client_id == "newci"

    # Invalid reload is atomic and leaves the active object/revision usable.
    bad_text = managed_text.replace(
        'allowed_queues = { "rosi" = ["short", "long"] }',
        'allowed_queues = { "rosi" = ["missing"] }',
    )
    assert bad_text != managed_text
    config.write_text(bad_text)
    with pytest.raises(ConfigError):
        load_config(config, token_file=str(tokens))
    with pytest.raises(ConfigError):
        reload_policy_atomic(config, expected_revision=pre_rotation_revision)
    assert rotated.policy_snapshot.revision == pre_rotation_revision
    assert _resolve_preview(rotated.policy_snapshot, "alpaka", "long").queue == "long"
    config.write_text(managed_text)

    # Reloading with an expected revision passes only for the matching revision.
    same = reload_policy_atomic(config, expected_revision=rotated.policy_snapshot.revision)
    assert same.revision == rotated.policy_snapshot.revision
    with pytest.raises(StalePolicy):
        reload_policy_atomic(config, expected_revision="sha256:stale")


def test_c03_invalid_reload_fails_closed_atomically(tmp_path):
    config, tokens, original_text, _ = _write_managed_config(tmp_path)
    active = load_config(config, token_file=str(tokens))
    revision = active.policy_snapshot.revision
    target_path = tmp_path / "systems" / "rosi.toml"
    original_target = target_path.read_text()

    invalid_main = [
        original_text.replace(
            "[server]", "[server]\nunknown_server_key = 1"
        ),
        original_text.replace(
            "[clients.alpaka]",
            "[clients.alpaka]\nunknown_client_key = 1",
        ),
        original_text.replace(
            'allowed_queues = { "rosi" = ["short", "long"] }',
            'allowed_queues = { "rosi" = ["missing"] }',
        ),
        original_text.replace(
            'resource_limits = { "rosi-site" = { "max-active-jobs" = 2, "max-total-gpus" = 8 } }',
            'resource_limits = { "missing-pool" = { "max-active-jobs" = 2 } }',
        )
        if 'resource_limits = { "rosi-site" = { "max-active-jobs" = 2, "max-total-gpus" = 8 } }'
        in original_text
        else original_text.replace(
            'resource_limits = { "rosi-site" = {',
            'resource_limits = { "missing-pool" = {',
        ),
        original_text + "\n[clients.alpaka]\ntargets = []\n",
    ]
    for bad in invalid_main:
        assert bad != original_text
        config.write_text(bad)
        with pytest.raises(ConfigError):
            load_config(config, token_file=str(tokens))
        with pytest.raises(ConfigError):
            reload_policy_atomic(config, expected_revision=revision)
        assert active.policy_snapshot.revision == revision
        assert _resolve_preview(active.policy_snapshot, "alpaka", "short").queue == "short"
    config.write_text(original_text)

    invalid_targets = [
        original_target.replace(
            'resource-pool = "rosi-site"', 'resource-pool = "missing"'
        ),
        original_target.replace(
            "[targets.rosi]\n",
            '[targets.rosi]\nroot_mode = "clean"\nroot-mode = "clean"\n',
            1,
        ),
        original_target.replace(
            'default-queue = "short"', 'default-queue = "missing"'
        ),
        original_target.replace(
            'partition = "gpu-debug"', 'partition = "gpu-debug --wrap=x"'
        ),
        original_target.replace(
            'pairs = [{ account = "proj", qos = "normal" }]',
            'pairs = [{ account = "proj", qos = "normal" }]\naccounts = ["proj"]',
        ),
    ]
    for bad in invalid_targets:
        assert bad != original_target
        target_path.write_text(bad)
        try:
            with pytest.raises(ConfigError):
                load_config(config, token_file=str(tokens))
            with pytest.raises(ConfigError):
                reload_policy_atomic(config, expected_revision=revision)
            assert active.policy_snapshot.revision == revision
            assert (
                _resolve_preview(active.policy_snapshot, "alpaka", "short").queue
                == "short"
            )
        finally:
            target_path.write_text(original_target)
    # The original file is valid again.
    assert load_config(config, token_file=str(tokens)).policy_snapshot.revision == revision


def test_p02_reduced_grants_take_effect_and_revoked_principal_is_denied(tmp_path):
    config, tokens, original_text, _ = _write_managed_config(tmp_path)
    active = load_config(config, token_file=str(tokens))
    old_revision = active.policy_snapshot.revision
    # Append a second client, then verify rotation/revocation keeps it isolated.
    append_client(
        config,
        "restricted",
        ("rosi",),
        allowed_queues={"rosi": ["short", "long"]},
        queue_limits={"rosi": {"short": 1}},
    )
    two_clients = load_config(config, token_file=str(tokens))
    auth = Authenticator(two_clients.clients)
    assert auth.authenticate_bearer("Bearer restricted-token").allowed_queues(
        "rosi"
    ) == frozenset({"short", "long"})

    # Operator reduces alpaka's grants and removes restricted from the config.
    reduced_grants = {
        "allowed_queues": {"rosi": ["short"]},
        "queue_limits": {"rosi": {"short": 1}},
        "shared_create": {"rosi": False},
    }
    config.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=("rosi",),
            client_label=None,
            token_file=str(tokens),
            include=[target_relative_path("rosi")],
            client_grants=reduced_grants,
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    reduced = load_config(config, token_file=str(tokens))
    assert reduced.policy_snapshot.revision != old_revision
    with pytest.raises(StalePolicy):
        reload_policy_atomic(config, expected_revision=old_revision)
    assert _grant_view(reduced.clients["alpaka"].slurm_policy) == {
        "allowed_queues": {"rosi": {"short"}},
        "queue_limits": {"rosi": {"short": 1}},
        "slurm_discovery": {},
        "slurm_tests": {},
        "shared_create": {"rosi": False},
        "resource_limits": {},
    }
    caps = reduced.policy_snapshot.capabilities("alpaka", "rosi")
    assert set(caps.queue_profiles) == {"short"}
    assert caps.shared_create is False
    with pytest.raises(PolicyError) as excinfo:
        _resolve_preview(reduced.policy_snapshot, "alpaka", "long")
    assert excinfo.value.code == "not_found"
    new_auth = Authenticator(reduced.clients)
    # Rotated/remaining alpaka credential still works with reduced grants.
    client = new_auth.authenticate_bearer("Bearer alpaka-token")
    assert client.may_use_queue("rosi", "short")
    assert not client.may_use_queue("rosi", "long")
    # The revoked restricted principal cannot authenticate at all.
    with pytest.raises(AuthError):
        new_auth.authenticate_bearer("Bearer restricted-token")
    assert new_auth.known_client("restricted-token") is None
    # Restoring the original file restores the original grants on reload.
    config.write_text(original_text)
    restored = load_config(config, token_file=str(tokens))
    assert restored.clients["alpaka"].slurm_policy.allowed_queues["rosi"] == frozenset(
        {"short", "long"}
    )
