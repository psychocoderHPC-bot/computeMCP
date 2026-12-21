# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
import pytest

from types import MappingProxyType

from compute_mcp.auth import (
    AuthError,
    Authenticator,
    Client,
    ForbiddenTarget,
    hash_token,
    new_token,
)
from compute_mcp.config import ClientConfig, ConfigError
from compute_mcp.slurm_policy import ClientSlurmPolicy


def make_auth():
    return Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("hal", "fwk394"),
            ),
            "picongpu": ClientConfig(
                client_id="picongpu",
                token_sha256=hash_token("picongpu-token"),
                targets=("hal", "gpu03"),
            ),
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                targets=(),
                allow_all=True,
                admin=True,
            ),
        }
    )


def test_missing_token_rejected():
    auth = make_auth()
    with pytest.raises(AuthError):
        auth.authenticate_bearer(None)
    with pytest.raises(AuthError):
        auth.authenticate_bearer("")


def test_wrong_scheme_rejected():
    auth = make_auth()
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Basic abc")


def test_wrong_token_rejected():
    auth = make_auth()
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Bearer nope")


def test_correct_token_accepted():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.client_id == "alpaka"


def test_acl_enforced():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.may_access("hal")
    assert not client.may_access("gpu03")
    with pytest.raises(ForbiddenTarget):
        client.require_target("gpu03")


def test_admin_wildcard():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer admin-token")
    assert client.may_access("anything")
    assert client.is_admin is True
    client.require_admin()


def test_wildcard_without_admin_grants_target_access_only():
    auth = Authenticator(
        {
            "agent": ClientConfig(
                client_id="agent",
                token_sha256=hash_token("agent-token"),
                targets=(),
                allow_all=True,
                admin=False,
            )
        }
    )
    client = auth.authenticate_bearer("Bearer agent-token")
    assert client.allow_all is True
    assert client.is_admin is False
    assert client.may_access("anything")
    client.require_target("anything")
    with pytest.raises(ForbiddenTarget) as denied:
        client.require_admin()
    assert denied.value.target == "*"
    known = auth.known_client("agent-token")
    assert known is not None and known.is_admin is False
    assert known.may_access("anything")


def test_hash_is_deterministic_and_prefixed():
    assert hash_token("x") == hash_token("x")
    assert hash_token("x").startswith("sha256:")


def test_new_token_has_entropy():
    tokens = {new_token() for _ in range(100)}
    assert len(tokens) == 100
    assert all(len(t) >= 32 for t in tokens)


def test_lookup_rejects_multiple_matches():
    # Construction stays possible; the per-request lookup fails closed rather
    # than returning an order-dependent ("last wins") match.
    auth = Authenticator(
        {
            "limited": ClientConfig(
                client_id="limited",
                token_sha256=hash_token("shared-token"),
                targets=("hal",),
            ),
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("shared-token"),
                allow_all=True,
            ),
        }
    )
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Bearer shared-token")


def test_lookup_single_match_ok():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.client_id == "alpaka"


@pytest.mark.parametrize(
    "bad_hash",
    [
        "sha256:" + "\u00e9" * 64,
        "sha256:" + "A" * 64,
        "sha256:abc",
        "sha256:" + "0" * 65,
        "plain-token",
        "",
        None,
    ],
)
def test_lookup_rejects_noncanonical_token_hash_fail_closed(bad_hash):
    # Direct Authenticator construction bypasses loader validation.  A
    # non-ASCII or non-canonical hash must fail closed with AuthError, never
    # leak TypeError (HTTP 500).
    auth = Authenticator(
        {
            "bad": ClientConfig(
                client_id="bad",
                token_sha256=bad_hash,  # type: ignore[arg-type]
                targets=("hal",),
            )
        }
    )
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Bearer any-token")
    with pytest.raises(AuthError):
        auth.known_client("any-token")


def test_v2_client_job_limit_defaults_zero_without_access_grant():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.config_version == 2
    assert client.job_limit("hal") == 0
    assert client.job_limit("unknown-target") == 0


def test_client_job_limit_uses_configured_access_values():
    from compute_mcp.slurm_policy import TargetAccess

    auth = Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("hal", "fwk394"),
                slurm_policy=ClientSlurmPolicy(
                    access={
                        "hal": TargetAccess(max_jobs=0),
                        "fwk394": TargetAccess(max_jobs=3),
                    }
                ),
            )
        }
    )
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.job_limit("hal") == 0
    assert client.job_limit("fwk394") == 3
    # A target without an access entry resolves to zero.
    assert client.job_limit("other") == 0


def test_known_client_carries_access_limits():
    from compute_mcp.slurm_policy import TargetAccess

    auth = Authenticator(
        {
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                slurm_policy=ClientSlurmPolicy(
                    access={"hal": TargetAccess(max_jobs=2)}
                ),
            )
        }
    )
    client = auth.known_client("admin-token")
    assert client is not None
    assert client.job_limit("hal") == 2
    assert client.job_limit("elsewhere") == 0


# -- additive Slurm grant plumbing (C02 / P02 / P05) -------------------------

def _client_policy(**overrides):
    from compute_mcp.slurm_policy import QueueAccess, TargetAccess

    data = {
        "access": MappingProxyType(
            {
                "rosi": TargetAccess(
                    max_jobs=2,
                    shared_create=True,
                    queues=MappingProxyType(
                        {
                            "short": QueueAccess(max_jobs=1),
                            "long": QueueAccess(max_jobs=2),
                        }
                    ),
                )
            }
        ),
        "resource_limits": MappingProxyType(
            {"rosi-site": MappingProxyType({"max-active-jobs": 2})}
        ),
    }
    data.update(overrides)
    return ClientSlurmPolicy(**data)


def test_c02_authenticated_client_carries_exact_slurm_grants():
    auth = Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("rosi",),
                slurm_policy=_client_policy(),
            )
        }
    )
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.job_limit("rosi") == 2
    assert client.allowed_queues("rosi") == frozenset({"short", "long"})
    assert client.may_use_queue("rosi", "short")
    assert not client.may_use_queue("rosi", "other")
    assert client.queue_limit("rosi", "long") == 2
    assert client.queue_limit("rosi", "missing") == 0
    assert client.may_shared_create("rosi") is True
    assert client.may_shared_create("other") is False
    assert client.resource_limit("rosi-site", "max-active-jobs") == 2
    assert client.resource_limit("rosi-site", "max-total-gpus") is None
    # known_client carries the same grant view.
    known = auth.known_client("alpaka-token")
    assert known is not None
    assert known.allowed_queues("rosi") == client.allowed_queues("rosi")


def test_c02_default_client_policy_denies_all_new_grants_and_is_per_instance():
    first = Client(
        client_id="a", allow_all=False, targets=frozenset({"rosi"})
    )
    second = Client(
        client_id="b", allow_all=False, targets=frozenset({"rosi"})
    )
    assert first.slurm_policy is not second.slurm_policy
    assert first.allowed_queues("rosi") == frozenset()
    assert not first.may_use_queue("rosi", "short")
    assert first.may_shared_create("rosi") is False
    assert first.resource_limit("rosi-site", "max-active-jobs") is None


def test_c01_default_client_constructor_uses_v2_empty_access():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.config_version == 2
    assert client.job_limit("hal") == 0
    assert client.may_access("hal")
    assert not client.may_use_queue("hal", "short")
    assert client.allowed_queues("hal") == frozenset()


def test_p05_token_rotation_preserves_grants_and_revokes_old_token():
    policy_a = _client_policy()
    from compute_mcp.slurm_policy import QueueAccess, TargetAccess

    policy_b = ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "rosi": TargetAccess(
                    max_jobs=1,
                    shared_create=False,
                    queues=MappingProxyType({"short": QueueAccess()}),
                )
            }
        )
    )
    auth = Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-old"),
                targets=("rosi",),
                slurm_policy=policy_a,
            ),
            "other": ClientConfig(
                client_id="other",
                token_sha256=hash_token("other-token"),
                targets=("rosi",),
                slurm_policy=policy_b,
            ),
        }
    )
    before = auth.authenticate_bearer("Bearer alpaka-old")
    # Rotate exactly one credential and re-publish the table atomically.
    auth.replace_clients(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-new"),
                targets=("rosi",),
                slurm_policy=policy_a,
            ),
            "other": ClientConfig(
                client_id="other",
                token_sha256=hash_token("other-token"),
                targets=("rosi",),
                slurm_policy=policy_b,
            ),
        }
    )
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Bearer alpaka-old")
    assert auth.known_client("alpaka-old") is None
    after = auth.authenticate_bearer("Bearer alpaka-new")
    assert after.client_id == "alpaka"
    assert after.slurm_policy == before.slurm_policy
    assert after.allowed_queues("rosi") == frozenset({"short", "long"})
    # Another principal's credential and reduced grant set are untouched.
    other = auth.authenticate_bearer("Bearer other-token")
    assert other.client_id == "other"
    assert other.allowed_queues("rosi") == frozenset({"short"})
    assert other.may_shared_create("rosi") is False


def test_p05_replace_clients_invalid_input_keeps_old_credentials_active():
    auth = Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-old"),
                targets=("rosi",),
                slurm_policy=_client_policy(),
            )
        }
    )
    with pytest.raises(ConfigError):
        auth.replace_clients({})
    # The rejected swap did not disturb the active table.
    client = auth.authenticate_bearer("Bearer alpaka-old")
    assert client.allowed_queues("rosi") == frozenset({"short", "long"})


@pytest.mark.parametrize(
    "bad_hash",
    [
        "sha256:" + "\u00e9" * 64,
        "sha256:" + "A" * 64,
        "sha256:abc",
        "sha256:" + "0" * 64 + "garbage",
        "sha256:" + "g" * 64,
        "plain-token",
        "",
    ],
)
def test_replace_clients_rejects_noncanonical_token_hash_and_keeps_old(bad_hash):
    auth = make_auth()
    with pytest.raises(ConfigError):
        auth.replace_clients(
            {
                "bad": ClientConfig(
                    client_id="bad",
                    token_sha256=bad_hash,  # type: ignore[arg-type]
                    targets=("hal",),
                ),
                "alpaka": ClientConfig(
                    client_id="alpaka",
                    token_sha256=hash_token("alpaka-new"),
                    targets=("hal",),
                ),
            }
        )
    # The rejected swap did not disturb the active table.
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.client_id == "alpaka"
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Bearer alpaka-new")


def test_p02_revoked_and_rotated_tokens_cannot_reach_other_principal_cache():
    from compute_mcp.slurm_policy import QueueAccess, TargetAccess

    auth = Authenticator(
        {
            "a": ClientConfig(
                client_id="a",
                token_sha256=hash_token("a-old"),
                targets=("rosi",),
                slurm_policy=_client_policy(),
            ),
            "b": ClientConfig(
                client_id="b",
                token_sha256=hash_token("b-token"),
                targets=("rosi",),
                slurm_policy=ClientSlurmPolicy(
                    access=MappingProxyType(
                        {
                            "rosi": TargetAccess(
                                max_jobs=1,
                                queues=MappingProxyType({"short": QueueAccess()}),
                            )
                        }
                    )
                ),
            ),
        }
    )
    # Cache keyed by the authenticated principal id (never by bearer value).
    cache: dict[str, str] = {}

    def lookup(token: str) -> str | None:
        try:
            client = auth.authenticate_bearer(f"Bearer {token}")
        except AuthError:
            return None
        key = client.client_id
        if key not in cache:
            return None
        # The other principal's grant view cannot widen what it may read.
        if key == "b" and not client.may_use_queue("rosi", "long"):
            return cache.get("b")
        return cache.get(key)

    cache["a"] = "a-private"
    cache["b"] = "b-private"
    assert lookup("a-old") == "a-private"
    assert lookup("b-token") == "b-private"
    # Rotate a and revoke b in one table swap.
    auth.replace_clients(
        {
            "a": ClientConfig(
                client_id="a",
                token_sha256=hash_token("a-new"),
                targets=("rosi",),
                slurm_policy=_client_policy(),
            )
        }
    )
    assert lookup("a-old") is None
    assert lookup("b-token") is None
    assert lookup("a-new") == "a-private"
    # Grant maps are immutable/read-only views; one principal cannot mutate
    # another's effective grants.
    client = auth.authenticate_bearer("Bearer a-new")
    with pytest.raises(TypeError):
        client.slurm_policy.access["rosi"] = None  # type: ignore[index]


# -- config v2 access-tree accessors -----------------------------------------

def _v2_client_policy(**overrides):
    from compute_mcp.slurm_policy import QueueAccess, TargetAccess

    access = {
        "rosi": TargetAccess(
            max_jobs=2,
            shared_create=True,
            queues=MappingProxyType(
                {
                    "gpu-v100": QueueAccess(
                        environments=frozenset({"development", "benchmark"}),
                        max_jobs=2,
                        shared_use=True,
                    ),
                    "gpu-h100": QueueAccess(
                        environments=frozenset({"development"}),
                        max_jobs=1,
                    ),
                    "cpu-new": QueueAccess(
                        environments=frozenset(),
                        test=True,
                        associations=True,
                    ),
                }
            ),
            environment_limits=MappingProxyType({"development": 1}),
        )
    }
    data = {"access": MappingProxyType(access)}
    data.update(overrides)
    return ClientSlurmPolicy(**data)


def _v2_auth():
    from compute_mcp.slurm_policy import QueueAccess, TargetAccess

    return Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-v2"),
                targets=("rosi",),
                allow_all=False,
                label="Alpaka",
                slurm_policy=_v2_client_policy(),
            ),
            "restricted": ClientConfig(
                client_id="restricted",
                token_sha256=hash_token("restricted-v2"),
                targets=("rosi",),
                allow_all=False,
                slurm_policy=ClientSlurmPolicy(
                    access=MappingProxyType(
                        {
                            "rosi": TargetAccess(
                                max_jobs=1,
                                queues=MappingProxyType(
                                    {
                                        "gpu-v100": QueueAccess(
                                            environments=frozenset({"development"}),
                                            max_jobs=1,
                                        )
                                    }
                                ),
                            )
                        }
                    )
                ),
            ),
        }
    )


def test_v2_authenticated_client_access_tree_helpers_and_hidden_names():
    auth = _v2_auth()
    client = auth.authenticate_bearer("Bearer alpaka-v2")
    assert client.config_version == 2
    assert client.job_limit("rosi") == 2
    assert client.effective_target_max_jobs("rosi") == 2
    # Unauthorized targets resolve to zero and disclose no queue names.
    assert client.job_limit("missing") == 0
    assert client.allowed_queues("rosi") == frozenset(
        {"gpu-v100", "gpu-h100", "cpu-new"}
    )
    assert client.visible_queues("rosi") == client.allowed_queues("rosi")
    assert client.allowed_queues("missing") == frozenset()
    assert client.may_use_queue("rosi", "gpu-v100")
    assert client.may_use_queue("rosi", "cpu-new")
    assert client.may_use_queue("rosi", "gpu-h100")
    assert not client.may_use_queue("rosi", "hidden")
    assert client.queue_limit("rosi", "gpu-v100") == 2
    assert client.queue_limit("rosi", "gpu-h100") == 1
    # An omitted queue max inherits the target cap.
    assert client.queue_limit("rosi", "cpu-new") == 2
    assert client.queue_limit("rosi", "hidden") == 0
    assert client.environments("rosi", "gpu-v100") == frozenset(
        {"development", "benchmark"}
    )
    assert client.environments("rosi", "hidden") == frozenset()
    assert client.may_use_queue_environment("rosi", "gpu-v100", "benchmark")
    assert not client.may_use_queue_environment(
        "rosi", "gpu-h100", "benchmark"
    )
    assert not client.may_use_queue_environment("rosi", "gpu-v100", "secret")
    assert client.environment_limit("rosi", "development") == 1
    assert client.environment_limit("rosi", "benchmark") is None
    assert client.environment_limits("rosi") == {"development": 1}
    assert client.environment_limits("missing") == {}
    assert client.queue_test("rosi", "cpu-new") is True
    assert client.queue_associations("rosi", "cpu-new") is True
    assert client.queue_test("rosi", "gpu-v100") is False
    assert client.queue_associations("rosi", "gpu-v100") is False
    assert client.may_shared_use("rosi", "gpu-v100") is True
    assert client.may_shared_use("rosi", "gpu-h100") is False
    assert client.may_shared_use("rosi", "hidden") is False
    assert client.may_shared_create("rosi") is True
    assert client.may_shared_create("missing") is False
    assert client.shared_create_allowed("rosi", "gpu-v100") is True
    # gpu-h100 lacks shared-use, so shared creation is not allowed there.
    assert client.shared_create_allowed("rosi", "gpu-h100") is False
    assert client.resource_limits("rosi-site") == {}
    # Legacy partition maps remain empty for config v2.
    summary = client.effective_rights_summary()
    assert set(summary) == {"rosi"}
    assert set(summary["rosi"]["queues"]) == {"gpu-v100", "gpu-h100", "cpu-new"}
    assert "hidden" not in summary["rosi"]["queues"]
    assert summary["rosi"]["queues"]["gpu-v100"]["environments"] == [
        "benchmark",
        "development",
    ]
    assert summary["rosi"]["environment_limits"] == {"development": 1}
    assert summary["rosi"]["queues"]["cpu-new"]["test"] is True
    assert summary["rosi"]["queues"]["cpu-new"]["associations"] is True
    assert summary["rosi"]["queues"]["gpu-v100"]["shared_use"] is True


def test_v2_empty_access_and_hidden_target_non_disclosure():
    auth = Authenticator(
        {
            "empty": ClientConfig(
                client_id="empty",
                token_sha256=hash_token("empty-v2"),
                targets=(),
                allow_all=False,
                slurm_policy=ClientSlurmPolicy(access=MappingProxyType({})),
                config_version=2,
            )
        }
    )
    client = auth.authenticate_bearer("Bearer empty-v2")
    assert client.job_limit("rosi") == 0
    assert client.effective_target_max_jobs("rosi") == 0
    assert client.allowed_queues("rosi") == frozenset()
    assert client.may_use_queue("rosi", "gpu-v100") is False
    assert not client.may_access("rosi")
    assert client.effective_rights_summary() == {}

    restricted = _v2_auth().authenticate_bearer("Bearer restricted-v2")
    assert restricted.allowed_queues("rosi") == frozenset({"gpu-v100"})
    assert restricted.environments("rosi", "gpu-v100") == frozenset(
        {"development"}
    )
    assert not restricted.may_use_queue_environment(
        "rosi", "gpu-v100", "benchmark"
    )
    assert restricted.allowed_queues("rosi").isdisjoint({"gpu-h100", "cpu-new"})
    assert restricted.effective_rights_summary()["rosi"].get("queues", {}).keys() == {
        "gpu-v100"
    }


def test_v1_client_shape_job_limits_and_version_rejected():
    from compute_mcp.slurm_policy import ClientSlurmPolicy as Policy

    with pytest.raises(TypeError):
        ClientConfig(
            client_id="alpaka",
            token_sha256=hash_token("alpaka-token"),
            targets=("rosi",),
            job_limits={"rosi": 3},  # type: ignore[call-arg]
        )
    with pytest.raises(ConfigError, match="config_version must be 2"):
        ClientConfig(
            client_id="alpaka",
            token_sha256=hash_token("alpaka-token"),
            config_version=1,
        )
    with pytest.raises(ConfigError, match="config_version must be 2"):
        Client(
            client_id="alpaka",
            allow_all=False,
            targets=frozenset({"rosi"}),
            config_version=1,
        )
    client = Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("rosi",),
                slurm_policy=Policy(),
            )
        }
    ).authenticate_bearer("Bearer alpaka-token")
    assert client.config_version == 2
    assert client.job_limit("rosi") == 0
    assert client.effective_target_max_jobs("rosi") == 0
    assert client.allowed_queues("rosi") == frozenset()
    assert not client.may_use_queue("rosi", "short")
    assert client.queue_limit("rosi", "long") == 0
    assert client.environments("rosi", "short") == frozenset()
    assert client.may_use_queue_environment("rosi", "short", "dev") is False
    assert client.environment_limit("rosi", "dev") is None
    assert client.queue_test("rosi", "short") is False
    assert client.queue_associations("rosi", "short") is False
    assert client.may_shared_use("rosi", "short") is False
    assert client.may_shared_create("rosi") is False
    assert client.effective_rights_summary() == {}

def test_p05_v2_rotation_replace_clients_preserves_access_without_widening():
    auth = _v2_auth()
    before = auth.authenticate_bearer("Bearer alpaka-v2")
    auth.replace_clients(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-rotated-v2"),
                targets=("rosi",),
                allow_all=False,
                label="Alpaka",
                slurm_policy=_v2_client_policy(),
            )
        }
    )
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Bearer alpaka-v2")
    assert auth.known_client("alpaka-v2") is None
    # The removed restricted principal authenticates nowhere.
    with pytest.raises(AuthError):
        auth.authenticate_bearer("Bearer restricted-v2")
    after = auth.authenticate_bearer("Bearer alpaka-rotated-v2")
    assert after.slurm_policy == before.slurm_policy
    assert after.allowed_queues("rosi") == before.allowed_queues("rosi")
    assert after.environments("rosi", "gpu-v100") == before.environments(
        "rosi", "gpu-v100"
    )
    assert after.job_limit("rosi") == 2
    assert not after.may_use_queue("rosi", "hidden")
    # Access mappings are immutable views; a principal cannot widen itself.
    with pytest.raises(TypeError):
        after.slurm_policy.access["rosi"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        after.slurm_policy.access["rosi"].queues["gpu-h100"] = None  # type: ignore[index]
    # A rejected swap leaves the rotated active table untouched.
    with pytest.raises(ConfigError):
        auth.replace_clients({})
    assert auth.authenticate_bearer("Bearer alpaka-rotated-v2").client_id == "alpaka"


def test_v2_explicit_admin_grants_target_access_without_resource_grants():
    auth = Authenticator(
        {
            "operator": ClientConfig(
                client_id="operator",
                token_sha256=hash_token("operator-token"),
                targets=(),
                allow_all=False,
                admin=True,
                config_version=2,
            )
        }
    )
    client = auth.authenticate_bearer("Bearer operator-token")
    assert client.admin is True
    assert client.allow_all is False
    assert client.config_version == 2
    assert client.is_admin is True
    client.require_admin()
    # Admin identity grants target-level access without an access-tree entry.
    assert client.may_access("site")
    client.require_target("site")
    # Queue/environment/private-job resource grants stay empty.
    assert client.job_limit("site") == 0
    assert dict(client.slurm_policy.access) == {}
    known = auth.known_client("operator-token")
    assert known is not None and known.is_admin and known.may_access("site")
    # A wildcard target ACL without explicit admin is target access only.
    legacy = make_auth().authenticate_bearer("Bearer admin-token")
    assert legacy.allow_all is True and legacy.admin is True
    assert legacy.is_admin is True and legacy.may_access("anything")
    wildcard = Authenticator(
        {
            "wild": ClientConfig(
                client_id="wild",
                token_sha256=hash_token("wild-token"),
                targets=(),
                allow_all=True,
                admin=False,
            )
        }
    ).authenticate_bearer("Bearer wild-token")
    assert wildcard.allow_all is True and wildcard.admin is False
    assert wildcard.is_admin is False and wildcard.may_access("anything")
    with pytest.raises(ForbiddenTarget):
        wildcard.require_admin()


def test_client_config_version_defaults_two_and_only_two_is_allowed():
    from compute_mcp.auth import is_v2_client_config

    default_admin = ClientConfig(
        client_id="operator",
        token_sha256=hash_token("operator-token"),
        targets=(),
        allow_all=False,
        admin=True,
    )
    v2_admin = ClientConfig(
        client_id="operator",
        token_sha256=hash_token("operator-token"),
        targets=(),
        allow_all=False,
        admin=True,
        config_version=2,
    )
    assert default_admin.config_version == 2
    assert is_v2_client_config(default_admin) is True
    assert is_v2_client_config(v2_admin) is True
    for bad in (1, 0, 3, None, True, "2"):
        with pytest.raises(ConfigError, match="config_version must be 2"):
            ClientConfig(
                client_id="operator",
                token_sha256=hash_token("operator-token"),
                config_version=bad,  # type: ignore[arg-type]
            )
    client = Authenticator({"operator": default_admin}).authenticate_bearer(
        "Bearer operator-token"
    )
    assert client.config_version == 2
    assert client.is_admin is True
    assert client.job_limit("site") == 0
    v2_client = Authenticator({"operator": v2_admin}).authenticate_bearer(
        "Bearer operator-token"
    )
    assert v2_client.config_version == 2
    assert v2_client.job_limit("site") == 0

def test_non_admin_operator_client_id_is_not_an_admin_principal():
    auth = Authenticator(
        {
            "operator": ClientConfig(
                client_id="operator",
                token_sha256=hash_token("operator-token"),
                targets=(),
                allow_all=True,
                admin=False,
                config_version=2,
            )
        }
    )
    client = auth.authenticate_bearer("Bearer operator-token")
    assert client.client_id == "operator"
    assert client.allow_all is True
    assert client.is_admin is False
    with pytest.raises(ForbiddenTarget):
        client.require_admin()


def test_f38_authenticated_and_known_client_preset_grants_and_rights_parity():
    from compute_mcp.presets import PresetGrant

    grant = PresetGrant(
        client_id="alpaka",
        alias="rosi-short",
        max_jobs=1,
        source_path="clients.alpaka.presets.rosi-short",
    )
    source_grants = {"rosi-short": grant}
    auth = Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-v2"),
                targets=("rosi",),
                allow_all=False,
                label="Alpaka",
                slurm_policy=_v2_client_policy(),
                preset_grants=source_grants,
            )
        }
    )
    client = auth.authenticate_bearer("Bearer alpaka-v2")
    known = auth.known_client("alpaka-v2")
    assert known is not None
    # Mutating the ClientConfig source mapping after authentication cannot
    # widen the frozen principal or its rights summary.
    source_grants["late"] = PresetGrant(
        client_id="alpaka",
        alias="late",
        max_jobs=2,
        source_path="clients.alpaka.presets.late",
    )
    for principal in (client, known):
        assert principal.preset_grants == {"rosi-short": grant}
        assert isinstance(principal.preset_grants, MappingProxyType)
        assert "late" not in principal.preset_grants
        with pytest.raises(TypeError):
            principal.preset_grants["other"] = grant  # type: ignore[index]
    assert client.effective_rights_summary() == known.effective_rights_summary()
    assert client.effective_rights_summary()["rosi"]["queues"]["gpu-v100"][
        "effective_max_jobs"
    ] == 2


def test_f38_default_client_preset_grants_is_empty_and_immutable():
    client = Client(
        client_id="alpaka", allow_all=False, targets=frozenset({"rosi"})
    )
    assert client.preset_grants == {}
    assert isinstance(client.preset_grants, MappingProxyType)
    with pytest.raises(TypeError):
        client.preset_grants["short"] = object()  # type: ignore[index]


def test_hash_token_rejects_surrogates():
    with pytest.raises(AuthError):
        hash_token("\udcff")


def test_invalid_utf8_bearer_rejected_as_auth_error():
    auth = make_auth()
    # aiohttp decodes raw request headers with surrogateescape, producing lone
    # surrogates for invalid UTF-8 bytes.
    raw = b"Bearer \xff\xfe".decode("utf-8", "surrogateescape")
    with pytest.raises(AuthError):
        auth.authenticate_bearer(raw)
