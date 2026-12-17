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


def test_client_job_limit_defaults_to_one():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.job_limit("hal") == 1
    assert client.job_limit("unknown-target") == 1


def test_client_job_limit_uses_configured_values():
    auth = Authenticator(
        {
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("hal", "fwk394"),
                job_limits={"hal": 0, "fwk394": 3},
            )
        }
    )
    client = auth.authenticate_bearer("Bearer alpaka-token")
    assert client.job_limit("hal") == 0
    assert client.job_limit("fwk394") == 3
    # An absent key still resolves to the default of one.
    assert client.job_limit("other") == 1


def test_known_client_carries_job_limits():
    auth = Authenticator(
        {
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                job_limits={"hal": 2},
            )
        }
    )
    client = auth.known_client("admin-token")
    assert client is not None
    assert client.job_limit("hal") == 2
    assert client.job_limit("elsewhere") == 1


# -- additive Slurm grant plumbing (C02 / P02 / P05) -------------------------

def _client_policy(**overrides):
    data = {
        "allowed_queues": MappingProxyType({"rosi": frozenset({"short", "long"})}),
        "queue_limits": MappingProxyType(
            {"rosi": MappingProxyType({"short": 1, "long": 2})}
        ),
        "slurm_discovery": MappingProxyType(
            {"rosi": frozenset({"gpu-debug", "gpu-long"})}
        ),
        "slurm_tests": MappingProxyType({"rosi": frozenset({"gpu-long"})}),
        "shared_create": MappingProxyType({"rosi": True}),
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
                job_limits={"rosi": 2},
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
    assert client.queue_limit("rosi", "missing") is None
    assert client.slurm_discovery("rosi") == frozenset({"gpu-debug", "gpu-long"})
    assert client.slurm_tests("rosi") == frozenset({"gpu-long"})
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
    assert first.slurm_discovery("rosi") == frozenset()
    assert first.slurm_tests("rosi") == frozenset()
    assert first.may_shared_create("rosi") is False
    assert first.resource_limit("rosi-site", "max-active-jobs") is None


def test_c01_legacy_client_constructor_and_authenticator_unchanged():
    auth = make_auth()
    client = auth.authenticate_bearer("Bearer alpaka-token")
    # Legacy behaviour: default job limit 1 and no implicit Slurm grants.
    assert client.job_limit("hal") == 1
    assert client.may_access("hal")
    assert not client.may_use_queue("hal", "short")
    assert client.allowed_queues("hal") == frozenset()


def test_p05_token_rotation_preserves_grants_and_revokes_old_token():
    policy_a = _client_policy()
    policy_b = ClientSlurmPolicy(
        allowed_queues=MappingProxyType({"rosi": frozenset({"short"})}),
        queue_limits=MappingProxyType({}),
        slurm_discovery=MappingProxyType({}),
        slurm_tests=MappingProxyType({}),
        shared_create=MappingProxyType({"rosi": False}),
        resource_limits=MappingProxyType({}),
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


def test_p02_revoked_and_rotated_tokens_cannot_reach_other_principal_cache():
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
                    allowed_queues=MappingProxyType(
                        {"rosi": frozenset({"short"})}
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
        client.slurm_policy.allowed_queues["rosi"] = frozenset({"long"})
