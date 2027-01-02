# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""HTTP-facing data-directory grant helpers for the gateway.

All durable authorization state lives in :mod:`compute_mcp.data_access`; this
module implements selector/resolution policy, strict query handling, public
projection (alias hiding), typed source verification over the authenticated
route, shared-job data guards and revocation effects without bloating the main
gateway module.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from . import jobs as jobcore
from .bundle import (
    DataCreateSourceRequest,
    DataProbeRequest,
    DeploymentLayoutError,
    resolve_deploy_dir,
)
from .config import ConfigError, container_login_user
from .data_access import DataAccessError, DataAccessService
from .data_paths import (
    DataPathError,
    expand_symbolic_home_path,
    is_under,
    normalize_native_path,
    paths_overlap,
    suggest_destination,
    validate_destination,
    validate_grant_source,
)
from .schemas.data import (
    DATA_MOUNTS_CAPABILITY,
    MAX_DATA_HANDLES,
    AudienceGrantEvidence,
    DataAccessMode,
    DataMountPlan,
    DataMountSpec,
    normalize_handles,
)
from .slurm_policy import PolicyError, shared_data_audience

log = logging.getLogger("compute_mcp.gateway")

#: System/control source roots that must never be exposed by a data grant.
_SYSTEM_SOURCE_ROOTS: tuple[str, ...] = (
    "/etc",
    "/proc",
    "/sys",
    "/dev",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/lib32",
    "/libx32",
    "/boot",
    "/run",
    "/root",
    "/var",
    "/opt",
    "/computemcp",
    "/computemcp-identity",
    "/computemcp-runtime",
)
_FORBIDDEN_SOURCE_COMPONENTS = frozenset(
    {
        ".ssh",
        ".gnupg",
        ".aws",
        ".azure",
        ".kube",
        ".docker",
        ".netrc",
        ".git-credentials",
        "known_hosts",
        "authorized_keys",
        "id_rsa",
        "id_dsa",
        "id_ecdsa",
        "id_ed25519",
        "tokens.toml",
        ".terok",
        ".computemcp",
    }
)

DEFAULT_DATA_ACTIVATION_TIMEOUT = 600


# ---------------------------------------------------------------------------
# Errors, auth and strict query parsing
# ---------------------------------------------------------------------------


def require_data_admin(client: Any) -> None:
    if not getattr(client, "is_admin", False):
        raise DataAccessError(
            "data_access_denied",
            "administrator privileges are required",
            403,
        )


def parse_query_model(request: Any, model: type, allowed: set[str], boundary: str):
    """Parse a strict query string into a closed Pydantic model.

    Rejects unknown and duplicate parameters before Pydantic validation; the
    only scalar coercion is the decimal ``limit`` page size, matching the CLI
    which sends it as a decimal string.
    """
    query = request.query
    seen: set[str] = set()
    raw: dict[str, Any] = {}
    try:
        items = list(query.items())
    except Exception:  # pragma: no cover - synthetic request
        items = []
    for key, value in items:
        if key in seen:
            raise PolicyError(
                "invalid_request", "duplicate query parameter is not permitted"
            )
        seen.add(key)
        if key not in allowed:
            raise PolicyError(
                "invalid_request", "query has unknown parameters"
            )
        if key == "limit":
            if not isinstance(value, str) or not value.isdigit():
                raise PolicyError(
                    "invalid_request", "'limit' must be an integer from 1 to 200"
                )
            raw[key] = int(value)
        else:
            raw[key] = value
    from .validation import parse_gateway_request, boundary_to_policy_error
    from .schemas.base import BoundaryError

    try:
        return parse_gateway_request(model, raw, boundary)
    except BoundaryError as exc:
        raise boundary_to_policy_error(exc) from None


def parse_data_handles_field(body: Mapping[str, Any]) -> list[str] | None:
    """Validate an optional ``data_handles`` JSON body field."""
    if "data_handles" not in body:
        return None
    value = body.get("data_handles")
    if value is None:
        return None
    try:
        normalized = normalize_handles(value)
    except (TypeError, ValueError) as exc:
        raise PolicyError(
            "invalid_request", f"invalid data_handles: {exc}"
        ) from None
    if not normalized:
        return None
    return list(normalized)


# ---------------------------------------------------------------------------
# Target selector policy + alias-safe projection
# ---------------------------------------------------------------------------


def require_data_capable_target(gw: Any, target: Any) -> None:
    """Require a managed Slurm container target; reject other launch paths."""
    if target is None or not gw._is_multijob(target):
        raise DataAccessError(
            "data_capability_missing",
            "data directory grants require a managed Slurm container target",
            409,
        )
    if not gw._policy_enabled_target(target.name):
        raise DataAccessError(
            "data_capability_missing",
            "data directory grants require a managed Slurm container target",
            409,
        )


def _alias_physical(gw: Any, selector: str) -> str | None:
    snapshot = gw._policy_snapshot()
    policy = gw._preset_policy_for(snapshot)
    if policy is None:
        return None
    definitions = getattr(policy, "definitions", None)
    if not isinstance(definitions, Mapping):
        return None
    resolved = definitions.get(selector)
    if resolved is None:
        return None
    value = getattr(resolved, "target", None)
    return value if isinstance(value, str) and value else None


def client_has_direct_target_access(client: Any, physical: str) -> bool:
    """Whether the client may address *physical* directly (not alias-only).

    Config v2 materializes ``client.targets`` for every access anchor, so a
    preset-only anchor has the target name but no directly granted queues.
    """
    if client is None:
        return False
    if getattr(client, "is_admin", False) or getattr(client, "allow_all", False):
        return True
    try:
        if client.allowed_queues(physical):
            return True
    except Exception:  # noqa: BLE001
        pass
    return False


def resolve_target_selector(
    gw: Any,
    client: Any,
    selector: object,
    *,
    admin: bool = False,
) -> tuple[str, Any]:
    """Resolve a physical target or granted preset alias to a managed target."""
    if not isinstance(selector, str) or not selector:
        raise DataAccessError("data_source_invalid", "target is invalid", 422)
    snapshot = gw._policy_snapshot()
    if gw._selector_is_alias(snapshot, selector):
        if admin:
            physical = _alias_physical(gw, selector)
            if physical is None or physical not in gw.config.targets:
                raise PolicyError(
                    "not_found", "the requested object is not available"
                )
        else:
            resolution = gw._resolve_alias_selector(
                snapshot,
                client,
                selector,
                kind="private",
                mode="preview",
                operation="preview",
            )
            physical = resolution.physical_target
            if physical not in gw.config.targets:
                raise PolicyError(
                    "not_found", "the requested object is not available"
                )
    else:
        physical = selector
        target = gw.config.targets.get(physical)
        if target is None:
            raise PolicyError(
                "not_found", "the requested object is not available"
            )
        if not admin and (
            not gw._client_may_access_target(client, physical)
            or not client_has_direct_target_access(client, physical)
        ):
            raise PolicyError(
                "not_found", "the requested object is not available"
            )
    target = gw.config.targets.get(physical)
    if target is None:
        raise PolicyError("not_found", "the requested object is not available")
    require_data_capable_target(gw, target)
    return physical, target


def _granted_aliases(gw: Any, client: Any, physical: str) -> list[str]:
    if client is None:
        return []
    snapshot = gw._policy_snapshot()
    try:
        mapping = gw._preset_discovery_map(
            snapshot, client.client_id, physical
        )
    except Exception:  # noqa: BLE001 - non-enumerating discovery
        return []
    aliases = [
        alias
        for alias in mapping
        if _alias_physical(gw, alias) == physical
    ]
    return sorted(str(alias) for alias in aliases)


def project_target_selector(
    gw: Any,
    client: Any,
    physical: str,
    *,
    selector_hint: str | None = None,
    admin: bool = False,
) -> str | None:
    """Project a permitted selector and never leak a hidden physical target."""
    if admin or (client is not None and getattr(client, "is_admin", False)):
        return physical
    hint = selector_hint if isinstance(selector_hint, str) and selector_hint else None
    hint_alias = (
        hint
        if hint is not None
        and hint != physical
        and _alias_physical(gw, hint) == physical
        else None
    )
    if hint_alias is not None:
        return hint_alias
    direct_access = client_has_direct_target_access(client, physical)
    if direct_access:
        if hint is not None and hint != "":
            return hint
        return physical
    aliases = _granted_aliases(gw, client, physical)
    if aliases:
        return aliases[0]
    if hint is not None and hint != physical:
        return hint
    return None


def project_request_view(
    gw: Any,
    client: Any,
    item: dict[str, Any],
    record: Any,
    *,
    admin: bool = False,
) -> dict[str, Any]:
    out = dict(item)
    out["target"] = project_target_selector(
        gw,
        client,
        record.target,
        selector_hint=record.requested_selector,
        admin=admin,
    )
    out["requested_selector"] = record.requested_selector
    # Expose physical target only to administrators.
    if admin:
        out["physical_target"] = record.target
    else:
        out.pop("physical_target", None)
    nested = out.get("grant")
    if isinstance(nested, dict):
        out["grant"] = project_grant_view(
            gw,
            client,
            nested,
            None,
            selector_hint=record.requested_selector,
            admin=admin,
        )
    return out


def project_grant_view(
    gw: Any,
    client: Any,
    item: dict[str, Any],
    resource: Any,
    *,
    selector_hint: str | None = None,
    admin: bool = False,
) -> dict[str, Any]:
    out = dict(item)
    physical = getattr(resource, "target", None)
    if physical is None:
        physical = out.get("target")
    if isinstance(physical, str) and physical:
        out["target"] = project_target_selector(
            gw,
            client,
            physical,
            selector_hint=selector_hint,
            admin=admin,
        )
        if admin:
            out["physical_target"] = physical
        else:
            out.pop("physical_target", None)
    nested = out.get("grant")
    if isinstance(nested, dict):
        out["grant"] = project_grant_view(
            gw,
            client,
            nested,
            None,
            selector_hint=selector_hint,
            admin=admin,
        )
    return out


# ---------------------------------------------------------------------------
# Protected source/destination rules and typed route probe
# ---------------------------------------------------------------------------


def _canonical_protected_control_path(
    value: object, *, what: str
) -> str | None:
    """Resolve a gateway-local control path to a canonical absolute path.

    Relative ``--config``/``--token-file``/state/key paths are resolved against
    the gateway process CWD before entering protected-path validation, which
    requires canonical absolute roots.  A resolution failure fails closed:
    omitting the root would allow grants that may expose it, while passing the
    unresolved value would break unrelated grants with ``data_source_invalid``.
    """
    if value is None:
        return None
    try:
        text = os.fspath(value)
    except TypeError:
        return None
    if isinstance(text, bytes) or not text:
        return None
    try:
        expanded = os.path.expanduser(text)
        return str(Path(expanded).resolve(strict=False))
    except (OSError, RuntimeError, ValueError):
        raise DataAccessError(
            "data_source_protected",
            f"cannot resolve protected {what} path",
            422,
        ) from None


def _configured_state_root_safe(gw: Any) -> str | None:
    try:
        root = gw.state_root if gw.state_root is not None else gw._default_state_root()
    except Exception:  # noqa: BLE001 - optional when gateway has no state root
        return None
    return _canonical_protected_control_path(root, what="state root")


def target_protected_source_paths(gw: Any, target: Any) -> list[str]:
    """Protected host/control roots for one target (component boundaries)."""
    roots: set[str] = set(_SYSTEM_SOURCE_ROOTS)
    state_root = _configured_state_root_safe(gw)
    if state_root:
        roots.add(state_root)
    config = gw.config
    for value in (config.config_path, config.token_file):
        resolved = _canonical_protected_control_path(
            value, what="config or token"
        )
        if resolved:
            roots.add(resolved)
    for attr in ("client_key", "client_public_key", "known_hosts"):
        resolved = _canonical_protected_control_path(
            getattr(target, attr, None), what=attr
        )
        if resolved:
            roots.add(resolved)
    container = getattr(target, "container", None)
    storage_root = (
        getattr(container, "storage_root", None)
        if container is not None
        else None
    )
    if isinstance(storage_root, str) and storage_root:
        roots.add(storage_root)
    if isinstance(getattr(target, "home_base", None), str):
        roots.add(target.home_base)
    # ``container.host_home`` is deliberately not a protected path root here:
    # both absolute and resolved symbolic host homes use the equal/ancestor
    # managed-home check in ``_validate_protected_source`` (which allows
    # research subdirectories), and unresolved symbolic values fail closed via
    # ``require_symbolic_host_home`` there.
    try:
        roots.add(resolve_deploy_dir(target))
    except Exception:  # noqa: BLE001
        pass
    # A live route records the deploy directory resolved on the target host.
    # Protect that exact path too so a symbolic deploy-dir still covers its
    # real location and ancestors (e.g. a home directory containing it).
    runtimes = getattr(gw, "runtimes", None)
    if isinstance(runtimes, Mapping):
        runtime = runtimes.get(getattr(target, "name", None))
        tunnel = getattr(runtime, "tunnel", None) if runtime is not None else None
        resolved_deploy = getattr(tunnel, "deploy_dir", None)
        if isinstance(resolved_deploy, str) and resolved_deploy.startswith("/"):
            roots.add(resolved_deploy)
    home_base = getattr(target, "home_base", None)
    if not home_base and isinstance(storage_root, str) and storage_root not in ("", "/"):
        home_base = storage_root.rstrip("/") + "-homes"
    if isinstance(home_base, str) and home_base:
        roots.add(f"{home_base.rstrip('/')}/{target.name}/workspaces")
        roots.add(f"{home_base.rstrip('/')}/{target.name}")
    policy = getattr(target, "slurm_policy", None)
    queues = getattr(policy, "queues", None) or {}
    if isinstance(queues, Mapping):
        for queue_name, queue in queues.items():
            environments = getattr(queue, "environments", None) or {}
            if not isinstance(environments, Mapping):
                continue
            for environment_name in environments:
                if isinstance(storage_root, str) and storage_root:
                    roots.add(
                        f"{storage_root.rstrip('/')}/{target.name}/queues/"
                        f"{queue_name}/environments/{environment_name}"
                    )
                if isinstance(home_base, str) and home_base:
                    roots.add(
                        f"{home_base.rstrip('/')}/{target.name}/queues/"
                        f"{queue_name}/environments/{environment_name}"
                    )
    return sorted(roots)


def _has_forbidden_component(path: str) -> bool:
    for component in path.split("/"):
        if component.lower() in _FORBIDDEN_SOURCE_COMPONENTS:
            return True
    return False


def _host_home_setting(target: Any) -> str | None:
    container = getattr(target, "container", None)
    value = (
        getattr(container, "host_home", None)
        if container is not None
        else None
    )
    return value if isinstance(value, str) and value else None


def _is_symbolic_home_value(value: str) -> bool:
    return (
        value == "$HOME"
        or value.startswith("$HOME/")
        or value == "~"
        or value.startswith("~/")
    )


def _normalize_account_home(value: object) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return normalize_native_path(
            value, allow_root=False, bind_safe=False
        )
    except DataPathError:
        return None


def _runtime_account_home(gw: Any, target: Any) -> str | None:
    """Return the cached remote route account home for *target*, if known."""
    if gw is None:
        return None
    runtimes = getattr(gw, "runtimes", None)
    if not isinstance(runtimes, Mapping):
        return None
    runtime = runtimes.get(getattr(target, "name", None))
    if runtime is None:
        return None
    for holder in (getattr(runtime, "tunnel", None), runtime):
        if holder is None:
            continue
        normalized = _normalize_account_home(
            getattr(holder, "account_home", None)
        )
        if normalized is not None:
            return normalized
    return None


def _remember_account_home(
    gw: Any, target: Any, value: object
) -> str | None:
    """Validate and cache the remote route account home from a probe."""
    normalized = _normalize_account_home(value)
    if normalized is None:
        return None
    runtimes = getattr(gw, "runtimes", None)
    if isinstance(runtimes, Mapping):
        runtime = runtimes.get(getattr(target, "name", None))
        if runtime is not None:
            for holder in (getattr(runtime, "tunnel", None), runtime):
                if holder is None:
                    continue
                try:
                    setattr(holder, "account_home", normalized)
                except Exception:  # noqa: BLE001 - best-effort cache
                    pass
    return normalized


def _resolved_host_homes(
    gw: Any,
    target: Any,
    *,
    account_home: str | None = None,
) -> tuple[list[str], bool]:
    """Return ``(absolute_host_homes, symbolic_unresolved)`` for *target*.

    Absolute ``container.host_home`` values are normalized directly.  Symbolic
    ``$HOME``/``~`` values are resolved against the remote route account home
    (explicit probe metadata, a runtime/tunnel cache, or the route deployment
    record), never the gateway host environment.  When a symbolic host home
    cannot be resolved the caller must fail closed.
    """
    value = _host_home_setting(target)
    if value is None:
        return [], False
    if value.startswith("/"):
        try:
            return [
                normalize_native_path(
                    value, allow_root=False, bind_safe=False
                )
            ], False
        except DataPathError:
            return [], False
    if not _is_symbolic_home_value(value):
        return [], False
    home = _normalize_account_home(account_home)
    if home is None:
        home = _runtime_account_home(gw, target)
    if home is None:
        return [], True
    try:
        resolved = expand_symbolic_home_path(value, home)
    except DataPathError:
        return [], True
    if resolved is None:
        return [], True
    return [resolved], False


def _target_host_homes(
    target: Any,
    *,
    gw: Any = None,
    account_home: str | None = None,
) -> list[str]:
    homes, unresolved = _resolved_host_homes(
        gw, target, account_home=account_home
    )
    if unresolved:
        return []
    return homes


def _validate_protected_source(
    gw: Any,
    target: Any,
    path: str,
    *,
    original: str | None,
    account_home: str | None,
    require_symbolic_host_home: bool,
) -> str:
    try:
        normalized = normalize_native_path(
            path, allow_root=False, bind_safe=True
        )
    except DataPathError as exc:
        raise DataAccessError(exc.code, exc.message, 422) from None
    protected = target_protected_source_paths(gw, target)
    host_homes, unresolved_symbolic = _resolved_host_homes(
        gw, target, account_home=account_home
    )
    for candidate in (normalized, original):
        if not isinstance(candidate, str) or not candidate:
            continue
        try:
            checked = normalize_native_path(
                candidate, allow_root=False, bind_safe=True
            )
        except DataPathError as exc:
            raise DataAccessError(exc.code, exc.message, 422) from None
        if _has_forbidden_component(checked):
            raise DataAccessError(
                "data_source_protected",
                "source path overlaps a protected credential or control path",
                422,
            )
        if require_symbolic_host_home and unresolved_symbolic:
            raise DataAccessError(
                "data_source_protected",
                "source path cannot be proven separate from an unresolved "
                "symbolic managed home root",
                422,
            )
        for host_home in host_homes:
            # Protect the home root itself and any ancestor that would expose
            # it, while allowing research subdirectories that do not overlap
            # credential/control paths.
            if is_under(host_home, checked, non_strict=True):
                raise DataAccessError(
                    "data_source_protected",
                    "source path exposes a protected managed home root",
                    422,
                )
        try:
            validate_grant_source(checked, protected_paths=protected)
        except DataPathError as exc:
            raise DataAccessError(exc.code, exc.message, 422) from None
    return normalized


def _validate_protected_source_static(
    gw: Any, target: Any, path: str, *, original: str | None = None
) -> str:
    """Pre-probe syntax and absolute/symbolic-suffix protection check."""
    return _validate_protected_source(
        gw,
        target,
        path,
        original=original,
        account_home=None,
        require_symbolic_host_home=False,
    )


def validate_protected_source(
    gw: Any,
    target: Any,
    path: str,
    *,
    original: str | None = None,
    account_home: str | None = None,
) -> str:
    """Validate normalized source syntax and protected-root separation.

    Symbolic ``container.host_home`` roots are resolved with the route account
    home and checked with the same equal/ancestor rule as absolute roots.  An
    unresolved symbolic host home fails closed.
    """
    return _validate_protected_source(
        gw,
        target,
        path,
        original=original,
        account_home=account_home,
        require_symbolic_host_home=True,
    )


def _managed_container_homes(target: Any) -> list[str]:
    homes = {"/root"}
    try:
        homes.add("/home/" + container_login_user(target))
    except Exception:  # noqa: BLE001
        homes.add("/home/ubuntu")
    policy = getattr(target, "slurm_policy", None)
    queues = getattr(policy, "queues", None) or {}
    if isinstance(queues, Mapping):
        for queue in queues.values():
            environments = getattr(queue, "environments", None) or {}
            if not isinstance(environments, Mapping):
                continue
            for environment in environments.values():
                user = getattr(environment, "container_user", None)
                if isinstance(user, str) and user:
                    homes.add("/home/" + user)
    return sorted(homes)


def validate_destination_for_target(
    gw: Any,
    target: Any,
    destination: str,
    *,
    source: str,
) -> str:
    """Validate a container destination and report an actionable suggestion."""
    try:
        return validate_destination(
            destination,
            managed_homes=_managed_container_homes(target),
        )
    except DataPathError as exc:
        if exc.code == "mount_path_conflict":
            suggestion = suggest_destination(
                destination if destination.startswith("/") else source
            )
            raise DataAccessError(
                "mount_path_conflict",
                f"{exc.message}; choose a different destination such as "
                f"{suggestion}",
                409,
            ) from None
        raise DataAccessError(exc.code, exc.message, 422) from None


async def _outcome_value(value: Any) -> Any:
    import inspect

    if inspect.isawaitable(value):
        return await value
    return value


async def _create_missing_source_directory(
    gw: Any,
    target: Any,
    target_name: str,
    requested: str,
    *,
    timeout: float,
    access: str | None,
    record: Mapping[str, Any],
    pre_create: Callable[[str, str | None], None] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Create one missing source directory on the live route, then re-probe."""
    transport = gw._slurm_transport()
    create_op = getattr(transport, "data_create_source", None)
    helper = await gw._transport_capability_dict(target)
    if not (
        gw._helper_supports(helper, "data_source_create_v1")
        and "DATA_CREATE_SOURCE" in (helper.get("operations") or ())
        and callable(create_op)
    ):
        raise DataAccessError(
            "data_capability_missing",
            "target helper does not support data source directory creation; "
            "update the installed helper first",
            409,
        )
    parent_canonical = record.get("parent_canonical_path")
    if (
        record.get("parent_exists") is not True
        or not isinstance(parent_canonical, str)
        or not parent_canonical
    ):
        raise DataAccessError(
            "data_source_missing",
            "source parent directory does not exist",
            422,
        )
    if record.get("parent_is_directory") is not True:
        raise DataAccessError(
            "data_source_not_directory",
            "source parent path is not a directory",
            422,
        )
    if record.get("parent_writable") is not True:
        raise DataAccessError(
            "data_source_unavailable",
            "source parent directory is not writable by the remote account",
            422,
        )
    basename = requested.rsplit("/", 1)[-1]
    try:
        candidate = normalize_native_path(
            parent_canonical.rstrip("/") + "/" + basename,
            allow_root=False,
            bind_safe=True,
        )
    except DataPathError as exc:
        raise DataAccessError(exc.code, exc.message, 422) from None
    route_account_home = _remember_account_home(
        gw, target, record.get("account_home")
    )
    candidate = validate_protected_source(
        gw,
        target,
        candidate,
        original=requested,
        account_home=route_account_home,
    )
    if pre_create is not None:
        pre_create(candidate, route_account_home)
    request = DataCreateSourceRequest(
        request_id="create-" + uuid.uuid4().hex,
        target_path=requested,
        expected_parent=parent_canonical,
    )
    try:
        outcome = await _outcome_value(
            create_op(target, request, timeout=timeout)
        )
    except Exception as exc:  # noqa: BLE001 - never leak raw transport text
        raise DataAccessError(
            "data_source_unavailable",
            f"source directory creation failed ({type(exc).__name__})",
            422,
            transient=True,
        ) from None
    status = str(getattr(outcome, "status", "") or "")
    code = str(getattr(outcome, "code", "") or "")
    if status != "ok":
        if code == "data_capability_missing" or (
            status in ("unsupported",)
            and code in ("unsupported_capability", "unsupported_operation")
        ):
            raise DataAccessError(
                "data_capability_missing",
                "target helper does not support data source directory creation",
                409,
            )
        raise DataAccessError(
            "data_source_unavailable",
            "source directory could not be created on the route node",
            422,
            transient=True,
        )
    created_record: Mapping[str, Any] | None = None
    records = getattr(outcome, "records", ()) or ()
    if records and isinstance(records[0], Mapping):
        created_record = records[0]
    record_code = (
        created_record.get("code") if created_record is not None else None
    )
    failure_messages = {
        "data_source_missing": "source parent directory does not exist",
        "data_source_not_directory": "source path is not a directory",
        "data_source_changed": "source path changed during directory creation",
        "data_source_unavailable": (
            "source directory could not be created on the route node"
        ),
        "data_source_protected": (
            "source path overlaps a protected credential or control path"
        ),
    }
    if isinstance(record_code, str) and record_code in failure_messages:
        raise DataAccessError(record_code, failure_messages[record_code], 422)
    if created_record is None or created_record.get("created") is not True:
        raise DataAccessError(
            "data_source_changed",
            "source directory creation returned no confirmation",
            422,
        )
    reprobed_canonical, metadata = await probe_source_directory(
        gw,
        target_name,
        requested,
        timeout=timeout,
        access=access,
        create_missing=False,
    )
    if reprobed_canonical != candidate:
        raise DataAccessError(
            "data_source_changed",
            "source directory path changed during creation",
            422,
        )
    metadata["auto_created_at"] = float(time.time())
    return reprobed_canonical, metadata


async def probe_source_directory(
    gw: Any,
    target_name: str,
    requested_path: str,
    *,
    timeout: float = 15.0,
    access: str | None = None,
    create_missing: bool = False,
    pre_create: Callable[[str, str | None], None] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Verify a directory via the typed DATA_PROBE helper op on the live route.

    When ``access`` is ``"rw"`` the final source directory must report actual
    write access; ``"ro"`` and unspecified callers keep the readable/search
    requirement only.  With ``create_missing=True`` a missing final path is
    created through the typed DATA_CREATE_SOURCE helper op after parent and
    protected-path validation, then verified again with a non-creating probe.
    """
    target = gw.config.targets.get(target_name)
    if target is None:
        raise PolicyError("not_found", "the requested object is not available")
    require_data_capable_target(gw, target)
    try:
        requested = normalize_native_path(
            requested_path, allow_root=False, bind_safe=True
        )
    except DataPathError as exc:
        raise DataAccessError(exc.code, exc.message, 422) from None
    runtime = gw.runtimes.get(target_name)
    if runtime is None or not gw._target_connected_live(target, runtime):
        factor = " --2fa" if getattr(target, "interactive_auth", False) else ""
        raise DataAccessError(
            "route_required",
            f"target {target_name!r}: data source verification requires an "
            f"already-open route; run 'target-open {target_name}{factor}' first",
            409,
        )
    # Protected/syntax validation before any remote call.  Symbolic host-home
    # resolution completes after the probe reports the route account home.
    _validate_protected_source_static(
        gw, target, requested, original=requested
    )
    transport = gw._slurm_transport()
    probe = getattr(transport, "data_probe", None)
    if not callable(probe):
        raise DataAccessError(
            "data_capability_missing",
            "target helper does not support data source verification",
            409,
        )
    request = DataProbeRequest(
        request_id="probe-" + uuid.uuid4().hex,
        target_path=requested,
    )
    try:
        outcome = await _outcome_value(
            probe(target, request, timeout=timeout)
        )
    except Exception as exc:  # noqa: BLE001 - never leak raw transport text
        raise DataAccessError(
            "data_source_unavailable",
            f"data source verification failed ({type(exc).__name__})",
            422,
            transient=True,
        ) from None
    status = str(getattr(outcome, "status", "") or "")
    code = str(getattr(outcome, "code", "") or "")
    if status != "ok":
        if code == "data_capability_missing":
            raise DataAccessError(
                "data_capability_missing",
                "target helper does not support data source verification",
                409,
            )
        if status in ("unsupported",) and code in (
            "unsupported_capability",
            "unsupported_operation",
        ):
            raise DataAccessError(
                "data_capability_missing",
                "target helper does not support data source verification",
                409,
            )
        raise DataAccessError(
            "data_source_unavailable",
            "data source could not be verified over the route",
            422,
            transient=True,
        )
    records = getattr(outcome, "records", ()) or ()
    if not records or not isinstance(records[0], Mapping):
        raise DataAccessError(
            "data_source_unavailable",
            "data source verification returned no result",
            422,
            transient=True,
        )
    record = records[0]
    record_code = record.get("code")
    if record_code in ("data_source_missing", "data_source_not_directory"):
        if (
            record_code == "data_source_missing"
            and create_missing
            and record.get("exists") is not True
            and record.get("is_symlink") is not True
        ):
            try:
                return await _create_missing_source_directory(
                    gw,
                    target,
                    target_name,
                    requested,
                    timeout=timeout,
                    access=access,
                    record=record,
                    pre_create=pre_create,
                )
            except DataAccessError as exc:
                exc.creation_attempted = True
                raise
        message = (
            "source directory does not exist"
            if record_code == "data_source_missing"
            else "source path is not a directory"
        )
        raise DataAccessError(str(record_code), message, 422)
    if record_code == "data_source_unavailable":
        raise DataAccessError(
            "data_source_unavailable",
            "data source is not accessible on the route node",
            422,
        )
    if record.get("exists") is not True:
        raise DataAccessError(
            "data_source_missing", "source directory does not exist", 422
        )
    if record.get("is_directory") is not True:
        raise DataAccessError(
            "data_source_not_directory",
            "source path is not a directory",
            422,
        )
    if record.get("readable") is not True:
        raise DataAccessError(
            "data_source_unavailable",
            "source directory is not readable by the remote account",
            422,
        )
    if access == "rw" and record.get("writable") is not True:
        raise DataAccessError(
            "data_source_unavailable",
            "source directory is not writable by the remote account for rw access",
            422,
        )
    if record.get("parent_chain_trusted") is not True:
        raise DataAccessError(
            "data_source_unavailable",
            "source ancestor path is not trusted",
            422,
        )
    if record.get("nested_mounts") is True:
        raise DataAccessError(
            "data_source_unavailable",
            "source directory contains nested mountpoints",
            422,
        )
    canonical_raw = record.get("canonical_path")
    if not isinstance(canonical_raw, str) or not canonical_raw:
        raise DataAccessError(
            "data_source_changed",
            "source canonical path could not be resolved",
            422,
        )
    route_account_home = _remember_account_home(
        gw, target, record.get("account_home")
    )
    canonical = validate_protected_source(
        gw,
        target,
        canonical_raw,
        original=requested,
        account_home=route_account_home,
    )
    metadata: dict[str, Any] = {
        "requested_path": requested,
        "canonical_path": canonical,
        "is_symlink": bool(record.get("is_symlink")),
        "parent_chain_trusted": True,
        "nested_mounts": False,
        "verified_on_route": True,
        "verified_at": float(time.time()),
    }
    if route_account_home is not None:
        metadata["route_account_home"] = route_account_home
    for key in ("uid", "gid", "mode"):
        value = record.get(key)
        if isinstance(value, (str, int)) and not isinstance(value, bool):
            metadata[key] = value
    return canonical, metadata


DATA_AUTHORIZATION_ERROR_CODES = frozenset(
    {
        "data_grant_revoked",
        "shared_data_access_conflict",
        "data_access_denied",
        "data_not_found",
    }
)
DATA_REQUEST_PROBE_BUDGET_SECONDS = 3.0
DATA_REQUEST_PROBE_ITEM_TIMEOUT_SECONDS = 2.0
DATA_REQUEST_PROBE_CONCURRENCY = 8


def availability_from_metadata(metadata: Mapping[str, Any] | None) -> str:
    if isinstance(metadata, Mapping):
        availability = metadata.get("availability")
        if availability in ("missing", "stale"):
            return availability
        if metadata.get("verified_on_route") is True:
            return "verified_on_route"
    return "unchecked"


def _not_probed_outcome(
    metadata: Mapping[str, Any] | None, code: str
) -> dict[str, Any]:
    merged = dict(metadata) if isinstance(metadata, Mapping) else {}
    return {
        "canonical": None,
        "metadata": merged,
        "created": False,
        "availability": availability_from_metadata(merged),
        "availability_code": code,
        "creation_attempted": False,
        "error": DataAccessError(
            code,
            "data source could not be probed over the route",
            422,
            transient=True,
        ),
    }


async def verify_grant_source(
    gw: Any,
    target_name: str,
    requested_path: str,
    *,
    handle: str | None = None,
    access: str | None = None,
    allow_create: bool = False,
    persist: bool = True,
    actor: str | None = "gateway",
    timeout: float = 15.0,
    job_id: str | None = None,
    pre_create: Callable[[str, str | None], None] | None = None,
) -> dict[str, Any]:
    """Probe one granted source on the live route and classify the outcome.

    Transient/no-route/no-capability failures keep the durable metadata
    untouched and report the previous availability.  Genuine source-state
    failures classify as ``missing`` or ``stale``; ``persist`` controls whether
    durable metadata is updated (GET listings pass ``False``).  Missing sources
    are created only when ``allow_create`` is set and access is ``rw``.
    """
    started = float(time.time())
    create_missing = bool(allow_create) and access == "rw"
    service = None
    snapshot: dict[str, Any] = {}
    if handle and hasattr(gw, "_data_access"):
        try:
            service = gw._data_access()
            snapshot = dict(service.resource_source_metadata(handle) or {})
        except Exception:  # noqa: BLE001 - probe still reports availability
            service = None
            snapshot = {}
    try:
        canonical, metadata = await probe_source_directory(
            gw,
            target_name,
            requested_path,
            timeout=timeout,
            access=access,
            create_missing=create_missing,
            pre_create=pre_create,
        )
    except DataAccessError as exc:
        creation_attempted = bool(getattr(exc, "creation_attempted", False))
        if creation_attempted:
            audit_data_event(
                operation="data-source-create",
                actor=actor,
                target=target_name,
                outcome="failed",
                code=exc.code,
                handle=handle,
                native_path=requested_path,
                job_id=job_id,
                creation_attempted=True,
            )
        if (
            exc.code in ("route_required", "data_capability_missing")
            or exc.transient
            or exc.code in DATA_AUTHORIZATION_ERROR_CODES
        ):
            # Authorization denial and transient/no-route failures are not
            # source-state evidence; keep durable metadata untouched.
            merged = dict(snapshot)
            return {
                "canonical": None,
                "metadata": merged,
                "created": False,
                "availability": availability_from_metadata(merged),
                "availability_code": exc.code,
                "creation_attempted": creation_attempted,
                "error": exc,
            }
        state = "missing" if exc.code == "data_source_missing" else "stale"
        merged = dict(snapshot)
        if persist and handle and service is not None:
            try:
                merged = (
                    service.update_resource_probe(
                        handle, state=state, code=exc.code
                    )
                    or merged
                )
            except Exception:  # noqa: BLE001 - availability never masks error
                pass
        else:
            merged["availability"] = state
            merged["availability_code"] = exc.code
        return {
            "canonical": None,
            "metadata": merged,
            "created": False,
            "availability": state,
            "availability_code": exc.code,
            "creation_attempted": creation_attempted,
            "error": exc,
        }
    auto_created_at = metadata.get("auto_created_at")
    created = (
        isinstance(auto_created_at, (int, float))
        and not isinstance(auto_created_at, bool)
        and float(auto_created_at) >= started
    )
    probe_metadata = dict(metadata)
    merged = dict(metadata)
    if (
        snapshot.get("auto_created_at") is not None
        and "auto_created_at" not in merged
    ):
        merged["auto_created_at"] = snapshot.get("auto_created_at")
    if not persist and snapshot.get("verified_at") is not None:
        # Read response probes do not rewrite durable verification evidence;
        # report the last persisted verified_at consistently across responses.
        merged["verified_at"] = snapshot.get("verified_at")
    if persist and handle and service is not None:
        try:
            merged = (
                service.update_resource_probe(
                    handle, state="verified", metadata=metadata
                )
                or merged
            )
        except Exception:  # noqa: BLE001 - probe result still returned
            pass
    if created:
        audit_data_event(
            operation="data-source-create",
            actor=actor,
            target=target_name,
            outcome="success",
            code="data_source_created",
            handle=handle,
            native_path=canonical,
            job_id=job_id,
            created=True,
        )
    return {
        "canonical": canonical,
        "metadata": merged,
        "probe_metadata": probe_metadata,
        "created": created,
        "availability": "verified_on_route",
        "availability_code": None,
        "creation_attempted": False,
        "error": None,
    }


async def probe_grant_sources_for_response(
    gw: Any,
    target_name: str,
    requests: Sequence[Mapping[str, Any]],
    *,
    actor: str | None = None,
    budget_seconds: float | None = None,
    item_timeout: float | None = None,
    concurrency: int | None = None,
) -> dict[str, dict[str, Any]]:
    """Probe a bounded batch of granted sources for a read response.

    Probes run with bounded concurrency and an overall deadline, deduplicated
    by key, and never mutate durable metadata.
    """
    budget = float(
        DATA_REQUEST_PROBE_BUDGET_SECONDS
        if budget_seconds is None
        else budget_seconds
    )
    per_item = float(
        DATA_REQUEST_PROBE_ITEM_TIMEOUT_SECONDS
        if item_timeout is None
        else item_timeout
    )
    limit = max(
        1,
        int(
            DATA_REQUEST_PROBE_CONCURRENCY
            if concurrency is None
            else concurrency
        ),
    )
    unique: dict[str, Mapping[str, Any]] = {}
    for request in requests:
        key = str(request.get("key", request.get("handle", "")))
        if not key:
            continue
        unique.setdefault(key, request)
    if not unique:
        return {}
    snapshots: dict[str, dict[str, Any]] = {}
    handles = sorted(
        {
            str(request.get("handle"))
            for request in unique.values()
            if isinstance(request.get("handle"), str)
        }
    )
    if handles and hasattr(gw, "_data_access"):
        try:
            snapshots = gw._data_access().resource_source_metadata_many(
                handles
            )
        except Exception:  # noqa: BLE001 - fallback metadata is optional
            snapshots = {}
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.05, budget)
    semaphore = asyncio.Semaphore(limit)

    def fallback(key: str, code: str) -> tuple[str, dict[str, Any]]:
        request = unique[key]
        handle = request.get("handle")
        metadata = (
            snapshots.get(str(handle))
            if isinstance(handle, str)
            else None
        )
        return key, _not_probed_outcome(metadata, code)

    async def probe_one(key: str) -> tuple[str, dict[str, Any]]:
        request = unique[key]
        async with semaphore:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return fallback(key, "data_source_unavailable")
            timeout = max(0.05, min(per_item, remaining))
            native_path = request.get("native_path")
            access = request.get("access")
            handle = request.get("handle")
            if not isinstance(native_path, str) or access not in ("ro", "rw"):
                return fallback(key, "data_source_invalid")
            try:
                outcome = await asyncio.wait_for(
                    verify_grant_source(
                        gw,
                        target_name,
                        native_path,
                        handle=handle if isinstance(handle, str) else None,
                        access=access,
                        allow_create=False,
                        persist=False,
                        actor=actor,
                        timeout=timeout,
                    ),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                return fallback(key, "data_source_unavailable")
            except Exception:  # noqa: BLE001 - bounded response never fails
                return fallback(key, "data_source_unavailable")
            return key, outcome

    tasks = {
        asyncio.create_task(probe_one(key)): key
        for key in unique
    }
    results: dict[str, dict[str, Any]] = {}
    try:
        done, _pending = await asyncio.wait(
            tasks, timeout=max(0.05, deadline - loop.time())
        )
    finally:
        for task in list(tasks):
            if not task.done():
                task.cancel()
    for task, key in tasks.items():
        if task in done and not task.cancelled():
            try:
                result_key, outcome = task.result()
            except Exception:  # noqa: BLE001
                result_key = key
                _, outcome = fallback(key, "data_source_unavailable")
            results[result_key] = outcome
        else:
            _, results[key] = fallback(key, "data_source_unavailable")
    if tasks:
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        except Exception:  # noqa: BLE001
            pass
    return results


def _plan_mount_entries(plan: Any) -> list[dict[str, Any]]:
    raw_mounts = getattr(plan, "mounts", None)
    if raw_mounts is None:
        raw_mounts = getattr(plan, "data_mounts", ())
    entries: list[dict[str, Any]] = []
    for spec in raw_mounts or ():
        getter = (
            spec.get
            if isinstance(spec, Mapping)
            else lambda key, _item=spec: getattr(_item, key, None)
        )
        native_path = getter("native_path")
        access = getter("access")
        handle = getter("handle")
        if not isinstance(native_path, str) or access not in ("ro", "rw"):
            raise DataAccessError(
                "data_source_invalid", "invalid data mount selection", 422
            )
        entries.append(
            {
                "handle": handle if isinstance(handle, str) else None,
                "native_path": native_path,
                "access": access,
                "grant_id": getter("grant_id"),
                "mount_path": getter("mount_path"),
                "resource_revision": getter("resource_revision"),
                "grant_revision": getter("grant_revision"),
            }
        )
    return entries


def _recheck_live_creation_authorization(
    gw: Any,
    target_name: str,
    plan: Any,
    *,
    actor: str | None,
) -> None:
    """Recheck current grants/audience immediately before auto-creation."""
    handles = tuple(
        str(handle) for handle in (getattr(plan, "data_handles", ()) or ())
    )
    if not handles:
        return
    if not isinstance(actor, str) or not actor:
        raise DataAccessError(
            "data_access_denied",
            "data creation requires an active client identity",
            403,
        )
    shared = getattr(plan, "kind", None) == "shared" or bool(
        getattr(plan, "shared", False)
    )
    frozen_audience = tuple(
        str(item) for item in (getattr(plan, "data_audience", ()) or ())
    )
    audience = frozen_audience
    if shared:
        queue = getattr(plan, "queue", None)
        environment = getattr(plan, "environment", None)
        if (
            not isinstance(queue, str)
            or not queue
            or not isinstance(environment, str)
            or not environment
        ):
            raise DataAccessError(
                "shared_data_access_conflict",
                "shared job data audience cannot be determined",
                409,
            )
        try:
            live_audience = tuple(
                sorted(
                    set(
                        str(item)
                        for item in shared_data_audience(
                            gw._policy_snapshot(),
                            target_name,
                            queue,
                            environment,
                        )
                    )
                )
            )
        except Exception:  # noqa: BLE001 - fail closed
            raise DataAccessError(
                "shared_data_access_conflict",
                "shared job data audience is unavailable",
                409,
            ) from None
        if live_audience != frozen_audience:
            raise DataAccessError(
                "shared_data_access_conflict",
                "shared data audience changed before source creation",
                409,
            )
        audience = live_audience
    service = gw._data_access()
    fresh = service.authorize_job_selection(
        client=actor,
        target=target_name,
        handles=handles,
        shared=shared,
        audience=audience,
    )
    if shared:
        evidence_map = getattr(gw, "_data_evidence_by_digest", None)
        plan_digest = getattr(plan, "data_plan_digest", None)
        frozen_evidence_raw: Sequence[Any] = ()
        if isinstance(evidence_map, dict) and isinstance(plan_digest, str):
            frozen_evidence_raw = evidence_map.get(plan_digest) or ()

        def _evidence_key(item: object) -> tuple[object, ...]:
            getter = (
                item.get
                if isinstance(item, Mapping)
                else lambda key, _item=item: getattr(_item, key, None)
            )
            return (
                getter("handle"),
                getter("client"),
                getter("grant_id"),
                getter("grant_revision"),
                getter("access"),
                getter("resource_revision"),
            )

        frozen_evidence = sorted(
            _evidence_key(item) for item in frozen_evidence_raw
        )
        fresh_evidence = sorted(
            _evidence_key(item) for item in fresh.audience_grants
        )
        if fresh_evidence != frozen_evidence:
            raise DataAccessError(
                "shared_data_access_conflict",
                "shared data grant evidence changed before source creation",
                409,
            )
    frozen_by_handle = {
        entry["handle"]: entry
        for entry in _plan_mount_entries(plan)
        if entry["handle"]
    }
    if tuple(fresh.handles) != handles:
        raise DataAccessError(
            "shared_data_access_conflict"
            if shared
            else "data_access_denied",
            "live data selection changed before source creation",
            409,
        )
    for spec in fresh.mounts:
        frozen = frozen_by_handle.get(spec.handle)
        if frozen is None:
            raise DataAccessError(
                "shared_data_access_conflict"
                if shared
                else "data_access_denied",
                "live data selection changed before source creation",
                409,
            )
        for field in (
            "grant_id",
            "native_path",
            "mount_path",
            "access",
            "resource_revision",
            "grant_revision",
        ):
            if getattr(spec, field) != frozen.get(field):
                code = (
                    "shared_data_access_conflict"
                    if shared
                    else (
                        "data_grant_revoked"
                        if field == "grant_id"
                        else "data_access_denied"
                    )
                )
                raise DataAccessError(
                    code,
                    "live data grant or audience changed before source creation",
                    409,
                )


async def prepare_job_source_mounts(
    gw: Any,
    target_name: str,
    plan: Any,
    *,
    actor: str | None,
    job_id: str | None = None,
    timeout: float = 15.0,
) -> list[dict[str, Any]]:
    """Verify granted sources before submit; auto-create missing rw sources."""
    entries = _plan_mount_entries(plan)
    results: list[dict[str, Any] | None] = [None] * len(entries)
    missing_rw: list[int] = []
    service = (
        gw._data_access() if entries and hasattr(gw, "_data_access") else None
    )
    for index, entry in enumerate(entries):
        access = entry["access"]
        handle = entry["handle"]
        if access == "rw":
            outcome = await verify_grant_source(
                gw,
                target_name,
                entry["native_path"],
                handle=handle,
                access=access,
                allow_create=False,
                persist=False,
                actor=actor,
                timeout=timeout,
                job_id=job_id,
            )
            error = outcome.get("error")
            if error is None:
                probe_metadata = outcome.get("probe_metadata")
                if (
                    service is not None
                    and handle
                    and isinstance(probe_metadata, dict)
                ):
                    try:
                        merged = service.update_resource_probe(
                            handle,
                            state="verified",
                            metadata=probe_metadata,
                        )
                        if isinstance(merged, dict):
                            outcome = {**outcome, "metadata": merged}
                    except Exception:  # noqa: BLE001 - evidence best effort
                        pass
                results[index] = outcome
                continue
            results[index] = outcome
            if error.code == "data_source_missing":
                missing_rw.append(index)
                continue
            if (
                error.code == "data_source_protected"
                and not outcome.get("creation_attempted")
            ):
                continue
            raise error
        outcome = await verify_grant_source(
            gw,
            target_name,
            entry["native_path"],
            handle=handle,
            access=access,
            allow_create=False,
            persist=True,
            actor=actor,
            timeout=timeout,
            job_id=job_id,
        )
        results[index] = outcome
        error = outcome.get("error")
        if error is None:
            continue
        if (
            error.code == "data_source_protected"
            and not outcome.get("creation_attempted")
        ):
            continue
        if error.code == "data_source_missing":
            continue
        raise error
    if missing_rw:
        _recheck_live_creation_authorization(
            gw, target_name, plan, actor=actor
        )

        def recheck_before_create(
            _candidate: str, _account_home: str | None
        ) -> None:
            _recheck_live_creation_authorization(
                gw, target_name, plan, actor=actor
            )

        for index in missing_rw:
            entry = entries[index]
            outcome = await verify_grant_source(
                gw,
                target_name,
                entry["native_path"],
                handle=entry["handle"],
                access=entry["access"],
                allow_create=True,
                persist=True,
                actor=actor,
                timeout=timeout,
                job_id=job_id,
                pre_create=recheck_before_create,
            )
            results[index] = outcome
            error = outcome.get("error")
            if error is not None:
                raise error
    return [result for result in results if result is not None]


def suggest_mount_conflict(error: DataAccessError, destination: str) -> DataAccessError:
    if error.code != "mount_path_conflict":
        return error
    if "such as" in error.message:
        return error
    try:
        suggestion = suggest_destination(destination)
    except Exception:  # noqa: BLE001
        return error
    return DataAccessError(
        "mount_path_conflict",
        f"{error.message}; choose a different destination such as {suggestion}",
        409,
    )


# ---------------------------------------------------------------------------
# Job metadata projection + shared access guards
# ---------------------------------------------------------------------------


def _mount_availability(record: Any) -> str:
    return (
        "verified_at_start"
        if getattr(record, "data_activated_at", None) is not None
        else "unchecked"
    )


def _evidence_field(item: object, name: str) -> object:
    if isinstance(item, Mapping):
        return item.get(name)
    return getattr(item, name, None)


def shared_caller_grant(
    gw: Any,
    target: str,
    audience_grants: Sequence[object],
    handle: str,
    client_id: str,
) -> tuple[str, int | None] | None:
    """Return (grant_id, grant_revision) for one shared caller/resource."""
    for item in audience_grants or ():
        if (
            _evidence_field(item, "handle") == handle
            and _evidence_field(item, "client") == client_id
        ):
            grant_id = _evidence_field(item, "grant_id")
            if isinstance(grant_id, str) and grant_id:
                revision = _evidence_field(item, "grant_revision")
                return (
                    grant_id,
                    revision if isinstance(revision, int) else None,
                )
    try:
        service = gw._data_access()
        listed = service.list_resources(
            client=client_id,
            target=target,
            limit=200,
        )
        for item in listed.get("items", ()):
            if item.get("handle") == handle:
                grant_id = item.get("grant_id")
                revision = item.get("grant_revision")
                if isinstance(grant_id, str) and grant_id:
                    return (
                        grant_id,
                        revision if isinstance(revision, int) else None,
                    )
    except Exception:  # noqa: BLE001 - projection never opens authorization
        pass
    return None


def project_preview_data_mounts(
    gw: Any,
    plan: Any,
    client: Any,
    audience_grants: Sequence[object],
) -> list[dict[str, Any]]:
    """Caller-appropriate preview data_mounts (never another grant ID)."""
    handles = tuple(getattr(plan, "data_handles", ()) or ())
    if not handles:
        return []
    shared = bool(getattr(plan, "shared", False))
    mounts: list[dict[str, Any]] = []
    for item in getattr(plan, "data_mounts", ()) or ():
        handle = _evidence_field(item, "handle")
        grant_id = _evidence_field(item, "grant_id")
        grant_revision = _evidence_field(item, "grant_revision")
        if (
            shared
            and client is not None
            and not getattr(client, "is_admin", False)
        ):
            caller = shared_caller_grant(
                gw,
                getattr(plan, "target", ""),
                audience_grants,
                str(handle),
                client.client_id,
            )
            if caller is None:
                raise DataAccessError(
                    "shared_data_access_conflict",
                    "shared caller grant evidence is unavailable",
                    409,
                )
            grant_id, caller_revision = caller
            if caller_revision is not None:
                grant_revision = caller_revision
        mounts.append(
            {
                "handle": handle,
                "grant_id": grant_id,
                "native_path": _evidence_field(item, "native_path"),
                "mount_path": _evidence_field(item, "mount_path"),
                "access": _evidence_field(item, "access"),
                "resource_revision": _evidence_field(
                    item, "resource_revision"
                ),
                "grant_revision": grant_revision,
                "availability": "unchecked",
            }
        )
    return mounts


def job_data_fields(
    gw: Any,
    record: Any,
    client: Any = None,
    *,
    admin_diagnostic: bool = False,
) -> dict[str, Any] | None:
    """Bounded data_handles/data_mounts projection for job responses."""
    handles = tuple(getattr(record, "data_handles", ()) or ())
    if not handles:
        return None
    availability = _mount_availability(record)
    mounts: list[dict[str, Any]] = []
    for item in getattr(record, "data_mounts", ()) or ():
        if not isinstance(item, Mapping):
            continue
        handle = item.get("handle")
        grant_id = item.get("grant_id")
        grant_revision = item.get("grant_revision")
        if (
            getattr(record, "kind", None) == "shared"
            and client is not None
            and not getattr(client, "is_admin", False)
        ):
            caller = shared_caller_grant(
                gw,
                record.target,
                getattr(record, "data_audience_grants", ()) or (),
                str(handle),
                client.client_id,
            )
            if caller is None:
                # Never project another client's grant identity; an eligible
                # caller always has frozen evidence or a live active grant.
                continue
            grant_id, caller_revision = caller
            if caller_revision is not None:
                grant_revision = caller_revision
        mounts.append(
            {
                "handle": handle,
                "grant_id": grant_id,
                "native_path": item.get("native_path"),
                "mount_path": item.get("mount_path"),
                "access": item.get("access"),
                "resource_revision": item.get("resource_revision"),
                "grant_revision": grant_revision,
                "availability": availability,
            }
        )
    result: dict[str, Any] = {
        "data_handles": list(handles),
        "data_mounts": mounts,
    }
    if admin_diagnostic:
        result["data_audience"] = list(
            getattr(record, "data_audience", ()) or ()
        )
        result["data_audience_grants"] = [
            dict(item)
            for item in getattr(record, "data_audience_grants", ()) or ()
        ]
        result["data_plan_digest"] = getattr(record, "data_plan_digest", None)
    return result


def reconstruct_record_plan(record: Any) -> DataMountPlan:
    try:
        plan = jobcore.data_plan_from_record(record)
    except Exception as exc:  # noqa: BLE001 - fail closed on corrupt record
        raise DataAccessError(
            "state_corrupt", "persisted data plan is invalid", 503
        ) from exc
    if plan is None:
        raise DataAccessError(
            "state_corrupt", "persisted data plan is missing", 503
        )
    return plan


def current_shared_audience(gw: Any, record: Any) -> tuple[str, ...]:
    if (
        not isinstance(getattr(record, "queue", None), str)
        or not getattr(record, "queue", None)
        or not isinstance(getattr(record, "environment", None), str)
        or not getattr(record, "environment", None)
    ):
        raise DataAccessError(
            "shared_data_access_conflict",
            "shared job data audience cannot be determined",
            409,
        )
    try:
        snapshot = gw._policy_snapshot()
        return shared_data_audience(
            snapshot,
            record.target,
            record.queue,
            record.environment,
        )
    except Exception as exc:  # noqa: BLE001 - fail closed
        raise DataAccessError(
            "shared_data_access_conflict",
            "shared job data audience is unavailable",
            409,
        ) from exc


def check_shared_data_access(
    gw: Any,
    client: Any,
    record: Any,
    *,
    explicit_job_id: bool = False,
    require_attach: bool = False,
    attach: bool = False,
) -> None:
    """Enforce section-8 data eligibility on every shared-job access path."""
    if getattr(record, "kind", None) != "shared":
        return
    handles = tuple(getattr(record, "data_handles", ()) or ())
    if not handles:
        return
    if client is None:
        raise DataAccessError(
            "shared_data_access_conflict",
            "shared data access is not permitted",
            409,
        )
    if getattr(client, "is_admin", False):
        return
    audience = current_shared_audience(gw, record)
    if client.client_id not in audience:
        raise DataAccessError(
            "shared_data_access_conflict",
            "shared data access is not permitted for this client",
            409,
        )
    plan = reconstruct_record_plan(record)
    try:
        allowed, reason = gw._data_access().recheck_plan_for_activation(
            plan=plan,
            client=client.client_id,
            target=record.target,
            shared=True,
            audience=audience,
        )
    except DataAccessError:
        allowed, reason = False, "shared_data_access_conflict"
    if not allowed:
        raise DataAccessError(
            "shared_data_access_conflict",
            "shared job data grants or audience changed; access is no longer permitted",
            409,
        )
    if require_attach and not jobcore.shared_client_attached(
        record, client.client_id
    ):
        raise DataAccessError(
            "shared_data_access_conflict",
            "shared data access requires an explicit selection or prior attach",
            409,
        )
    if attach:
        record_shared_attach(gw, record.job_id, client.client_id)


def check_shared_visibility(gw: Any, client: Any, record: Any) -> bool:
    if getattr(record, "kind", None) != "shared" or not tuple(
        getattr(record, "data_handles", ()) or ()
    ):
        return True
    if client is None:
        return False
    if getattr(client, "is_admin", False):
        return True
    try:
        check_shared_data_access(gw, client, record)
    except DataAccessError:
        return False
    return True


def record_shared_attach(gw: Any, job_id: str, client_id: str) -> Any:
    manager = gw._ensure_jobs()
    store = manager.store
    try:
        update = store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=lambda current: (
                None
                if jobcore.shared_client_attached(current, client_id)
                else jobcore.record_shared_attach(current, client_id)
            ),
            now=time.time(),
        )
        return update.record
    except Exception:  # noqa: BLE001 - best effort durable attach ledger
        try:
            return store.load_record(job_id)
        except Exception:  # noqa: BLE001
            return None


def check_shared_reuse_data(gw: Any, client: Any, record: Any) -> None:
    """Reject reuse when current data grants/audience conflict with frozen plan."""
    handles = tuple(getattr(record, "data_handles", ()) or ())
    if getattr(record, "kind", None) != "shared" or not handles:
        return
    try:
        audience = current_shared_audience(gw, record)
        if not getattr(client, "is_admin", False):
            if client.client_id not in audience:
                raise DataAccessError(
                    "data_audience_changed", "audience changed", 409
                )
        plan = reconstruct_record_plan(record)
        if tuple(getattr(plan, "audience", ()) or ()) != tuple(audience):
            raise DataAccessError(
                "data_audience_changed", "audience changed", 409
            )
        allowed, reason = gw._data_access().recheck_plan_for_activation(
            plan=plan,
            client=client.client_id,
            target=record.target,
            shared=True,
            audience=audience,
        )
        if not allowed:
            raise DataAccessError(
                reason or "shared_data_access_conflict",
                "shared job data profile conflicts with current grants or audience",
                409,
            )
    except DataAccessError as exc:
        conflict = PolicyError(
            "shared_profile_conflict",
            "shared job data selection or audience conflicts with the active "
            "shared job; only an operator may replace it",
        )
        conflict.reason = (
            "data_audience_changed"
            if exc.code == "data_audience_changed"
            else "data_access_conflict"
        )
        raise conflict from None


def submit_data_mounts_payload(plan: Any, record: Any) -> dict[str, Any] | None:
    handles = tuple(
        getattr(plan, "data_handles", ())
        or getattr(record, "data_handles", ())
        or getattr(plan, "handles", ())
        or ()
    )
    if not handles:
        return None
    plan_digest = (
        getattr(plan, "data_plan_digest", None)
        or getattr(record, "data_plan_digest", None)
        or getattr(plan, "digest", None)
    )
    shared = bool(getattr(plan, "shared", False))
    mounts: list[dict[str, Any]] = []
    source_mounts = getattr(record, "data_mounts", ()) or ()
    if not source_mounts:
        source_mounts = (
            getattr(plan, "data_mounts", ())
            or getattr(plan, "mounts", ())
            or ()
        )
    for item in source_mounts:
        getter = (
            item.get
            if isinstance(item, Mapping)
            else lambda key, _item=item: getattr(_item, key, None)
        )
        mounts.append(
            {
                "handle": getter("handle"),
                "grant_id": getter("grant_id"),
                "native_path": getter("native_path"),
                "mount_path": getter("mount_path"),
                "access": getter("access"),
                "resource_revision": getter("resource_revision"),
                "grant_revision": getter("grant_revision"),
            }
        )
    mounts.sort(key=lambda item: str(item["handle"]))
    canonical_handles = (
        tuple(str(item["handle"]) for item in mounts)
        if mounts
        else tuple(sorted(str(handle) for handle in handles))
    )
    if shared:
        audience_source = (
            getattr(plan, "data_audience", ())
            or getattr(record, "data_audience", ())
            or getattr(plan, "audience", ())
            or ()
        )
        audience = sorted(
            {str(entry) for entry in audience_source if isinstance(entry, str) and entry}
        )
    else:
        audience = []
    return {
        "plan_digest": plan_digest,
        "shared": shared,
        "handles": list(canonical_handles),
        "audience": audience,
        "mounts": mounts,
    }


def other_binds_for_plan(
    gw: Any,
    target: Any,
    plan: Any,
    *,
    account_home: str | None = None,
) -> list[tuple[str, str]]:
    """Real container bind sources that must not contradict selected data modes."""
    host_homes, unresolved_symbolic = _resolved_host_homes(
        gw, target, account_home=account_home
    )
    if unresolved_symbolic:
        raise DataAccessError(
            "data_source_protected",
            "cannot resolve symbolic container.host_home for bind overlap "
            "checks",
            422,
        )
    binds: list[tuple[str, str]] = [
        (host_home, "rw") for host_home in host_homes
    ]
    principal = getattr(plan, "principal", None)
    kind = getattr(plan, "kind", None)
    queue = getattr(plan, "queue", None)
    environment = getattr(plan, "environment", None)
    if (
        isinstance(queue, str)
        and isinstance(environment, str)
        and target.container is not None
    ):
        try:
            from .bundle import environment_deployment_layout

            layout = environment_deployment_layout(
                target,
                queue,
                environment,
                principal=principal,
                kind=kind or "private",
            )
            home = (
                layout.shared_home
                if kind == "shared"
                else layout.private_home
            )
            if isinstance(home, str) and home:
                binds.append((home, "rw"))
        except (DeploymentLayoutError, ConfigError, ValueError):
            pass
    workspace_scope = getattr(plan, "workspace_scope", None)
    workspace_mode = getattr(plan, "workspace_mode", None)
    try:
        if workspace_scope in ("private", "shared") and isinstance(
            principal, str
        ):
            from .slurm_policy import workspace_dir_for_principal

            workspace = workspace_dir_for_principal(
                target, principal, workspace_scope
            )
            binds.append((workspace, workspace_mode or "rw"))
        elif kind == "shared" and isinstance(principal, str):
            from .slurm_policy import workspace_dir_for_principal

            workspace = workspace_dir_for_principal(
                target, principal, "shared"
            )
            binds.append((workspace, "rw"))
    except Exception:  # noqa: BLE001 - layout validation handled elsewhere
        pass
    return binds


def other_binds_for_target_approval(
    gw: Any,
    target: Any,
    *,
    account_home: str | None = None,
) -> list[tuple[str, str]]:
    """Real approval-time home/workspace binds for overlap checks.

    The container binds its effective host home root read-write (the configured
    ``container.host_home`` or the resolved target home tree) and the target
    workspace root read-write.  A read-only data grant overlapping any of those
    sources is contradictory and must be rejected before approval.
    """
    host_homes, unresolved_symbolic = _resolved_host_homes(
        gw, target, account_home=account_home
    )
    if unresolved_symbolic:
        raise DataAccessError(
            "data_source_protected",
            "cannot resolve symbolic container.host_home for bind overlap "
            "checks",
            422,
        )
    binds: list[tuple[str, str]] = []
    seen: set[str] = set()

    def _add(path: object) -> None:
        if not isinstance(path, str) or not path.startswith("/"):
            return
        try:
            normalized = normalize_native_path(
                path, allow_root=False, bind_safe=True
            )
        except DataPathError:
            return
        if normalized in seen:
            return
        seen.add(normalized)
        binds.append((normalized, "rw"))

    for host_home in host_homes:
        _add(host_home)
    container = getattr(target, "container", None)
    storage_root = (
        getattr(container, "storage_root", None)
        if container is not None
        else None
    )
    home_base = getattr(target, "home_base", None)
    if not isinstance(home_base, str) or not home_base:
        if isinstance(storage_root, str) and storage_root not in ("", "/"):
            home_base = storage_root.rstrip("/") + "-homes"
        else:
            home_base = None
    if isinstance(home_base, str) and home_base.startswith("/"):
        base = home_base.rstrip("/") or "/"
        if base == "/":
            target_home_root = "/" + str(target.name)
        else:
            target_home_root = base + "/" + str(target.name)
        _add(target_home_root + "/workspaces")
        _add(target_home_root)
    return binds


# ---------------------------------------------------------------------------
# Revocation effects
# ---------------------------------------------------------------------------


def _job_uses_grant(record: Any, grant: Any) -> bool:
    if not tuple(getattr(record, "data_handles", ()) or ()):
        return False
    if record.state == jobcore.TERMINAL:
        return False
    mounts = [
        item
        for item in getattr(record, "data_mounts", ()) or ()
        if isinstance(item, Mapping)
    ]
    if not mounts:
        return False
    if record.kind == "private":
        if record.owner_client_id != grant.client:
            return False
        return any(
            item.get("grant_id") == grant.grant_id for item in mounts
        )
    mounted = [
        item for item in mounts if item.get("handle") == grant.resource_id
    ]
    if not mounted:
        return False
    return any(
        isinstance(item, Mapping)
        and item.get("handle") == grant.resource_id
        and item.get("client") == grant.client
        and item.get("grant_id") == grant.grant_id
        for item in getattr(record, "data_audience_grants", ()) or ()
    )


def revoked_job_effects(
    gw: Any, grant: Any
) -> tuple[dict[str, list[str]], list[tuple[str, str]]]:
    """Classify affected jobs and collect (job_id, target) shared sessions."""
    affected = {"queued": [], "in_flight": [], "running": []}
    shared_jobs: list[tuple[str, str]] = []
    if gw.job_store is None and gw.jobs is None:
        return affected, shared_jobs
    try:
        records = list(gw.job_store.scan())  # type: ignore[union-attr]
    except Exception:  # noqa: BLE001 - fail closed: do not invent affected jobs
        records = []
    service = None
    try:
        service = gw._data_access()
    except Exception:  # noqa: BLE001
        service = None
    for record in records:
        if not _job_uses_grant(record, grant):
            continue
        activated = getattr(record, "data_activated_at", None) is not None
        if not activated and service is not None:
            try:
                activated = service.activation_authorized(record.job_id)
            except Exception:  # noqa: BLE001
                activated = False
        if not activated:
            affected["queued"].append(record.job_id)
        else:
            readiness = jobcore.job_readiness(record)
            if record.state == jobcore.READY or readiness.authenticated_ready:
                affected["running"].append(record.job_id)
            else:
                affected["in_flight"].append(record.job_id)
        if record.kind == "shared":
            shared_jobs.append((record.job_id, record.target))
    for key in affected:
        affected[key].sort()
    return affected, shared_jobs


async def close_revoked_shared_sessions(
    gw: Any, client_id: str, shared_jobs: Sequence[tuple[str, str]]
) -> int:
    closed = 0
    for job_id, target in shared_jobs:
        try:
            sessions = gw.sessions.list(
                client_id, target, job_id=job_id
            )
        except Exception:  # noqa: BLE001
            continue
        for item in sessions:
            session_id = item.get("session_id")
            if not isinstance(session_id, str):
                continue
            try:
                await gw.sessions.close(
                    session_id,
                    owner=client_id,
                    reason="data grant revoked",
                )
                closed += 1
            except Exception:  # noqa: BLE001 - already closed/race
                continue
    return closed


def audit_extra_for_request(record: Any) -> dict[str, Any]:
    return {
        "request_id": getattr(record, "request_id", None),
        "grant_id": getattr(record, "grant_id", None),
        "resource_id": getattr(record, "resource_id", None),
        "requested_access": getattr(record, "requested_access", None),
        "approved_access": getattr(record, "approved_access", None),
    }


def audit_data_event(
    *,
    operation: str,
    actor: str | None,
    target: str | None = None,
    outcome: str = "success",
    code: str = "",
    http_status: int | None = None,
    **extra: Any,
) -> None:
    payload: dict[str, Any] = {
        # Internal coordinator/activation events are distinct from the
        # token-authenticated HTTP ``slurm_audit`` contract (which always has
        # a token principal and http_status).
        "event": "data_activation_audit",
        "correlation_id": "corr-" + uuid.uuid4().hex,
        "principal": actor,
        "target": target,
        "operation": operation,
        "outcome": outcome,
        "code": code,
    }
    if http_status is not None:
        payload["http_status"] = int(http_status)
    for key, value in extra.items():
        if value is None or value == "":
            continue
        payload[key] = value
    log.info(
        "data_activation_audit %s",
        json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str),
    )


__all__ = [
    "DEFAULT_DATA_ACTIVATION_TIMEOUT",
    "audit_data_event",
    "check_shared_data_access",
    "check_shared_reuse_data",
    "check_shared_visibility",
    "client_has_direct_target_access",
    "close_revoked_shared_sessions",
    "current_shared_audience",
    "job_data_fields",
    "other_binds_for_plan",
    "other_binds_for_target_approval",
    "parse_data_handles_field",
    "parse_query_model",
    "DATA_REQUEST_PROBE_BUDGET_SECONDS",
    "availability_from_metadata",
    "prepare_job_source_mounts",
    "probe_grant_sources_for_response",
    "probe_source_directory",
    "project_grant_view",
    "project_preview_data_mounts",
    "project_request_view",
    "project_target_selector",
    "record_shared_attach",
    "reconstruct_record_plan",
    "require_data_admin",
    "require_data_capable_target",
    "resolve_target_selector",
    "revoked_job_effects",
    "submit_data_mounts_payload",
    "shared_caller_grant",
    "suggest_mount_conflict",
    "target_protected_source_paths",
    "validate_destination_for_target",
    "validate_protected_source",
    "verify_grant_source",
]
