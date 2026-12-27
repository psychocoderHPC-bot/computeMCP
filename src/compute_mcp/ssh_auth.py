# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Select local SSH identities without exporting or forwarding agent keys."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import re
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

import asyncssh


class AgentError(RuntimeError):
    """The requested SSH agent cannot supply an authentication identity."""


_ENV_REFERENCE = re.compile(
    r"^\$(?:\{([A-Za-z_][A-Za-z0-9_]*)\}|([A-Za-z_][A-Za-z0-9_]*))(.*)$", re.DOTALL
)


def agent_socket(value: str | None = None) -> str:
    """Resolve an OpenSSH IdentityAgent value, defaulting to SSH_AUTH_SOCK."""
    if value == "none":
        return ""
    if value in (None, "SSH_AUTH_SOCK"):
        return os.environ.get("SSH_AUTH_SOCK", "")
    match = _ENV_REFERENCE.match(value)
    if match:
        name = match.group(1) or match.group(2)
        if name not in os.environ:
            return ""
        value = os.environ[name] + os.path.expandvars(match.group(3))
    else:
        value = os.path.expandvars(value)
    return os.path.expanduser(value)


def public_identity(path: str) -> asyncssh.SSHKey | None:
    """Read a public identity without opening its private half."""
    for candidate in (path + ".pub", path):
        try:
            return asyncssh.read_public_key(Path(candidate).expanduser())
        except (OSError, asyncssh.KeyImportError):
            continue
    return None


class AgentOffer:
    """Offer agent identities one at a time and remember the accepted one.

    AsyncSSH asks for the next key only after the server rejected the previous
    one, so after a login ``accepted`` is the key offered last.  It is None when
    every key was rejected and another method completed the login.
    """

    def __init__(self, keys, fingerprint: str | None = None) -> None:
        # The container authorizes a plain public key, never a certificate.
        keys = [key for key in keys or () if not key.has_cert]
        if fingerprint is not None:
            keys = [key for key in keys if _fingerprint(key.public_data) == fingerprint]
        if not keys:
            wanted = f" matching client_key_sha256 {fingerprint}" if fingerprint else ""
            raise AgentError(
                f"SSH agent has no public key identity{wanted}; "
                "load or unlock the required key in this agent"
            )
        self._keys = iter(keys)
        self.accepted: asyncssh.SSHKeyPair | None = None

    def next_key(self) -> asyncssh.SSHKeyPair | None:
        self.accepted = next(self._keys, None)
        return self.accepted


def _fingerprint(public_data: bytes) -> str:
    """OpenSSH SHA256 fingerprint of a public key blob."""
    digest = base64.b64encode(hashlib.sha256(public_data).digest())
    return "SHA256:" + digest.decode().rstrip("=")


def _is_public_only_key(path: str) -> bool:
    """Whether *path* holds a public key file, not a private key."""
    try:
        data = Path(path).expanduser().read_bytes()
    except OSError:
        return False
    if b"PRIVATE KEY" in data:
        return False
    try:
        asyncssh.import_public_key(data)
    except (asyncssh.KeyImportError, ValueError):
        return False
    return True


def _local_identity_files(paths) -> list[str] | None:
    """Drop public-key selectors that asyncssh would try to load as private keys."""
    local = [path for path in paths if not _is_public_only_key(path)]
    return local or None


@asynccontextmanager
async def authentication_keys(
    identity_files: list[str] | tuple[str, ...],
    *,
    agent_path: str | None = None,
    identities_only: bool = False,
    passphrase: str | None = None,
    timeout: float = 10.0,
    interactive: bool = False,
    ambient_agent: bool = True,
):
    """Use legacy key arguments unless an agent is explicitly selected."""
    if agent_path is None:
        paths = [os.path.expanduser(path) for path in identity_files]
        local = _local_identity_files(paths)
        if local:
            yield local
        elif ambient_agent and not identities_only:
            # An explicit empty list keeps AsyncSSH ambient/default identity
            # loading enabled instead of disabling public-key authentication.
            yield []
        else:
            # None makes AsyncSSH skip default key files and the ambient agent.
            yield None
        return
    paths = [os.path.expanduser(path) for path in identity_files]
    socket_path = agent_socket(agent_path)
    if not socket_path:
        if agent_path != "none":
            raise AgentError(
                f"SSH agent unavailable: {agent_path!r} resolves to no socket; "
                "set SSH_AUTH_SOCK in the gateway's environment or configure an explicit "
                "agent_path. A systemd service does not read your shell startup files"
            )
        yield _local_identity_files(paths)
        return

    async with AsyncExitStack() as stack:
        try:
            async with asyncio.timeout(timeout):
                agent = await stack.enter_async_context(asyncssh.connect_agent(socket_path))
                keys = await agent.get_keys()
        except TimeoutError as exc:
            raise AgentError(
                f"SSH agent at {socket_path!r} did not respond within {timeout:g}s; "
                "check the agent is running and responsive"
            ) from exc
        except (OSError, asyncssh.Error, ValueError) as exc:
            if isinstance(exc, FileNotFoundError):
                detail = "socket does not exist"
            elif isinstance(exc, ConnectionRefusedError):
                detail = "no agent is listening on the socket"
            elif isinstance(exc, PermissionError):
                detail = "the gateway user cannot access the socket"
            else:
                detail = str(exc) or type(exc).__name__
            raise AgentError(
                f"SSH agent unavailable at {socket_path!r}: {detail}; "
                "check the configured socket, agent service and socket permissions"
            ) from exc

        agent_empty = not keys
        identities = [public_identity(path) for path in paths]
        allowed = {key.public_data for key in identities if key is not None}
        if identities_only:
            keys = [key for key in keys if key.public_data in allowed]

        offered = {key.public_data for key in keys}
        remaining = [
            path
            for path, public in zip(paths, identities, strict=True)
            if public is None or public.public_data not in offered
        ]
        # Public-only selectors cannot sign without their agent identity.
        local_keys = asyncssh.load_keypairs(
            remaining, passphrase=passphrase, skip_public=True,
            ignore_encrypted=passphrase is None,
        )
        selected = [*keys, *local_keys]
        if not selected and not interactive:
            detail = (
                "no identities; load or unlock the required key in this agent"
                if agent_empty else
                "no matching identity; check IdentityFile/IdentitiesOnly or client_public_key "
                "and load or unlock the required key"
            )
            raise AgentError(
                f"SSH agent {socket_path!r} has {detail}. "
                "Inspect this agent with SSH_AUTH_SOCK set to this socket and ssh-add -l"
            )
        yield selected or None
