# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""``computeMCP-handshake``: request gateway access from inside a Terok container.

This is the counterpart to the gateway's enrollment endpoint.  It runs where the
*agent* runs (inside a Terok task), asks the gateway for access, waits for an
operator to approve the request with an access tree, and, on approval,
receives this project's token.  It then records the token either in an env file
sourced by ``~/.bashrc`` or directly in ``~/.bashrc``, and prints the MCP
``environment`` snippet.

It carries no SSH credentials and never learns any target's route.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import shlex
import stat
import sys
import tempfile
import time
from pathlib import Path

import aiohttp

DEFAULT_HOST = "host.containers.internal"
DEFAULT_PORT = 2222
POLL_INTERVAL = 3.0
# The gateway expires enrollment requests independently (ServerConfig.enroll_ttl,
# default 600 s).  The configured wait is clamped at runtime to the gateway's
# reported expires_at rather than lowering this default.
DEFAULT_TIMEOUT = 900.0
EXPIRED_MESSAGE = "request expired, re-run computeMCP-handshake"
CONSUMED_MESSAGE = (
    "request token was already collected (request consumed); "
    "re-run computeMCP-handshake to request new access"
)
BEGIN_MARK = "# >>> computeMCP >>"
END_MARK = "# <<< computeMCP <<"


class HandshakeError(RuntimeError):
    pass


class RequestExpired(HandshakeError):
    pass


def _build_gateway_url(args: argparse.Namespace) -> str:
    if args.gateway:
        return args.gateway.rstrip("/")
    env = os.environ.get("COMPUTEMCP_GATEWAY")
    if env:
        return env.rstrip("/")
    return f"http://{args.host}:{args.port}"


def _parse_system(value: str | None) -> list[str]:
    if not value:
        return []
    targets: list[str] = []
    for raw in value.split(","):
        item = raw.strip()
        if not item:
            continue
        if any(ch.isspace() for ch in item):
            raise HandshakeError(
                f"invalid --system value {item!r}: target names must not contain whitespace"
            )
        targets.append(item)
    return targets


def _validate_system_targets(targets: list[str]) -> list[str]:
    """Validate the physical-target enrollment allow-list.

    ``--system`` accepts physical target identifiers (or the documented ``*``
    wildcard); preset aliases are never resolved to physical targets here and
    cannot be used to widen enrollment.  Alias-shaped names are sent verbatim
    and the gateway rejects them as unknown physical targets.
    """
    from .config import ConfigError, validate_target_name

    validated: list[str] = []
    for item in targets:
        if item == "*":
            validated.append(item)
            continue
        try:
            validated.append(validate_target_name(item))
        except ConfigError as exc:
            raise HandshakeError(
                f"invalid --system target {item!r}: {exc}"
            ) from None
    return validated


async def _request_enrollment(
    base: str, client_id: str, targets: list[str], label: str | None, timeout: float
) -> dict:
    payload = {"client_id": client_id, "targets": targets}
    if label:
        payload["label"] = label
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{base}/v1/enroll",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as response:
                body = await response.text()
                if response.status >= 400:
                    raise HandshakeError(
                        f"gateway rejected the request ({response.status}): "
                        f"{body[:300]}"
                    )
                return json.loads(body)
    except asyncio.TimeoutError as exc:
        raise HandshakeError(f"timed out contacting gateway at {base}: {exc}") from exc
    except aiohttp.ClientError as exc:
        raise HandshakeError(f"cannot reach gateway at {base}: {exc}") from exc


async def _poll(
    base: str,
    request_id: str,
    secret: str,
    timeout: float,
    interval: float,
    *,
    expires_at: float | None = None,
) -> dict:
    loop = asyncio.get_running_loop()
    timeout_deadline = loop.time() + timeout
    server_deadline = None
    if expires_at is not None:
        try:
            # expires_at is on the gateway wall clock; the max(0.0, ...) clamp
            # keeps a clock skew between container and gateway from yielding a
            # negative sleep/request timeout (worst case it fails immediately).
            remaining_server = max(0.0, float(expires_at) - time.time())
        except (TypeError, ValueError):
            remaining_server = None
        if remaining_server is not None:
            server_deadline = loop.time() + remaining_server
            if remaining_server < timeout:
                print(
                    f"\nwarning: --timeout {timeout:g} s exceeds the gateway "
                    f"enrollment expiry; waiting at most {remaining_server:g} s",
                    file=sys.stderr,
                    flush=True,
                )
    deadline = timeout_deadline
    if server_deadline is not None and server_deadline <= deadline:
        deadline = server_deadline

    def _raise_deadline() -> None:
        # A server-provided expiry wins over the local timeout: report it as
        # expired so the operator sees an actionable message, not a generic
        # timeout or "unexpected status".
        if server_deadline is not None and server_deadline <= timeout_deadline:
            raise RequestExpired(EXPIRED_MESSAGE)
        raise HandshakeError("timed out waiting for approval")

    headers = {"X-Enroll-Secret": secret}
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            _raise_deadline()
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{base}/v1/enroll/{request_id}",
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=min(30.0, remaining)),
                ) as response:
                    body = await response.text()
                    if response.status == 404:
                        raise HandshakeError(
                            "the request is no longer known (it may have "
                            "expired or been consumed); " + EXPIRED_MESSAGE
                        )
                    if response.status >= 400:
                        raise HandshakeError(
                            f"gateway poll failed ({response.status}): {body[:200]}"
                        )
                    data = json.loads(body)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            # Transient network hiccup/timeout while waiting; keep polling.
            data = {"status": "pending"}
        status = data.get("status")
        if status != "pending":
            return data
        remaining = deadline - loop.time()
        if remaining <= 0:
            _raise_deadline()
        print(".", end="", flush=True, file=sys.stderr)
        await asyncio.sleep(min(interval, remaining))


def _render_env_file(url: str, token: str) -> str:
    return (
        f"# Generated by computeMCP-handshake; secret - do not commit.\n"
        f"export COMPUTEMCP_GATEWAY={json.dumps(url)}\n"
        f"export COMPUTEMCP_TOKEN={json.dumps(token)}\n"
    )


def _write_env_file(path: Path, content: str) -> None:
    """Atomically write the token env file with mode 0600, failing closed.

    A fresh temporary file is created in the destination directory, its
    descriptor mode is forced to 0600 (failing closed if that is not possible),
    then it replaces the target.  An existing broad-mode file is never
    truncated or reused and no secret is written before the mode is secure.
    """
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            existing = path.lstat()
        except FileNotFoundError:
            existing = None
        if existing is not None and stat.S_ISLNK(existing.st_mode):
            raise HandshakeError(
                f"refusing to write env file through symlink {path}"
            )
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
        )
        tmp_path = Path(tmp_name)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                fd = -1
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, path)
        except BaseException:
            if fd >= 0:
                with contextlib.suppress(OSError):
                    os.close(fd)
            with contextlib.suppress(OSError):
                tmp_path.unlink()
            raise
    except OSError as exc:
        raise HandshakeError(
            f"cannot write 0600 env file {path}: {exc}"
        ) from exc


def _update_bashrc(bashrc: Path, *, source_file: Path | None, url: str, token: str) -> None:
    """Idempotently write the exports (or a source line) between markers."""
    if source_file is not None:
        source_file = source_file.expanduser().resolve()
        quoted = shlex.quote(str(source_file))
        body = f"[ -r {quoted} ] && . {quoted}"
    else:
        body = (
            f"export COMPUTEMCP_GATEWAY={json.dumps(url)}\n"
            f"export COMPUTEMCP_TOKEN={json.dumps(token)}"
        )
    block = f"{BEGIN_MARK}\n{body}\n{END_MARK}"
    try:
        text = bashrc.read_text() if bashrc.exists() else ""
        pattern = re.compile(
            re.escape(BEGIN_MARK) + r".*?" + re.escape(END_MARK), re.DOTALL
        )
        if pattern.search(text):
            text = pattern.sub(lambda _match: block, text)
        else:
            if text and not text.endswith("\n"):
                text += "\n"
            text += block + "\n"
        bashrc.write_text(text)
    except OSError as exc:
        raise HandshakeError(
            f"cannot update shell file {bashrc}: {exc}"
        ) from exc


def _preflight_env_file(path: Path) -> None:
    """Check that the env file can be created before consuming a token."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            existing = path.lstat()
        except FileNotFoundError:
            existing = None
        if existing is not None:
            if stat.S_ISLNK(existing.st_mode):
                raise HandshakeError(
                    f"refusing to write env file through symlink {path}"
                )
            if not stat.S_ISREG(existing.st_mode):
                raise HandshakeError(
                    f"cannot write 0600 env file {path}: not a regular file"
                )
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{path.name}.preflight.", suffix=".tmp", dir=path.parent
        )
        os.close(fd)
        Path(tmp_name).unlink()
    except HandshakeError:
        raise
    except OSError as exc:
        raise HandshakeError(
            f"cannot write 0600 env file {path}: {exc}"
        ) from exc


def _preflight_bashrc(bashrc: Path) -> None:
    """Check that the shell rc file can be updated before polling."""
    try:
        if bashrc.is_symlink() or bashrc.exists():
            try:
                target = bashrc.stat()
            except FileNotFoundError:
                target = None
            if target is not None:
                if stat.S_ISDIR(target.st_mode):
                    raise HandshakeError(
                        f"cannot update shell file {bashrc}: is a directory"
                    )
                if not os.access(bashrc, os.R_OK | os.W_OK):
                    raise HandshakeError(
                        f"cannot update shell file {bashrc}: permission denied"
                    )
                return
        parent = bashrc.parent
        if not parent.is_dir():
            raise HandshakeError(
                f"cannot update shell file {bashrc}: "
                "parent directory does not exist"
            )
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{bashrc.name}.preflight.", suffix=".tmp", dir=parent
        )
        os.close(fd)
        Path(tmp_name).unlink()
    except HandshakeError:
        raise
    except OSError as exc:
        raise HandshakeError(
            f"cannot update shell file {bashrc}: {exc}"
        ) from exc


def _emit_token_recovery(
    base: str, token: str, error: Exception, *, env_path: Path | None = None
) -> None:
    """Print the consumed one-shot token when persisting local configuration failed."""
    print(
        "\nWARNING: access was approved and the one-shot token was consumed, "
        f"but saving local configuration failed: {error}",
        file=sys.stderr,
    )
    if env_path is not None:
        print(
            f"The token was saved to {env_path} before the failure.",
            file=sys.stderr,
        )
    print(
        "Save this token now; it cannot be retrieved again:\n"
        f"export COMPUTEMCP_GATEWAY={json.dumps(base)}\n"
        f"export COMPUTEMCP_TOKEN={json.dumps(token)}",
        file=sys.stderr,
    )


def _mcp_snippet(url: str, token: str) -> str:
    return (
        '  "compute": {\n'
        '    "type": "local",\n'
        '    "command": ["computeMCP-mcp"],\n'
        '    "enabled": true,\n'
        '    "environment": {\n'
        f'      "COMPUTEMCP_GATEWAY": {json.dumps(url)},\n'
        f'      "COMPUTEMCP_TOKEN": {json.dumps(token)}\n'
        "    }\n"
        "  }"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="computeMCP-handshake",
        description="Request gateway access from inside a Terok container.",
    )
    parser.add_argument("client_id", help="project/client id to enroll, e.g. picongpu-bot-dev2")
    parser.add_argument("--gateway", help="gateway base URL (overrides env/host/port)")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"gateway host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"gateway port (default: {DEFAULT_PORT})")
    parser.add_argument(
        "--system",
        help="comma-separated physical target allow-list, e.g. "
        "'hal,fwk394'; omit for an empty ACL (* = all targets). Preset "
        "aliases are not accepted for enrollment and cannot widen this list.",
    )
    parser.add_argument("--label", help="human-readable label for this client")
    parser.add_argument(
        "--bashrc",
        type=Path,
        default=Path.home() / ".bashrc",
        help="shell file to update (default: ~/.bashrc)",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="write exports to this file and source it from --bashrc "
        "(keeps the token out of ~/.bashrc)",
    )
    parser.add_argument("--no-write", action="store_true", help="do not touch any file; print the snippet only")
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"seconds to wait for approval (default: {DEFAULT_TIMEOUT:g})",
    )
    parser.add_argument("--poll-interval", type=float, default=POLL_INTERVAL)
    parser.add_argument("--json", action="store_true", help="machine-readable result on stdout")
    return parser


async def _run(args: argparse.Namespace) -> int:
    base = _build_gateway_url(args)
    targets = _validate_system_targets(_parse_system(args.system))
    env_path = None
    if not args.no_write:
        if args.env_file is not None:
            env_path = Path(os.path.abspath(args.env_file.expanduser()))
            _preflight_env_file(env_path)
        _preflight_bashrc(args.bashrc)

    print(f"Requesting access to {base} as client {args.client_id!r}", file=sys.stderr)
    print(f"targets: {', '.join(targets) or '(empty - no systems)'}", file=sys.stderr)
    created = await _request_enrollment(base, args.client_id, targets, args.label, 30.0)
    request_id = created["request_id"]
    secret = created["poll_secret"]
    concrete_targets = [
        target for target in targets if target and target != "*"
    ]
    example_targets = concrete_targets or ["<target>"]
    shorthand_targets = shlex.quote(",".join(example_targets))
    explicit_targets = " ".join(
        "--access-target " + shlex.quote(f"{target}=max-jobs=1")
        for target in example_targets
    )
    print(
        f"\nRequest queued: {request_id}\n"
        "Approve it with the operator CLI (an access tree is required):\n"
        f"    computeMCP-gatewayctl enrollments\n"
        f"    computeMCP-gatewayctl approve {request_id} "
        f"--access-target {shorthand_targets}\n"
        f"    computeMCP-gatewayctl approve {request_id} "
        f"{explicit_targets}\n"
        "\nWaiting for approval ",
        end="",
        flush=True,
        file=sys.stderr,
    )
    expires_at = created.get("expires_at")
    if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
        expires_at = None
    try:
        if expires_at is None:
            result = await _poll(
                base, request_id, secret, args.timeout, args.poll_interval
            )
        else:
            result = await _poll(
                base,
                request_id,
                secret,
                args.timeout,
                args.poll_interval,
                expires_at=expires_at,
            )
    except RequestExpired as exc:
        print(f"\n{exc}", file=sys.stderr)
        return 3

    status = result.get("status")
    if status == "denied":
        print("\nrequest denied by the operator.", file=sys.stderr)
        return 2
    if status == "expired":
        print(f"\n{EXPIRED_MESSAGE}", file=sys.stderr)
        return 3
    if status == "consumed":
        print(f"\n{CONSUMED_MESSAGE}", file=sys.stderr)
        return 4
    if status != "approved":
        print(f"\nunexpected status: {status}", file=sys.stderr)
        return 1

    token = result.get("token")
    if not token:
        print("\napproval returned no token (already collected?).", file=sys.stderr)
        return 1
    client_id = result.get("client_id", args.client_id)
    print(f"\nApproved. Token for client {client_id!r} received.", file=sys.stderr)

    source_file = None
    if not args.no_write:
        try:
            if env_path is not None:
                _write_env_file(env_path, _render_env_file(base, token))
                source_file = env_path.resolve()
            _update_bashrc(args.bashrc, source_file=source_file, url=base, token=token)
        except Exception as exc:
            _emit_token_recovery(base, token, exc, env_path=source_file)
            if isinstance(exc, HandshakeError):
                raise
            raise HandshakeError(str(exc)) from exc
        print(
            f"Updated {args.bashrc}"
            + (f" (sourcing {source_file})" if source_file else ""),
            file=sys.stderr,
        )

    if args.json:
        print(json.dumps({"status": "approved", "client_id": client_id,
                          "gateway": base, "token": token}))
    else:
        print(
            "\nThe running opencode will NOT see this until restarted. To wire it "
            "into the MCP entry directly, add under \"mcp\":\n"
        )
        print(_mcp_snippet(base, token))
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except HandshakeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\naborted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
