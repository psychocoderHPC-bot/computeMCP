# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Durable state, authorization and activation core for data directory grants.

The service owns ``<state_root>/data/`` and performs no filesystem probing of
granted host paths and no network access.  Every mutation is serialized by an
exclusive ``fcntl.flock`` and persisted with temp-file + fsync + atomic rename.
Approval and grant mutations use a recoverable transaction journal.
"""

from __future__ import annotations

import base64
import contextlib
import errno
import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any, Final, Literal

from pydantic import Field, JsonValue, field_validator

from .data_paths import (
    DataPathError,
    canonical_mount_key,
    is_under,
    normalize_native_path,
    paths_overlap,
    validate_destination,
    validate_grant_source,
    validate_mount_selection,
)
from .schemas.base import ClosedRequest
from .schemas.data import (
    DATA_GRANT_ID_RE,
    AudienceGrantEvidence,
    DATA_REQUEST_ID_RE,
    DataAccessMode,
    DataActivationDecision,
    DataActivationRequest,
    DataGrantRecord,
    DataMountPlan,
    DataMountSpec,
    DataRequestRecord,
    DataResourceRecord,
    compute_digest,
    normalize_handles,
)

ACTIVATION_WINDOW_SECONDS: Final[int] = 60
DEFAULT_LIST_LIMIT: Final[int] = 50
MAX_LIST_LIMIT: Final[int] = 200
MAX_PENDING_PER_CLIENT_TARGET: Final[int] = 32
MAX_REGEX_LENGTH: Final[int] = 256
MAX_SCAN_RECORDS: Final[int] = 50000
MAX_CURSOR_LENGTH: Final[int] = 4096

STATUS_BY_CODE: dict[str, int] = {
    "data_not_found": 404,
    "data_access_denied": 403,
    "data_grant_revoked": 409,
    "request_state_conflict": 409,
    "mount_path_conflict": 409,
    "route_required": 409,
    "shared_data_access_conflict": 409,
    "data_capability_missing": 409,
    "data_source_protected": 422,
    "data_source_invalid": 422,
    "data_source_missing": 422,
    "data_source_not_directory": 422,
    "data_source_changed": 422,
    "data_source_unavailable": 422,
    "rate_limited": 422,
    "invalid_regex": 400,
    "invalid_cursor": 400,
    "data_activation_timeout": 504,
    "state_corrupt": 503,
}

_GENERATION_RE = re.compile(r"^idg_[0-9a-f]{16,64}$")
_SAFE_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_PATH_ERROR_STATUS = {
    "data_source_protected": 422,
    "data_source_invalid": 422,
    "mount_path_conflict": 409,
}


class DataAccessError(Exception):
    """Public data-access failure carrying a stable code, status and message."""

    def __init__(
        self,
        code: str,
        message: str,
        status: int | None = None,
        *,
        transient: bool = False,
    ) -> None:
        self.code = code
        self.message = message
        resolved = status if status is not None else STATUS_BY_CODE.get(code, 400)
        self.status = resolved
        self.transient = transient
        self.creation_attempted = False
        super().__init__(message)


class _IdentityEntry(ClosedRequest):
    generation: str
    active: bool
    created_at: float
    removed_at: float | None = None

    @field_validator("generation")
    @classmethod
    def _generation(cls, value: str) -> str:
        if not _GENERATION_RE.match(value):
            raise ValueError("client generation has an invalid format")
        return value


class _Tombstone(ClosedRequest):
    client: str
    generation: str
    removed_at: float

    @field_validator("generation")
    @classmethod
    def _generation(cls, value: str) -> str:
        if not _GENERATION_RE.match(value):
            raise ValueError("client generation has an invalid format")
        return value


class _IdentityRegistry(ClosedRequest):
    schema_version: Literal[1] = 1
    clients: dict[str, _IdentityEntry] = Field(default_factory=dict)
    tombstones: list[_Tombstone] = Field(default_factory=list)


class _ActivationState(ClosedRequest):
    schema_version: Literal[1] = 1
    job_id: str
    request: DataActivationRequest
    decision: DataActivationDecision
    superseded_nonces: tuple[str, ...] = Field(default_factory=tuple)

    @field_validator("superseded_nonces", mode="before")
    @classmethod
    def _normalize_superseded_nonces(cls, value: object) -> tuple[str, ...]:
        if value is None:
            return ()
        if not isinstance(value, (list, tuple)):
            raise ValueError("superseded nonces must be a list")
        nonces: list[str] = []
        for item in value:
            if not isinstance(item, str) or not 1 <= len(item) <= 256:
                raise ValueError("superseded activation nonce is invalid")
            nonces.append(item)
        return tuple(nonces)


class _TxEntry(ClosedRequest):
    kind: Literal["resource", "grant", "request", "identities"]
    data: dict[str, Any]


class _TxRecord(ClosedRequest):
    schema_version: Literal[1] = 1
    tx_id: str
    kind: str
    entries: list[_TxEntry]


# ---------------------------------------------------------------------------
# Low-level file and time helpers
# ---------------------------------------------------------------------------


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.EBADF):
            raise
    finally:
        os.close(fd)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:  # pragma: no cover - defensive
            raise OSError("short write")
        view = view[written:]


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        _write_all(fd, data)
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise
    else:
        os.close(fd)
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def _canonical_json(payload: object) -> bytes:
    return (
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def _new_generation() -> str:
    return "idg_" + secrets.token_hex(16)


def _new_request_id() -> str:
    return "dreq_" + secrets.token_urlsafe(24)


def _new_resource_id() -> str:
    return "data_" + secrets.token_urlsafe(24)


def _new_grant_id() -> str:
    return "dgrant_" + secrets.token_urlsafe(24)


def _new_tx_id() -> str:
    return "tx_" + secrets.token_urlsafe(16)


def _path_error(exc: DataPathError) -> DataAccessError:
    status = _PATH_ERROR_STATUS.get(exc.code)
    return DataAccessError(exc.code, exc.message, status)


def _validate_limit(limit: int) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise DataAccessError("data_source_invalid", "invalid pagination limit", 422)
    if limit < 1 or limit > MAX_LIST_LIMIT:
        raise DataAccessError("data_source_invalid", "invalid pagination limit", 422)
    return limit


# ---------------------------------------------------------------------------
# Safe regex and cursor helpers
# ---------------------------------------------------------------------------

_BACKREF_RE = re.compile(r"\\(?:[1-9]|g<|g'|k<|k')|\(\?P=")


def _looks_nested_quantified(pattern: str) -> bool:
    """Conservatively detect nested/alternation quantifiers and stacked quantifiers."""
    stack: list[dict[str, bool]] = [{"quant": False, "alt": False}]
    last_was_quant = False
    last_was_lazy = False
    last_atom_unsafe = False
    i = 0
    n = len(pattern)
    in_class = False
    while i < n:
        ch = pattern[i]
        if in_class:
            if ch == "\\":
                i += 2
                continue
            if ch == "]":
                in_class = False
                last_was_quant = False
                last_atom_unsafe = False
            i += 1
            continue
        if ch == "\\":
            i += 2
            last_was_quant = False
            last_atom_unsafe = False
            continue
        if ch == "[":
            in_class = True
            i += 1
            last_was_quant = False
            last_atom_unsafe = False
            continue
        if ch == "(":
            stack.append({"quant": False, "alt": False})
            i += 1
            if i < n and pattern[i] == "?":
                if i + 1 < n and pattern[i + 1] == "P" and i + 2 < n and pattern[i + 2] == "<":
                    end = pattern.find(">", i + 3)
                    i = end + 1 if end != -1 else n
                elif i + 1 < n and pattern[i + 1] in (":", "=", "!", "<"):
                    if pattern[i + 1] == "<" and i + 2 < n and pattern[i + 2] in ("=", "!"):
                        i += 3
                    else:
                        i += 2
                else:
                    i += 1
            last_was_quant = False
            last_atom_unsafe = False
            continue
        if ch == ")":
            frame = stack.pop() if len(stack) > 1 else {"quant": False, "alt": False}
            if stack:
                stack[-1]["quant"] = stack[-1]["quant"] or frame["quant"]
                stack[-1]["alt"] = stack[-1]["alt"] or frame["alt"]
            last_was_quant = False
            last_atom_unsafe = bool(frame["quant"] or frame["alt"])
            i += 1
            continue
        if ch == "|":
            stack[-1]["alt"] = True
            last_was_quant = False
            last_atom_unsafe = False
            i += 1
            continue
        is_quant = ch in "*+?"
        if ch == "{" and i + 1 < n:
            j = i + 1
            while j < n and pattern[j].isdigit():
                j += 1
            if j > i + 1:
                if j < n and pattern[j] == ",":
                    j += 1
                    while j < n and pattern[j].isdigit():
                        j += 1
                if j < n and pattern[j] == "}":
                    if last_was_quant:
                        raise ValueError("nested quantifier")
                    if last_atom_unsafe:
                        raise ValueError("nested quantifier")
                    stack[-1]["quant"] = True
                    last_was_quant = True
                    last_was_lazy = False
                    last_atom_unsafe = False
                    i = j + 1
                    continue
        if is_quant:
            if last_was_quant:
                if ch == "?" and not last_was_lazy:
                    last_was_lazy = True
                    i += 1
                    continue
                raise ValueError("nested quantifier")
            if last_atom_unsafe:
                raise ValueError("nested quantifier")
            stack[-1]["quant"] = True
            last_was_quant = True
            last_was_lazy = False
            last_atom_unsafe = False
            i += 1
            continue
        last_was_quant = False
        last_was_lazy = False
        last_atom_unsafe = False
        i += 1
    return False


def _compile_safe_regex(pattern: object) -> re.Pattern[str]:
    if not isinstance(pattern, str) or not pattern or len(pattern) > MAX_REGEX_LENGTH:
        raise DataAccessError("invalid_regex", "invalid regular expression", 400)
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in pattern):
        raise DataAccessError("invalid_regex", "invalid regular expression", 400)
    if _BACKREF_RE.search(pattern) is not None:
        raise DataAccessError("invalid_regex", "regular expression is not permitted", 400)
    try:
        _looks_nested_quantified(pattern)
        return re.compile(pattern)
    except (ValueError, re.error, RecursionError, OverflowError):
        raise DataAccessError("invalid_regex", "invalid regular expression", 400) from None


def _validate_status_request(status: object) -> str:
    if status is None:
        return "pending"
    if status == "all":
        return "all"
    if status in ("pending", "approved", "denied", "cancelled"):
        return str(status)
    raise DataAccessError("data_source_invalid", "invalid status filter", 422)


def _validate_grant_status(status: object) -> str:
    if status is None:
        return "active"
    if status in ("active", "revoked", "all"):
        return str(status)
    raise DataAccessError("data_source_invalid", "invalid status filter", 422)


class DataAccessService:
    """Durable request, resource, grant and activation store."""

    def __init__(
        self,
        state_root: str | os.PathLike[str],
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._state_root = Path(state_root)
        self._root = self._state_root / "data"
        self._requests = self._root / "requests"
        self._resources = self._root / "resources"
        self._grants = self._root / "grants"
        self._activation = self._root / "activation"
        self._tx = self._root / "tx"
        self._identities_path = self._root / "identities.json"
        self._lock_path = self._root / ".lock"
        self._cursor_key_path = self._root / ".cursor_key"
        self._clock = clock
        self._ensure_dirs()
        with self._locked():
            pass

    # -- storage primitives -------------------------------------------------

    def _ensure_dirs(self) -> None:
        for directory in (
            self._root,
            self._requests,
            self._resources,
            self._grants,
            self._activation,
            self._tx,
        ):
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)

    @contextlib.contextmanager
    def _locked(self) -> Iterator[None]:
        self._root.mkdir(parents=True, exist_ok=True, mode=0o700)
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(self._lock_path, flags, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            self._replay_transactions_locked()
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _now(self) -> float:
        return float(self._clock())

    def _record_dir(self, kind: str) -> Path:
        if kind == "request":
            return self._requests
        if kind == "resource":
            return self._resources
        if kind == "grant":
            return self._grants
        raise ValueError("unknown record kind")

    def _record_model(
        self, kind: str
    ) -> type[DataRequestRecord] | type[DataResourceRecord] | type[DataGrantRecord]:
        if kind == "request":
            return DataRequestRecord
        if kind == "resource":
            return DataResourceRecord
        if kind == "grant":
            return DataGrantRecord
        raise ValueError("unknown record kind")

    def _record_id_field(self, kind: str) -> str:
        if kind == "request":
            return "request_id"
        if kind == "resource":
            return "resource_id"
        if kind == "grant":
            return "grant_id"
        raise ValueError("unknown record kind")

    def _write_record_locked(self, kind: str, record: Any) -> None:
        record_id = getattr(record, self._record_id_field(kind))
        path = self._record_dir(kind) / f"{record_id}.json"
        _atomic_write_bytes(path, record.to_json().encode("utf-8"))

    def _write_doc_locked(self, path: Path, doc: ClosedRequest) -> None:
        _atomic_write_bytes(path, _canonical_json(doc.model_dump(mode="json")))

    def _load_record_locked(
        self, kind: str, record_id: str
    ) -> Any | None:
        if not isinstance(record_id, str) or not record_id or "/" in record_id:
            return None
        path = self._record_dir(kind) / f"{record_id}.json"
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except (OSError, UnicodeDecodeError):
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        try:
            payload = json.loads(raw)
            model = self._record_model(kind)
            record = model.model_validate(payload)
        except (ValueError, TypeError):
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        if getattr(record, self._record_id_field(kind)) != record_id:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            )
        return record

    def _scan_records_locked(self, kind: str) -> list[Any]:
        directory = self._record_dir(kind)
        try:
            paths = sorted(directory.glob("*.json"))
        except OSError:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        if len(paths) > MAX_SCAN_RECORDS:
            raise DataAccessError(
                "data_source_invalid", "record scan limit exceeded", 422
            )
        records: list[Any] = []
        model = self._record_model(kind)
        id_field = self._record_id_field(kind)
        for path in paths:
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                record = model.model_validate(payload)
            except (OSError, ValueError, TypeError):
                # Corrupt record is quarantined: unavailable and never permitting.
                continue
            if getattr(record, id_field) != path.stem:
                continue
            records.append(record)
        return records

    def _load_identities_locked(self) -> _IdentityRegistry:
        try:
            raw = self._identities_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return _IdentityRegistry()
        except (OSError, UnicodeDecodeError):
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        try:
            payload = json.loads(raw)
            return _IdentityRegistry.model_validate(payload)
        except (ValueError, TypeError):
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None

    # -- transaction journal ------------------------------------------------

    def _apply_tx_entry_locked(self, entry: _TxEntry) -> None:
        try:
            if entry.kind == "identities":
                doc = _IdentityRegistry.model_validate(entry.data)
                self._write_doc_locked(self._identities_path, doc)
                return
            model = self._record_model(entry.kind)
            record = model.model_validate(entry.data)
            self._write_record_locked(entry.kind, record)
        except DataAccessError:
            raise
        except (ValueError, TypeError):
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None

    def _commit_transaction_locked(
        self, kind: str, entries: Sequence[_TxEntry]
    ) -> None:
        tx_id = _new_tx_id()
        tx = _TxRecord(
            schema_version=1,
            tx_id=tx_id,
            kind=kind,
            entries=list(entries),
        )
        path = self._tx / f"{tx_id}.json"
        _atomic_write_bytes(path, _canonical_json(tx.model_dump(mode="json")))
        for entry in tx.entries:
            self._apply_tx_entry_locked(entry)
        with contextlib.suppress(FileNotFoundError):
            path.unlink()
        _fsync_dir(self._tx)

    def _replay_transactions_locked(self) -> None:
        try:
            paths = sorted(self._tx.glob("*.json"))
        except OSError:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        for path in paths:
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                tx = _TxRecord.model_validate(payload)
            except (OSError, ValueError, TypeError):
                raise DataAccessError(
                    "state_corrupt", "persisted data state is corrupt", 503
                ) from None
            for entry in tx.entries:
                self._apply_tx_entry_locked(entry)
            with contextlib.suppress(FileNotFoundError):
                path.unlink()
            _fsync_dir(self._tx)

    # -- cursor binding -----------------------------------------------------

    def _cursor_key_locked(self) -> bytes:
        try:
            raw = self._cursor_key_path.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            key = secrets.token_bytes(32)
            _atomic_write_bytes(
                self._cursor_key_path, (key.hex() + "\n").encode("utf-8")
            )
            return key
        except OSError:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        if len(raw) != 64:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            )
        try:
            return bytes.fromhex(raw)
        except ValueError:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None

    def _encode_cursor_locked(
        self, context: dict[str, Any], after: list[Any]
    ) -> str:
        key = self._cursor_key_locked()
        payload = {"v": 1, "ctx": context, "after": after}
        raw = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
        sig = hmac.new(key, raw, hashlib.sha256).hexdigest()
        token = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
        return token + "." + sig

    def _decode_cursor_locked(
        self, cursor: object, context: dict[str, Any]
    ) -> list[Any]:
        if not isinstance(cursor, str) or not cursor or len(cursor) > MAX_CURSOR_LENGTH:
            raise DataAccessError("invalid_cursor", "invalid pagination cursor", 400)
        if "." not in cursor:
            raise DataAccessError("invalid_cursor", "invalid pagination cursor", 400)
        body, sig = cursor.rsplit(".", 1)
        try:
            padding = "=" * (-len(body) % 4)
            raw = base64.urlsafe_b64decode(body + padding)
        except (ValueError, TypeError):
            raise DataAccessError("invalid_cursor", "invalid pagination cursor", 400) from None
        key = self._cursor_key_locked()
        expected = hmac.new(key, raw, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, sig):
            raise DataAccessError("invalid_cursor", "invalid pagination cursor", 400)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise DataAccessError("invalid_cursor", "invalid pagination cursor", 400) from None
        if (
            not isinstance(payload, dict)
            or payload.get("v") != 1
            or payload.get("ctx") != context
            or not isinstance(payload.get("after"), list)
            or len(payload["after"]) != 2
        ):
            raise DataAccessError("invalid_cursor", "invalid pagination cursor", 400)
        return list(payload["after"])

    # -- identity registry --------------------------------------------------

    def _active_generation_locked(
        self, identities: _IdentityRegistry, client: str
    ) -> str | None:
        entry = identities.clients.get(client)
        if entry is None or not entry.active:
            return None
        return entry.generation

    def sync_clients(self, configured: Iterable[str]) -> None:
        """Synchronize the identity-generation registry with configured clients."""
        names: list[str] = []
        for item in configured:
            if not isinstance(item, str) or not item:
                raise ValueError("configured client names must be non-empty strings")
            names.append(item)
        configured_set = set(names)
        with self._locked():
            doc = self._load_identities_locked()
            now = self._now()
            changed_doc = False
            for name in sorted(configured_set):
                entry = doc.clients.get(name)
                if entry is None or not entry.active:
                    doc.clients[name] = _IdentityEntry(
                        generation=_new_generation(),
                        active=True,
                        created_at=now,
                        removed_at=None,
                    )
                    changed_doc = True
            for name, entry in list(doc.clients.items()):
                if name in configured_set:
                    continue
                if entry.active:
                    doc.clients[name] = _IdentityEntry(
                        generation=entry.generation,
                        active=False,
                        created_at=entry.created_at,
                        removed_at=now,
                    )
                    changed_doc = True
                    if not any(
                        t.client == name and t.generation == entry.generation
                        for t in doc.tombstones
                    ):
                        doc.tombstones.append(
                            _Tombstone(
                                client=name,
                                generation=entry.generation,
                                removed_at=now,
                            )
                        )
                elif not any(
                    t.client == name and t.generation == entry.generation
                    for t in doc.tombstones
                ):
                    doc.tombstones.append(
                        _Tombstone(
                            client=name,
                            generation=entry.generation,
                            removed_at=entry.removed_at or now,
                        )
                    )
                    changed_doc = True

            entries: list[_TxEntry] = []
            for grant in self._scan_records_locked("grant"):
                assert isinstance(grant, DataGrantRecord)
                if grant.state != "active":
                    continue
                client_entry = doc.clients.get(grant.client)
                if (
                    client_entry is not None
                    and client_entry.active
                    and client_entry.generation == grant.client_generation
                ):
                    continue
                updated = grant.model_copy(
                    update={
                        "state": "revoked",
                        "revoked_by": "gateway",
                        "revoked_at": grant.revoked_at or now,
                        "updated_at": now,
                        "reason": "client_identity_removed",
                    }
                )
                entries.append(
                    _TxEntry(kind="grant", data=updated.to_dict())
                )
            if changed_doc:
                entries.append(
                    _TxEntry(
                        kind="identities",
                        data=doc.model_dump(mode="json"),
                    )
                )
            if entries:
                self._commit_transaction_locked("sync_clients", entries)

    def client_generation(self, client: str) -> str | None:
        with self._locked():
            doc = self._load_identities_locked()
            return self._active_generation_locked(doc, client)

    # -- requests -----------------------------------------------------------

    def create_request(
        self,
        *,
        client: str,
        target: str,
        path: str,
        access: DataAccessMode,
        reason: str,
        label: str | None = None,
        request_id: str | None = None,
        requested_selector: str | None = None,
    ) -> DataRequestRecord:
        try:
            normalized_path = normalize_native_path(
                path, allow_root=False, bind_safe=True
            )
        except DataPathError as exc:
            raise _path_error(exc) from None
        if access not in ("ro", "rw"):
            raise DataAccessError("data_source_invalid", "invalid access mode", 422)
        if not isinstance(client, str) or not client:
            raise DataAccessError("data_access_denied", "client identity is not active", 403)
        if not isinstance(target, str) or not target:
            raise DataAccessError("data_source_invalid", "target is invalid", 422)
        selector = requested_selector if requested_selector is not None else target
        if not isinstance(selector, str) or not selector:
            raise DataAccessError("data_source_invalid", "target is invalid", 422)
        if not isinstance(reason, str) or not reason or len(reason) > 2000:
            raise DataAccessError("data_source_invalid", "reason is invalid", 422)
        if label is not None and (
            not isinstance(label, str) or not label or len(label) > 128
        ):
            raise DataAccessError("data_source_invalid", "label is invalid", 422)
        if request_id is not None and (
            not isinstance(request_id, str)
            or not request_id
            or len(request_id) > 128
        ):
            raise DataAccessError("data_source_invalid", "idempotency key is invalid", 422)
        with self._locked():
            identities = self._load_identities_locked()
            generation = self._active_generation_locked(identities, client)
            if generation is None:
                raise DataAccessError(
                    "data_access_denied", "client identity is not active", 403
                )
            records = self._scan_records_locked("request")
            if request_id is not None:
                for existing in records:
                    assert isinstance(existing, DataRequestRecord)
                    if (
                        existing.client == client
                        and existing.client_generation == generation
                        and existing.idempotency_key == request_id
                    ):
                        same = (
                            existing.target == target
                            and existing.requested_selector == selector
                            and existing.requested_path == normalized_path
                            and existing.requested_access == access
                            and existing.reason == reason
                            and existing.label == label
                        )
                        if not same:
                            raise DataAccessError(
                                "request_state_conflict",
                                "idempotency key was already used for a different request",
                                409,
                            )
                        return existing
            for existing in records:
                assert isinstance(existing, DataRequestRecord)
                if (
                    existing.state == "pending"
                    and existing.client == client
                    and existing.client_generation == generation
                    and existing.target == target
                    and existing.requested_selector == selector
                    and existing.requested_path == normalized_path
                    and existing.requested_access == access
                    and existing.reason == reason
                    and existing.label == label
                ):
                    return existing
            pending_count = sum(
                1
                for existing in records
                if isinstance(existing, DataRequestRecord)
                and existing.state == "pending"
                and existing.client == client
                and existing.client_generation == generation
                and existing.target == target
            )
            if pending_count >= MAX_PENDING_PER_CLIENT_TARGET:
                raise DataAccessError(
                    "rate_limited", "too many pending data requests", 422
                )
            now = self._now()
            record = DataRequestRecord(
                schema_version=1,
                request_id=_new_request_id(),
                client=client,
                client_generation=generation,
                target=target,
                requested_selector=selector,
                requested_path=normalized_path,
                requested_access=access,
                reason=reason,
                label=label,
                idempotency_key=request_id,
                created_at=now,
                updated_at=now,
                state="pending",
            )
            self._write_record_locked("request", record)
            return record

    def _load_request_checked_locked(
        self, request_id: object
    ) -> DataRequestRecord:
        if not isinstance(request_id, str) or not DATA_REQUEST_ID_RE.match(request_id):
            raise DataAccessError("data_not_found", "data request not found", 404)
        record = self._load_record_locked("request", request_id)
        if record is None:
            raise DataAccessError("data_not_found", "data request not found", 404)
        assert isinstance(record, DataRequestRecord)
        return record

    def _authorize_request_locked(
        self,
        record: DataRequestRecord,
        caller: str | None,
        admin: bool,
        identities: _IdentityRegistry,
    ) -> None:
        if admin:
            return
        if caller is None or record.client != caller:
            raise DataAccessError("data_not_found", "data request not found", 404)
        generation = self._active_generation_locked(identities, caller)
        if generation is None or generation != record.client_generation:
            raise DataAccessError("data_not_found", "data request not found", 404)

    def get_request(
        self, request_id: str, *, caller: str | None = None, admin: bool = False
    ) -> DataRequestRecord:
        with self._locked():
            record = self._load_request_checked_locked(request_id)
            identities = self._load_identities_locked()
            self._authorize_request_locked(record, caller, admin, identities)
            return record

    def cancel_request(
        self,
        request_id: str,
        *,
        caller: str | None = None,
        admin: bool = False,
        reason: str | None = None,
    ) -> DataRequestRecord:
        if reason is not None and (
            not isinstance(reason, str) or not reason or len(reason) > 2000
        ):
            raise DataAccessError("data_source_invalid", "reason is invalid", 422)
        with self._locked():
            record = self._load_request_checked_locked(request_id)
            identities = self._load_identities_locked()
            self._authorize_request_locked(record, caller, admin, identities)
            if record.state == "cancelled":
                return record
            if record.state == "approved":
                raise DataAccessError(
                    "request_state_conflict",
                    "approved request cannot be cancelled; revoke the linked grant instead",
                    409,
                )
            if record.state != "pending":
                raise DataAccessError(
                    "request_state_conflict", "request is no longer pending", 409
                )
            now = self._now()
            actor = caller if caller is not None else "admin"
            updated = record.model_copy(
                update={
                    "state": "cancelled",
                    "decision_actor": actor,
                    "decision_reason": reason,
                    "decided_at": now,
                    "updated_at": now,
                }
            )
            self._write_record_locked("request", updated)
            return updated

    def deny_request(
        self,
        request_id: str,
        *,
        actor: str,
        reason: str | None = None,
        caller: str | None = None,
        admin: bool = True,
    ) -> DataRequestRecord:
        if not isinstance(actor, str) or not actor:
            raise DataAccessError("data_access_denied", "decision actor is invalid", 403)
        if reason is not None and (
            not isinstance(reason, str) or not reason or len(reason) > 2000
        ):
            raise DataAccessError("data_source_invalid", "reason is invalid", 422)
        with self._locked():
            record = self._load_request_checked_locked(request_id)
            if caller is not None and not admin:
                identities = self._load_identities_locked()
                self._authorize_request_locked(record, caller, admin, identities)
                raise DataAccessError(
                    "data_access_denied", "administrator privileges are required", 403
                )
            if record.state == "denied":
                if (
                    record.decision_actor == actor
                    and record.decision_reason == reason
                ):
                    return record
                raise DataAccessError(
                    "request_state_conflict", "request already has a different decision", 409
                )
            if record.state != "pending":
                raise DataAccessError(
                    "request_state_conflict", "request is no longer pending", 409
                )
            now = self._now()
            updated = record.model_copy(
                update={
                    "state": "denied",
                    "decision_actor": actor,
                    "decision_reason": reason,
                    "decided_at": now,
                    "updated_at": now,
                }
            )
            self._write_record_locked("request", updated)
            return updated

    def _find_resource_locked(
        self, target: str, native_path: str, mount_path: str
    ) -> DataResourceRecord | None:
        key = canonical_mount_key(target, native_path, mount_path)
        for record in self._scan_records_locked("resource"):
            assert isinstance(record, DataResourceRecord)
            if (
                canonical_mount_key(
                    record.target, record.native_path, record.mount_path
                )
                == key
            ):
                return record
        return None

    def _active_grant_for_resource_locked(
        self,
        grants: Sequence[DataGrantRecord],
        *,
        client: str,
        client_generation: str,
        resource_id: str,
    ) -> list[DataGrantRecord]:
        return [
            grant
            for grant in grants
            if grant.resource_id == resource_id
            and grant.client == client
            and grant.client_generation == client_generation
            and grant.state == "active"
        ]

    def _validate_pending_approval_locked(
        self,
        record: DataRequestRecord,
        *,
        access: DataAccessMode | None,
        path: str | None,
        mount_at: str | None,
        label: str | None,
        protected_paths: Sequence[str],
        managed_homes: Sequence[str],
        other_binds: Sequence[tuple[str, str]],
    ) -> tuple[
        DataAccessMode,
        str,
        str,
        str | None,
        DataResourceRecord | None,
        DataGrantRecord | None,
    ]:
        """Validate one pending approval without mutating durable state."""
        identities = self._load_identities_locked()
        generation = self._active_generation_locked(identities, record.client)
        if generation is None or generation != record.client_generation:
            raise DataAccessError(
                "data_access_denied",
                "requesting client identity is no longer active",
                403,
            )
        effective_access = access if access is not None else record.requested_access
        if effective_access not in ("ro", "rw"):
            raise DataAccessError("data_source_invalid", "invalid access mode", 422)
        raw_source = path if path is not None else record.requested_path
        try:
            effective_source = validate_grant_source(
                raw_source, protected_paths=protected_paths
            )
        except DataPathError as exc:
            raise _path_error(exc) from None
        if mount_at is not None:
            raw_mount = mount_at
        elif path is not None:
            raw_mount = effective_source
        else:
            raw_mount = record.requested_path
        try:
            effective_mount = validate_destination(
                raw_mount,
                protected_paths=protected_paths,
                managed_homes=managed_homes,
            )
            validate_mount_selection(
                [(effective_source, effective_mount, effective_access)],
                other_binds=other_binds,
            )
        except DataPathError as exc:
            raise _path_error(exc) from None
        effective_label = label if label is not None else record.label
        resource = self._find_resource_locked(
            record.target, effective_source, effective_mount
        )
        if (
            resource is not None
            and effective_label is not None
            and resource.label != effective_label
        ):
            raise DataAccessError(
                "request_state_conflict",
                "resource already has a different label",
                409,
            )
        grants = self._scan_records_locked("grant")
        assert all(isinstance(g, DataGrantRecord) for g in grants)
        grant_list = [g for g in grants if isinstance(g, DataGrantRecord)]
        existing_grant: DataGrantRecord | None = None
        if resource is not None:
            active_for_resource = self._active_grant_for_resource_locked(
                grant_list,
                client=record.client,
                client_generation=record.client_generation,
                resource_id=resource.resource_id,
            )
            if active_for_resource:
                if len(active_for_resource) > 1:
                    raise DataAccessError(
                        "data_access_denied",
                        "client has ambiguous active grants for this resource",
                        403,
                    )
                existing_grant = active_for_resource[0]
                if existing_grant.access != effective_access:
                    raise DataAccessError(
                        "request_state_conflict",
                        "client already has an active grant with a different mode for this resource",
                        409,
                    )
        return (
            effective_access,
            effective_source,
            effective_mount,
            effective_label,
            resource,
            existing_grant,
        )

    def preflight_approve_request(
        self,
        request_id: str,
        *,
        access: DataAccessMode | None = None,
        path: str | None = None,
        mount_at: str | None = None,
        label: str | None = None,
        reason: str | None = None,
        protected_paths: Sequence[str] = (),
        managed_homes: Sequence[str] = (),
        other_binds: Sequence[tuple[str, str]] = (),
    ) -> None:
        """Validate a pending approval decision without mutating state."""
        if access is not None and access not in ("ro", "rw"):
            raise DataAccessError("data_source_invalid", "invalid access mode", 422)
        if reason is not None and (
            not isinstance(reason, str) or not reason or len(reason) > 2000
        ):
            raise DataAccessError("data_source_invalid", "reason is invalid", 422)
        if label is not None and (
            not isinstance(label, str) or not label or len(label) > 128
        ):
            raise DataAccessError("data_source_invalid", "label is invalid", 422)
        with self._locked():
            record = self._load_request_checked_locked(request_id)
            if record.state != "pending":
                raise DataAccessError(
                    "request_state_conflict", "request is no longer pending", 409
                )
            self._validate_pending_approval_locked(
                record,
                access=access,
                path=path,
                mount_at=mount_at,
                label=label,
                protected_paths=protected_paths,
                managed_homes=managed_homes,
                other_binds=other_binds,
            )
        return None

    def approve_request(
        self,
        request_id: str,
        *,
        actor: str,
        access: DataAccessMode | None = None,
        path: str | None = None,
        mount_at: str | None = None,
        label: str | None = None,
        reason: str | None = None,
        source_metadata: dict[str, JsonValue] | None = None,
        protected_paths: Sequence[str] = (),
        managed_homes: Sequence[str] = (),
        other_binds: Sequence[tuple[str, str]] = (),
    ) -> DataRequestRecord:
        if not isinstance(actor, str) or not actor:
            raise DataAccessError("data_access_denied", "decision actor is invalid", 403)
        if access is not None and access not in ("ro", "rw"):
            raise DataAccessError("data_source_invalid", "invalid access mode", 422)
        if reason is not None and (
            not isinstance(reason, str) or not reason or len(reason) > 2000
        ):
            raise DataAccessError("data_source_invalid", "reason is invalid", 422)
        if label is not None and (
            not isinstance(label, str) or not label or len(label) > 128
        ):
            raise DataAccessError("data_source_invalid", "label is invalid", 422)
        effective_access: DataAccessMode
        effective_source: str
        effective_mount: str
        with self._locked():
            record = self._load_request_checked_locked(request_id)
            if record.state == "approved":
                expected_access = access or record.approved_access
                expected_source = path or record.approved_path
                expected_mount = (
                    mount_at
                    if mount_at is not None
                    else (
                        path
                        if path is not None
                        else record.approved_mount_path
                    )
                )
                if expected_source is not None:
                    try:
                        expected_source = normalize_native_path(
                            expected_source, allow_root=False, bind_safe=True
                        )
                    except DataPathError as exc:
                        raise _path_error(exc) from None
                if expected_mount is not None:
                    try:
                        expected_mount = normalize_native_path(
                            expected_mount, allow_root=False, bind_safe=True
                        )
                    except DataPathError as exc:
                        raise _path_error(exc) from None
                if (
                    expected_access == record.approved_access
                    and expected_source == record.approved_path
                    and expected_mount == record.approved_mount_path
                ):
                    if reason is not None and record.decision_reason != reason:
                        raise DataAccessError(
                            "request_state_conflict",
                            "request already has a different approval reason",
                            409,
                        )
                    if label is not None:
                        loaded_resource = (
                            self._load_record_locked(
                                "resource", record.resource_id
                            )
                            if record.resource_id is not None
                            else None
                        )
                        if not isinstance(
                            loaded_resource, DataResourceRecord
                        ):
                            raise DataAccessError(
                                "state_corrupt",
                                "persisted data state is corrupt",
                                503,
                            )
                        if loaded_resource.label != label:
                            raise DataAccessError(
                                "request_state_conflict",
                                "request already has a different approval label",
                                409,
                            )
                    return record
                raise DataAccessError(
                    "request_state_conflict",
                    "request already has a different approval decision",
                    409,
                )
            if record.state != "pending":
                raise DataAccessError(
                    "request_state_conflict", "request is no longer pending", 409
                )
            (
                effective_access,
                effective_source,
                effective_mount,
                effective_label,
                resource,
                grant,
            ) = self._validate_pending_approval_locked(
                record,
                access=access,
                path=path,
                mount_at=mount_at,
                label=label,
                protected_paths=protected_paths,
                managed_homes=managed_homes,
                other_binds=other_binds,
            )
            now = self._now()
            entries: list[_TxEntry] = []
            if resource is None:
                resource = DataResourceRecord(
                    schema_version=1,
                    resource_id=_new_resource_id(),
                    target=record.target,
                    native_path=effective_source,
                    mount_path=effective_mount,
                    label=effective_label,
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    source_metadata=dict(source_metadata or {}),
                )
                entries.append(_TxEntry(kind="resource", data=resource.to_dict()))
            if grant is None:
                grant = DataGrantRecord(
                    schema_version=1,
                    grant_id=_new_grant_id(),
                    resource_id=resource.resource_id,
                    resource_revision=resource.revision,
                    client=record.client,
                    client_generation=record.client_generation,
                    access=effective_access,
                    state="active",
                    revision=1,
                    provenance_request=record.request_id,
                    approved_by=actor,
                    approved_at=now,
                    updated_at=now,
                    reason=reason,
                )
                entries.append(_TxEntry(kind="grant", data=grant.to_dict()))
            updated_request = record.model_copy(
                update={
                    "state": "approved",
                    "decision_actor": actor,
                    "decision_reason": reason,
                    "decided_at": now,
                    "updated_at": now,
                    "approved_path": effective_source,
                    "approved_mount_path": effective_mount,
                    "approved_access": effective_access,
                    "resource_id": resource.resource_id,
                    "grant_id": grant.grant_id,
                }
            )
            entries.append(
                _TxEntry(kind="request", data=updated_request.to_dict())
            )
            self._commit_transaction_locked("approve_request", entries)
            return updated_request

    # -- grants and resources ----------------------------------------------

    def create_grant(
        self,
        *,
        actor: str,
        target: str,
        path: str,
        client: str,
        access: DataAccessMode,
        mount_at: str | None = None,
        label: str | None = None,
        reason: str | None = None,
        source_metadata: dict[str, JsonValue] | None = None,
        protected_paths: Sequence[str] = (),
        managed_homes: Sequence[str] = (),
        other_binds: Sequence[tuple[str, str]] = (),
    ) -> DataGrantRecord:
        if not isinstance(actor, str) or not actor:
            raise DataAccessError("data_access_denied", "approval actor is invalid", 403)
        if not isinstance(target, str) or not target:
            raise DataAccessError("data_source_invalid", "target is invalid", 422)
        if not isinstance(client, str) or not client:
            raise DataAccessError("data_not_found", "client identity is not configured", 404)
        if access not in ("ro", "rw"):
            raise DataAccessError("data_source_invalid", "invalid access mode", 422)
        if reason is not None and (
            not isinstance(reason, str) or not reason or len(reason) > 2000
        ):
            raise DataAccessError("data_source_invalid", "reason is invalid", 422)
        if label is not None and (
            not isinstance(label, str) or not label or len(label) > 128
        ):
            raise DataAccessError("data_source_invalid", "label is invalid", 422)
        try:
            source = validate_grant_source(path, protected_paths=protected_paths)
        except DataPathError as exc:
            raise _path_error(exc) from None
        raw_mount = mount_at if mount_at is not None else source
        try:
            destination = validate_destination(
                raw_mount,
                protected_paths=protected_paths,
                managed_homes=managed_homes,
            )
            validate_mount_selection(
                [(source, destination, access)], other_binds=other_binds
            )
        except DataPathError as exc:
            raise _path_error(exc) from None
        with self._locked():
            identities = self._load_identities_locked()
            generation = self._active_generation_locked(identities, client)
            if generation is None:
                raise DataAccessError(
                    "data_not_found", "client identity is not configured", 404
                )
            now = self._now()
            resources = self._scan_records_locked("resource")
            assert all(isinstance(r, DataResourceRecord) for r in resources)
            resource_list = [r for r in resources if isinstance(r, DataResourceRecord)]
            key = canonical_mount_key(target, source, destination)
            resource: DataResourceRecord | None = None
            for candidate in resource_list:
                if (
                    canonical_mount_key(
                        candidate.target,
                        candidate.native_path,
                        candidate.mount_path,
                    )
                    == key
                ):
                    resource = candidate
                    break
            entries: list[_TxEntry] = []
            if resource is None:
                resource = DataResourceRecord(
                    schema_version=1,
                    resource_id=_new_resource_id(),
                    target=target,
                    native_path=source,
                    mount_path=destination,
                    label=label,
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    source_metadata=dict(source_metadata or {}),
                )
                entries.append(_TxEntry(kind="resource", data=resource.to_dict()))
            else:
                if label is not None and resource.label != label:
                    raise DataAccessError(
                        "request_state_conflict",
                        "resource already has a different label",
                        409,
                    )
            grants = self._scan_records_locked("grant")
            grant_list = [g for g in grants if isinstance(g, DataGrantRecord)]
            same_resource = [
                g
                for g in grant_list
                if g.client == client
                and g.client_generation == generation
                and g.resource_id == resource.resource_id
                and g.state == "active"
            ]
            if same_resource:
                if len(same_resource) > 1:
                    raise DataAccessError(
                        "data_access_denied",
                        "client has ambiguous active grants for this resource",
                        403,
                    )
                existing = same_resource[0]
                if existing.access == access:
                    return existing
                updated = existing.model_copy(
                    update={
                        "access": access,
                        "revision": existing.revision + 1,
                        "approved_by": actor,
                        "approved_at": now,
                        "updated_at": now,
                        "reason": reason,
                    }
                )
                entries.append(_TxEntry(kind="grant", data=updated.to_dict()))
                self._commit_transaction_locked("create_grant", entries)
                return updated
            resource_by_id = {r.resource_id: r for r in resource_list}
            if resource.resource_id not in resource_by_id:
                resource_by_id[resource.resource_id] = resource
            same_native = [
                g
                for g in grant_list
                if g.client == client
                and g.client_generation == generation
                and g.state == "active"
                and g.resource_id in resource_by_id
                and resource_by_id[g.resource_id].target == target
                and resource_by_id[g.resource_id].native_path == source
            ]
            if len(same_native) > 1:
                raise DataAccessError(
                    "data_access_denied",
                    "client has ambiguous active grants for this source",
                    403,
                )
            if len(same_native) == 1:
                existing = same_native[0]
                updated = existing.model_copy(
                    update={
                        "resource_id": resource.resource_id,
                        "resource_revision": resource.revision,
                        "access": access,
                        "revision": existing.revision + 1,
                        "approved_by": actor,
                        "approved_at": now,
                        "updated_at": now,
                        "reason": reason,
                    }
                )
                entries.append(_TxEntry(kind="grant", data=updated.to_dict()))
                self._commit_transaction_locked("create_grant", entries)
                return updated
            grant = DataGrantRecord(
                schema_version=1,
                grant_id=_new_grant_id(),
                resource_id=resource.resource_id,
                resource_revision=resource.revision,
                client=client,
                client_generation=generation,
                access=access,
                state="active",
                revision=1,
                provenance_request=None,
                approved_by=actor,
                approved_at=now,
                updated_at=now,
                reason=reason,
            )
            entries.append(_TxEntry(kind="grant", data=grant.to_dict()))
            self._commit_transaction_locked("create_grant", entries)
            return grant

    def revoke_grant(
        self,
        grant_id: str,
        *,
        actor: str,
        caller: str | None = None,
        admin: bool = True,
        reason: str | None = None,
    ) -> DataGrantRecord:
        if not isinstance(actor, str) or not actor:
            raise DataAccessError("data_access_denied", "revocation actor is invalid", 403)
        if reason is not None and (
            not isinstance(reason, str) or not reason or len(reason) > 2000
        ):
            raise DataAccessError("data_source_invalid", "reason is invalid", 422)
        with self._locked():
            if not isinstance(grant_id, str) or not DATA_GRANT_ID_RE.match(grant_id):
                raise DataAccessError("data_not_found", "data grant not found", 404)
            loaded = self._load_record_locked("grant", grant_id)
            if loaded is None:
                raise DataAccessError("data_not_found", "data grant not found", 404)
            assert isinstance(loaded, DataGrantRecord)
            record = loaded
            if not admin:
                identities = self._load_identities_locked()
                generation = (
                    self._active_generation_locked(identities, caller)
                    if caller is not None
                    else None
                )
                if (
                    caller is None
                    or record.client != caller
                    or generation is None
                    or generation != record.client_generation
                ):
                    raise DataAccessError("data_not_found", "data grant not found", 404)
            if record.state == "revoked":
                return record
            now = self._now()
            updated = record.model_copy(
                update={
                    "state": "revoked",
                    "revoked_by": actor,
                    "revoked_at": now,
                    "updated_at": now,
                    "reason": reason if reason is not None else record.reason,
                }
            )
            self._commit_transaction_locked(
                "revoke_grant",
                [_TxEntry(kind="grant", data=updated.to_dict())],
            )
            return updated

    def resource_source_metadata(
        self, resource_id: str
    ) -> dict[str, JsonValue] | None:
        """Return a copy of one resource's durable source metadata."""
        with self._locked():
            return self._resource_source_metadata_locked(resource_id)

    def resource_source_metadata_many(
        self, resource_ids: Sequence[str]
    ) -> dict[str, dict[str, JsonValue]]:
        """Return copies of durable source metadata for existing resources."""
        with self._locked():
            result: dict[str, dict[str, JsonValue]] = {}
            for resource_id in resource_ids:
                metadata = self._resource_source_metadata_locked(resource_id)
                if metadata is not None:
                    result[resource_id] = metadata
            return result

    def _resource_source_metadata_locked(
        self, resource_id: str
    ) -> dict[str, JsonValue] | None:
        if (
            not isinstance(resource_id, str)
            or not resource_id
            or "/" in resource_id
        ):
            return None
        loaded = self._load_record_locked("resource", resource_id)
        if not isinstance(loaded, DataResourceRecord):
            return None
        return (
            dict(loaded.source_metadata)
            if isinstance(loaded.source_metadata, dict)
            else {}
        )

    def update_resource_probe(
        self,
        resource_id: str,
        *,
        state: str,
        metadata: dict[str, JsonValue] | None = None,
        code: str | None = None,
    ) -> dict[str, JsonValue] | None:
        """Persist fresh route probe evidence without bumping the revision."""
        if state not in ("verified", "missing", "stale"):
            raise ValueError("invalid resource probe state")
        with self._locked():
            if (
                not isinstance(resource_id, str)
                or not resource_id
                or "/" in resource_id
            ):
                return None
            loaded = self._load_record_locked("resource", resource_id)
            if not isinstance(loaded, DataResourceRecord):
                return None
            old = (
                dict(loaded.source_metadata)
                if isinstance(loaded.source_metadata, dict)
                else {}
            )
            now = self._now()
            if state == "verified":
                merged = dict(metadata or {})
                if (
                    old.get("auto_created_at") is not None
                    and "auto_created_at" not in merged
                ):
                    merged["auto_created_at"] = old["auto_created_at"]
                merged.pop("availability", None)
                merged.pop("availability_code", None)
                merged.pop("missing_at", None)
                merged["verified_on_route"] = True
                if "verified_at" not in merged:
                    merged["verified_at"] = now
            else:
                merged = old
                merged["verified_on_route"] = False
                merged["availability"] = state
                if code is not None:
                    merged["availability_code"] = code
                merged["checked_at"] = now
                if state == "missing":
                    merged["missing_at"] = now
            updated = loaded.model_copy(
                update={"source_metadata": merged, "updated_at": now}
            )
            self._commit_transaction_locked(
                "probe_resource",
                [_TxEntry(kind="resource", data=updated.to_dict())],
            )
            return merged

    def effective_grant_for(
        self, client: str, grant_id: str
    ) -> tuple[DataGrantRecord, DataResourceRecord] | None:
        with self._locked():
            return self._effective_grant_for_locked(client, grant_id)

    def _effective_grant_for_locked(
        self, client: str, grant_id: str
    ) -> tuple[DataGrantRecord, DataResourceRecord] | None:
        if not isinstance(grant_id, str) or not DATA_GRANT_ID_RE.match(grant_id):
            return None
        loaded = self._load_record_locked("grant", grant_id)
        if loaded is None:
            return None
        assert isinstance(loaded, DataGrantRecord)
        if loaded.client != client or loaded.state != "active":
            return None
        identities = self._load_identities_locked()
        generation = self._active_generation_locked(identities, client)
        if generation is None or generation != loaded.client_generation:
            return None
        resource = self._load_record_locked("resource", loaded.resource_id)
        if resource is None:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            )
        assert isinstance(resource, DataResourceRecord)
        return loaded, resource

    # -- listing and pagination --------------------------------------------

    def _grant_resource_locked(
        self, grant: DataGrantRecord
    ) -> DataResourceRecord | None:
        loaded = self._load_record_locked("resource", grant.resource_id)
        if loaded is None:
            return None
        assert isinstance(loaded, DataResourceRecord)
        return loaded

    def list_requests(
        self,
        *,
        caller: str | None = None,
        admin: bool = False,
        status: str | None = "pending",
        target: str | None = None,
        for_client: str | None = None,
        client_regex: str | None = None,
        path: str | None = None,
        path_regex: str | None = None,
        approved_by: str | None = None,
        cursor: str | None = None,
        limit: int = DEFAULT_LIST_LIMIT,
    ) -> dict[str, Any]:
        validated_limit = _validate_limit(limit)
        validated_status = _validate_status_request(status)
        if for_client is not None and client_regex is not None:
            raise DataAccessError(
                "invalid_regex", "exact and regex filters are mutually exclusive", 400
            )
        if path is not None and path_regex is not None:
            raise DataAccessError(
                "invalid_regex", "exact and regex filters are mutually exclusive", 400
            )
        normalized_path: str | None = None
        if path is not None:
            try:
                normalized_path = normalize_native_path(
                    path, allow_root=True, bind_safe=False
                )
            except DataPathError as exc:
                raise _path_error(exc) from None
        client_pattern = (
            _compile_safe_regex(client_regex) if client_regex is not None else None
        )
        path_pattern = (
            _compile_safe_regex(path_regex) if path_regex is not None else None
        )
        with self._locked():
            identities = self._load_identities_locked()
            effective_for_client = for_client
            caller_generation: str | None = None
            if not admin:
                if caller is None:
                    raise DataAccessError(
                        "data_access_denied", "caller identity is required", 403
                    )
                if for_client is not None and for_client != caller:
                    raise DataAccessError(
                        "data_access_denied", "cannot list other clients' requests", 403
                    )
                caller_generation = self._active_generation_locked(identities, caller)
                effective_for_client = caller
            context: dict[str, Any] = {
                "kind": "requests",
                "principal": caller if caller is not None else "*admin*",
                "admin": bool(admin),
                "status": validated_status,
                "target": target,
                "for_client": effective_for_client,
                "client_regex": client_regex,
                "path": normalized_path,
                "path_regex": path_regex,
                "approved_by": approved_by,
                "sort": "created_at,request_id",
            }
            after: list[Any] | None = None
            if cursor is not None:
                after = self._decode_cursor_locked(cursor, context)
            matches: list[tuple[DataRequestRecord, str | None]] = []
            for record in self._scan_records_locked("request"):
                assert isinstance(record, DataRequestRecord)
                if not admin:
                    if record.client != caller:
                        continue
                    if caller_generation is None or record.client_generation != caller_generation:
                        continue
                if validated_status != "all" and record.state != validated_status:
                    continue
                if target is not None and record.target != target:
                    continue
                if effective_for_client is not None and record.client != effective_for_client:
                    continue
                if approved_by is not None and (
                    record.state != "approved"
                    or record.decision_actor != approved_by
                ):
                    continue
                if client_pattern is not None and client_pattern.search(record.client) is None:
                    continue
                matched_field: str | None = None
                if normalized_path is not None or path_pattern is not None:
                    requested_match = (
                        record.requested_path == normalized_path
                        if normalized_path is not None
                        else (
                            path_pattern is not None
                            and path_pattern.search(record.requested_path) is not None
                        )
                    )
                    approved_match = False
                    if record.approved_path is not None:
                        approved_match = (
                            record.approved_path == normalized_path
                            if normalized_path is not None
                            else (
                                path_pattern is not None
                                and path_pattern.search(record.approved_path) is not None
                            )
                        )
                    if requested_match:
                        matched_field = "requested"
                    elif approved_match:
                        matched_field = "approved"
                    else:
                        continue
                matches.append((record, matched_field))
            matches.sort(key=lambda item: (item[0].created_at, item[0].request_id))
            if after is not None:
                after_key = (after[0], after[1])
                matches = [
                    item
                    for item in matches
                    if (item[0].created_at, item[0].request_id) > after_key
                ]
            page = matches[:validated_limit]
            has_more = len(matches) > validated_limit
            next_cursor: str | None = None
            if has_more and page:
                last = page[-1][0]
                next_cursor = self._encode_cursor_locked(
                    context, [last.created_at, last.request_id]
                )
            items: list[dict[str, Any]] = []
            for record, matched_field in page:
                item = self._decorate_public_request_locked(record)
                if matched_field is not None:
                    item["matched_field"] = matched_field
                items.append(item)
            return {"items": items, "next_cursor": next_cursor}

    def list_grants(
        self,
        *,
        caller: str | None = None,
        admin: bool = False,
        status: str | None = "active",
        target: str | None = None,
        for_client: str | None = None,
        client_regex: str | None = None,
        path: str | None = None,
        path_regex: str | None = None,
        approved_by: str | None = None,
        cursor: str | None = None,
        limit: int = DEFAULT_LIST_LIMIT,
    ) -> dict[str, Any]:
        validated_limit = _validate_limit(limit)
        validated_status = _validate_grant_status(status)
        if for_client is not None and client_regex is not None:
            raise DataAccessError(
                "invalid_regex", "exact and regex filters are mutually exclusive", 400
            )
        if path is not None and path_regex is not None:
            raise DataAccessError(
                "invalid_regex", "exact and regex filters are mutually exclusive", 400
            )
        normalized_path: str | None = None
        if path is not None:
            try:
                normalized_path = normalize_native_path(
                    path, allow_root=True, bind_safe=False
                )
            except DataPathError as exc:
                raise _path_error(exc) from None
        client_pattern = (
            _compile_safe_regex(client_regex) if client_regex is not None else None
        )
        path_pattern = (
            _compile_safe_regex(path_regex) if path_regex is not None else None
        )
        with self._locked():
            identities = self._load_identities_locked()
            effective_for_client = for_client
            caller_generation: str | None = None
            if not admin:
                if caller is None:
                    raise DataAccessError(
                        "data_access_denied", "caller identity is required", 403
                    )
                if for_client is not None and for_client != caller:
                    raise DataAccessError(
                        "data_access_denied", "cannot list other clients' grants", 403
                    )
                caller_generation = self._active_generation_locked(identities, caller)
                effective_for_client = caller
            context: dict[str, Any] = {
                "kind": "grants",
                "principal": caller if caller is not None else "*admin*",
                "admin": bool(admin),
                "status": validated_status,
                "target": target,
                "for_client": effective_for_client,
                "client_regex": client_regex,
                "path": normalized_path,
                "path_regex": path_regex,
                "approved_by": approved_by,
                "sort": "approved_at,grant_id",
            }
            after: list[Any] | None = None
            if cursor is not None:
                after = self._decode_cursor_locked(cursor, context)
            matches: list[tuple[DataGrantRecord, DataResourceRecord | None]] = []
            for record in self._scan_records_locked("grant"):
                assert isinstance(record, DataGrantRecord)
                if not admin:
                    if record.client != caller:
                        continue
                    if caller_generation is None or record.client_generation != caller_generation:
                        continue
                if validated_status != "all" and record.state != validated_status:
                    continue
                if effective_for_client is not None and record.client != effective_for_client:
                    continue
                if approved_by is not None and record.approved_by != approved_by:
                    continue
                if client_pattern is not None and client_pattern.search(record.client) is None:
                    continue
                resource = self._grant_resource_locked(record)
                if target is not None:
                    if resource is None or resource.target != target:
                        continue
                if normalized_path is not None or path_pattern is not None:
                    if resource is None:
                        continue
                    if normalized_path is not None:
                        if resource.native_path != normalized_path:
                            continue
                    elif path_pattern is not None and path_pattern.search(
                        resource.native_path
                    ) is None:
                        continue
                matches.append((record, resource))
            matches.sort(key=lambda item: (item[0].approved_at, item[0].grant_id))
            if after is not None:
                after_key = (after[0], after[1])
                matches = [
                    item
                    for item in matches
                    if (item[0].approved_at, item[0].grant_id) > after_key
                ]
            page = matches[:validated_limit]
            has_more = len(matches) > validated_limit
            next_cursor: str | None = None
            if has_more and page:
                last = page[-1][0]
                next_cursor = self._encode_cursor_locked(
                    context, [last.approved_at, last.grant_id]
                )
            items = [
                public_grant(record, resource) for record, resource in page
            ]
            return {"items": items, "next_cursor": next_cursor}

    def list_resources(
        self,
        *,
        client: str,
        target: str,
        path: str | None = None,
        cursor: str | None = None,
        limit: int = DEFAULT_LIST_LIMIT,
    ) -> dict[str, Any]:
        validated_limit = _validate_limit(limit)
        if not isinstance(target, str) or not target:
            raise DataAccessError("data_source_invalid", "target is invalid", 422)
        normalized_path: str | None = None
        if path is not None:
            try:
                normalized_path = normalize_native_path(
                    path, allow_root=True, bind_safe=False
                )
            except DataPathError as exc:
                raise _path_error(exc) from None
        with self._locked():
            identities = self._load_identities_locked()
            generation = self._active_generation_locked(identities, client)
            context: dict[str, Any] = {
                "kind": "resources",
                "principal": client,
                "target": target,
                "path": normalized_path,
                "sort": "native_path,resource_id",
            }
            after: list[Any] | None = None
            if cursor is not None:
                after = self._decode_cursor_locked(cursor, context)
            if generation is None:
                return {"items": [], "next_cursor": None}
            grants = self._scan_records_locked("grant")
            matches: list[tuple[DataResourceRecord, DataGrantRecord]] = []
            for grant in grants:
                assert isinstance(grant, DataGrantRecord)
                if (
                    grant.state != "active"
                    or grant.client != client
                    or grant.client_generation != generation
                ):
                    continue
                resource = self._grant_resource_locked(grant)
                if resource is None or resource.target != target:
                    continue
                if normalized_path is not None and resource.native_path != normalized_path:
                    continue
                matches.append((resource, grant))
            matches.sort(key=lambda item: (item[0].native_path, item[0].resource_id))
            if after is not None:
                after_key = (after[0], after[1])
                matches = [
                    item
                    for item in matches
                    if (item[0].native_path, item[0].resource_id) > after_key
                ]
            page = matches[:validated_limit]
            has_more = len(matches) > validated_limit
            next_cursor: str | None = None
            if has_more and page:
                last_resource = page[-1][0]
                next_cursor = self._encode_cursor_locked(
                    context,
                    [last_resource.native_path, last_resource.resource_id],
                )
            items = [
                public_resource(resource, grant)
                for resource, grant in page
            ]
            return {"items": items, "next_cursor": next_cursor}

    # -- resolve ------------------------------------------------------------

    def resolve(
        self,
        *,
        client: str,
        target: str,
        path: str,
        access: DataAccessMode,
    ) -> dict[str, Any]:
        if access not in ("ro", "rw"):
            raise DataAccessError("data_source_invalid", "invalid access mode", 422)
        if not isinstance(target, str) or not target:
            raise DataAccessError("data_source_invalid", "target is invalid", 422)
        try:
            normalized = normalize_native_path(
                path, allow_root=True, bind_safe=True
            )
        except DataPathError as exc:
            raise _path_error(exc) from None
        with self._locked():
            identities = self._load_identities_locked()
            generation = self._active_generation_locked(identities, client)
            if generation is None:
                raise DataAccessError(
                    "data_access_denied", "client identity is not active", 403
                )
            candidates: list[tuple[DataResourceRecord, DataGrantRecord]] = []
            for grant in self._scan_records_locked("grant"):
                assert isinstance(grant, DataGrantRecord)
                if (
                    grant.state != "active"
                    or grant.client != client
                    or grant.client_generation != generation
                ):
                    continue
                if access == "rw" and grant.access != "rw":
                    continue
                resource = self._grant_resource_locked(grant)
                if resource is None or resource.target != target:
                    continue
                if not is_under(normalized, resource.native_path, non_strict=True):
                    continue
                candidates.append((resource, grant))
            if not candidates:
                return {"matched": False, "reason": "no_match", "choices": []}
            longest = max(len(resource.native_path) for resource, _ in candidates)
            winners = [
                (resource, grant)
                for resource, grant in candidates
                if len(resource.native_path) == longest
            ]
            winners.sort(
                key=lambda item: (
                    item[0].native_path,
                    item[0].mount_path,
                    item[0].resource_id,
                    item[1].grant_id,
                )
            )
            if len(winners) > 1:
                choices = [
                    {
                        "handle": resource.resource_id,
                        "grant_id": grant.grant_id,
                        "native_path": resource.native_path,
                        "mount_path": resource.mount_path,
                        "access": grant.access,
                    }
                    for resource, grant in winners
                ]
                return {"matched": False, "reason": "ambiguous", "choices": choices}
            resource, grant = winners[0]
            if normalized == resource.native_path:
                suffix = ""
            elif resource.native_path == "/":
                suffix = normalized
            else:
                suffix = normalized[len(resource.native_path):]
            container_path = resource.mount_path + suffix
            return {
                "matched": True,
                "handle": resource.resource_id,
                "grant_id": grant.grant_id,
                "native_path": resource.native_path,
                "mount_path": resource.mount_path,
                "container_path": container_path,
                "relative_suffix": suffix,
                "access": grant.access,
                "resource_revision": grant.resource_revision,
                "grant_revision": grant.revision,
                "availability": _resource_availability(resource),
            }

    # -- selection / activation --------------------------------------------

    def _active_grant_for_client_resource_locked(
        self,
        grants: Sequence[DataGrantRecord],
        *,
        client: str,
        client_generation: str,
        resource_id: str,
    ) -> DataGrantRecord | None:
        active = self._active_grant_for_resource_locked(
            grants,
            client=client,
            client_generation=client_generation,
            resource_id=resource_id,
        )
        if len(active) > 1:
            raise DataAccessError(
                "data_access_denied",
                "client has ambiguous active grants for a resource",
                403,
            )
        return active[0] if active else None

    def _build_plan(
        self,
        *,
        handles: tuple[str, ...],
        specs: Sequence[DataMountSpec],
        shared: bool,
        audience: tuple[str, ...],
        audience_grants: Sequence[AudienceGrantEvidence] = (),
    ) -> DataMountPlan:
        digest = compute_digest(
            handles=handles,
            mounts=tuple(specs),
            shared=shared,
            audience=audience,
        )
        evidence = tuple(
            sorted(audience_grants, key=lambda item: (item.handle, item.client))
        )
        return DataMountPlan(
            handles=handles,
            mounts=tuple(specs),
            shared=shared,
            audience=audience,
            digest=digest,
            audience_grants=evidence,
        )

    def authorize_job_selection(
        self,
        *,
        client: str,
        target: str,
        handles: Sequence[str] | None,
        shared: bool = False,
        audience: Sequence[str] = (),
        other_binds: Sequence[tuple[str, str]] = (),
        require_capability: bool = False,
    ) -> DataMountPlan:
        del require_capability  # this service always implements data_mounts_v1
        try:
            normalized_handles = normalize_handles(handles)
        except ValueError:
            raise DataAccessError(
                "data_source_invalid", "invalid data handle selection", 422
            ) from None
        audience_list: list[str] = []
        if shared:
            for entry in audience:
                if not isinstance(entry, str) or not entry or len(entry) > 256:
                    raise DataAccessError(
                        "data_source_invalid", "invalid audience entry", 422
                    )
                audience_list.append(entry)
        audience_tuple = tuple(sorted(set(audience_list)))
        if not normalized_handles:
            return self._build_plan(
                handles=(),
                specs=(),
                shared=bool(shared),
                audience=audience_tuple if shared else (),
            )
        with self._locked():
            identities = self._load_identities_locked()
            generation = self._active_generation_locked(identities, client)
            if generation is None:
                raise DataAccessError(
                    "data_access_denied", "client identity is not active", 403
                )
            grants = self._scan_records_locked("grant")
            assert all(isinstance(g, DataGrantRecord) for g in grants)
            grant_list = [g for g in grants if isinstance(g, DataGrantRecord)]
            specs: list[DataMountSpec] = []
            evidence: list[AudienceGrantEvidence] = []
            for handle in normalized_handles:
                resource = self._load_record_locked("resource", handle)
                if resource is None:
                    raise DataAccessError("data_not_found", "data handle not found", 404)
                assert isinstance(resource, DataResourceRecord)
                if resource.target != target:
                    raise DataAccessError("data_not_found", "data handle not found", 404)
                if not shared:
                    grant = self._active_grant_for_client_resource_locked(
                        grant_list,
                        client=client,
                        client_generation=generation,
                        resource_id=resource.resource_id,
                    )
                    if grant is None:
                        revoked = any(
                            g.resource_id == resource.resource_id
                            and g.client == client
                            and g.client_generation == generation
                            and g.state == "revoked"
                            for g in grant_list
                        )
                        if revoked:
                            raise DataAccessError(
                                "data_grant_revoked",
                                "data grant has been revoked",
                                409,
                            )
                        raise DataAccessError(
                            "data_not_found", "data handle not found", 404
                        )
                    specs.append(
                        DataMountSpec(
                            handle=resource.resource_id,
                            grant_id=grant.grant_id,
                            native_path=resource.native_path,
                            mount_path=resource.mount_path,
                            access=grant.access,
                            resource_revision=grant.resource_revision,
                            grant_revision=grant.revision,
                            availability="unchecked",
                            label=resource.label,
                        )
                    )
                else:
                    participants = sorted(set([client, *audience_tuple]))
                    group_grants: list[DataGrantRecord] = []
                    for participant in participants:
                        p_generation = self._active_generation_locked(
                            identities, participant
                        )
                        if p_generation is None:
                            raise DataAccessError(
                                "shared_data_access_conflict",
                                "shared audience lacks an active grant for a selected resource",
                                409,
                            )
                        p_grant = self._active_grant_for_client_resource_locked(
                            grant_list,
                            client=participant,
                            client_generation=p_generation,
                            resource_id=resource.resource_id,
                        )
                        if p_grant is None:
                            raise DataAccessError(
                                "shared_data_access_conflict",
                                "shared audience lacks an active grant for a selected resource",
                                409,
                            )
                        group_grants.append(p_grant)
                    creator_grant = group_grants[participants.index(client)]
                    anchor_grant = group_grants[0]
                    effective_mode: DataAccessMode = (
                        "rw"
                        if all(g.access == "rw" for g in group_grants)
                        else "ro"
                    )
                    for participant, p_grant in zip(participants, group_grants):
                        evidence.append(
                            AudienceGrantEvidence(
                                handle=resource.resource_id,
                                client=participant,
                                grant_id=p_grant.grant_id,
                                grant_revision=p_grant.revision,
                                access=p_grant.access,
                                resource_revision=p_grant.resource_revision,
                            )
                        )
                    specs.append(
                        DataMountSpec(
                            handle=resource.resource_id,
                            grant_id=anchor_grant.grant_id,
                            native_path=resource.native_path,
                            mount_path=resource.mount_path,
                            access=effective_mode,
                            resource_revision=anchor_grant.resource_revision,
                            grant_revision=anchor_grant.revision,
                            availability="unchecked",
                            label=resource.label,
                        )
                    )
            spec_tuples = [
                (spec.native_path, spec.mount_path, spec.access)
                for spec in specs
            ]
            try:
                for spec in specs:
                    validate_destination(spec.mount_path)
                validate_mount_selection(spec_tuples, other_binds=other_binds)
            except DataPathError as exc:
                raise _path_error(exc) from None
            return self._build_plan(
                handles=normalized_handles,
                specs=specs,
                shared=bool(shared),
                audience=audience_tuple if shared else (),
                audience_grants=evidence if shared else (),
            )

    def _recheck_plan_locked(
        self,
        *,
        plan: DataMountPlan,
        client: str,
        target: str,
        shared: bool,
        audience: Sequence[str],
    ) -> tuple[bool, str | None]:
        audience_list: list[str] = []
        if shared:
            for entry in audience:
                if not isinstance(entry, str) or not entry or len(entry) > 256:
                    return False, "shared_data_access_conflict"
                audience_list.append(entry)
        audience_tuple = tuple(sorted(set(audience_list)))
        if bool(plan.shared) != bool(shared):
            return False, "shared_data_access_conflict"
        if shared and audience_tuple != plan.audience:
            return False, "shared_data_access_conflict"
        identities = self._load_identities_locked()
        generation = self._active_generation_locked(identities, client)
        if generation is None:
            return False, "data_access_denied"
        grants = self._scan_records_locked("grant")
        assert all(isinstance(g, DataGrantRecord) for g in grants)
        grant_list = [g for g in grants if isinstance(g, DataGrantRecord)]
        for spec in plan.mounts:
            resource = self._load_record_locked("resource", spec.handle)
            if resource is None:
                return False, "data_not_found"
            assert isinstance(resource, DataResourceRecord)
            if (
                resource.target != target
                or resource.native_path != spec.native_path
                or resource.mount_path != spec.mount_path
                or resource.revision != spec.resource_revision
            ):
                return False, "data_source_changed"
            if not shared:
                grant = self._active_grant_for_client_resource_locked(
                    grant_list,
                    client=client,
                    client_generation=generation,
                    resource_id=resource.resource_id,
                )
                if grant is None:
                    revoked = any(
                        g.resource_id == resource.resource_id
                        and g.client == client
                        and g.client_generation == generation
                        and g.state == "revoked"
                        for g in grant_list
                    )
                    if revoked:
                        return False, "data_grant_revoked"
                    return False, "data_not_found"
                if grant.grant_id != spec.grant_id:
                    return False, "data_grant_revoked"
                if (
                    grant.access != spec.access
                    or grant.revision != spec.grant_revision
                ):
                    if spec.access == "ro" and grant.access == "rw":
                        return False, "data_access_denied"
                    return False, "data_access_denied"
            else:
                frozen_clients = {item.client for item in plan.audience_grants}
                if frozen_clients:
                    participants = sorted(frozen_clients | set(plan.audience))
                else:
                    participants = sorted(set([client, *plan.audience]))
                for participant in participants:
                    p_generation = self._active_generation_locked(
                        identities, participant
                    )
                    if p_generation is None:
                        return False, "shared_data_access_conflict"
                    p_grant = self._active_grant_for_client_resource_locked(
                        grant_list,
                        client=participant,
                        client_generation=p_generation,
                        resource_id=resource.resource_id,
                    )
                    if p_grant is None:
                        return False, "shared_data_access_conflict"
                    frozen = next(
                        (
                            item
                            for item in plan.audience_grants
                            if item.handle == resource.resource_id
                            and item.client == participant
                        ),
                        None,
                    )
                    if frozen is None:
                        return False, "shared_data_access_conflict"
                    if (
                        p_grant.grant_id != frozen.grant_id
                        or p_grant.revision != frozen.grant_revision
                    ):
                        return False, "shared_data_access_conflict"
                    if p_grant.resource_revision != spec.resource_revision:
                        return False, "data_source_changed"
                    if spec.access == "rw" and p_grant.access != "rw":
                        return False, "shared_data_access_conflict"
        return True, None

    def recheck_plan_for_activation(
        self,
        *,
        plan: DataMountPlan,
        client: str,
        target: str,
        shared: bool,
        audience: Sequence[str] = (),
    ) -> tuple[bool, str | None]:
        with self._locked():
            return self._recheck_plan_locked(
                plan=plan,
                client=client,
                target=target,
                shared=shared,
                audience=audience,
            )

    def _load_activation_locked(self, job_id: str) -> _ActivationState | None:
        if not isinstance(job_id, str) or not _SAFE_JOB_ID_RE.match(job_id):
            raise DataAccessError("data_source_invalid", "job id is invalid", 422)
        path = self._activation / f"{job_id}.json"
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except (OSError, UnicodeDecodeError):
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        try:
            payload = json.loads(raw)
            state = _ActivationState.model_validate(payload)
        except (ValueError, TypeError):
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            ) from None
        if state.job_id != job_id or state.request.job_id != job_id:
            raise DataAccessError(
                "state_corrupt", "persisted data state is corrupt", 503
            )
        return state

    def _replayed_activation_locked(
        self,
        existing: _ActivationState,
        req: DataActivationRequest,
        now: float,
        *,
        allow_expired: bool = False,
    ) -> DataActivationDecision | None:
        if existing.request.nonce == req.nonce:
            if existing.request != req:
                raise DataAccessError(
                    "request_state_conflict",
                    "conflicting activation request for job",
                    409,
                )
            if now >= existing.decision.expires_at:
                if allow_expired:
                    # Only an expired allowed one-use decision is dead and
                    # replaceable from current authorization. A persisted
                    # denial is never upgraded.
                    if existing.decision.allowed:
                        return None
                    return existing.decision
                raise DataAccessError(
                    "data_activation_timeout",
                    "activation decision has expired",
                    504,
                )
            return existing.decision
        if req.nonce in existing.superseded_nonces:
            raise DataAccessError(
                "request_state_conflict",
                "superseded activation request for job",
                409,
            )
        return None

    def _persist_activation_locked(
        self,
        req: DataActivationRequest,
        *,
        allowed: bool,
        reason_code: str | None,
        decision_factory: Callable[[float], DataActivationDecision] | None = None,
    ) -> tuple[bool, DataActivationDecision | None]:
        existing = self._load_activation_locked(req.job_id)
        now = self._now()
        superseded: tuple[str, ...] = ()
        if existing is not None:
            replayed = self._replayed_activation_locked(
                existing, req, now, allow_expired=True
            )
            if replayed is not None:
                return replayed.allowed, replayed
            superseded = existing.superseded_nonces
            if existing.request.nonce != req.nonce:
                # Keep the full history; truncating it would make an old
                # superseded nonce indistinguishable from a fresh attempt.
                superseded = tuple(
                    dict.fromkeys((*superseded, existing.request.nonce))
                )
        if allowed:
            reason = None
        else:
            reason = reason_code if reason_code is not None else "data_access_denied"
        if decision_factory is not None:
            decision = decision_factory(now)
        else:
            decision = DataActivationDecision(
                job_id=req.job_id,
                deployment_generation=req.deployment_generation,
                nonce=req.nonce,
                plan_digest=req.plan_digest,
                allowed=allowed,
                reason_code=reason,
                issued_at=now,
                expires_at=now + ACTIVATION_WINDOW_SECONDS,
            )
        state = _ActivationState(
            job_id=req.job_id,
            request=req,
            decision=decision,
            superseded_nonces=superseded,
        )
        path = self._activation / f"{req.job_id}.json"
        self._write_doc_locked(path, state)
        return decision.allowed, decision

    def record_activation_request(
        self,
        req: DataActivationRequest,
        *,
        plan: DataMountPlan | None = None,
        client: str | None = None,
        target: str | None = None,
        audience: Sequence[str] = (),
        authorized: bool | None = None,
        reason_code: str | None = None,
    ) -> tuple[bool, DataActivationDecision | None]:
        if not isinstance(req, DataActivationRequest):
            raise DataAccessError("data_source_invalid", "activation request is invalid", 422)
        with self._locked():
            existing = self._load_activation_locked(req.job_id)
            now = self._now()
            same_request = False
            if existing is not None:
                replayed = self._replayed_activation_locked(
                    existing, req, now, allow_expired=True
                )
                if replayed is not None:
                    same_request = existing.request.nonce == req.nonce
                    if not same_request:  # pragma: no cover - replay is same nonce
                        return replayed.allowed, replayed
            has_current_authorization = (
                plan is not None and client is not None
            ) or authorized is not None
            if (
                existing is not None
                and same_request
                and not has_current_authorization
            ):
                return existing.decision.allowed, existing.decision
            if plan is not None and client is not None:
                use_target = target if target is not None else req.target
                if (
                    req.plan_digest != plan.digest
                    or req.handles != plan.handles
                    or bool(req.shared) != bool(plan.shared)
                ):
                    allowed = False
                    reason = "data_access_denied"
                else:
                    allowed, reason = self._recheck_plan_locked(
                        plan=plan,
                        client=client,
                        target=use_target,
                        shared=req.shared,
                        audience=audience,
                    )
            elif authorized is not None:
                allowed = bool(authorized)
                reason = reason_code if not allowed else None
            else:
                raise DataAccessError(
                    "data_access_denied",
                    "activation authorization is required",
                    403,
                )
            if existing is None or not same_request:
                return self._persist_activation_locked(
                    req, allowed=allowed, reason_code=reason
                )
            if bool(existing.decision.allowed) == bool(allowed):
                # Current authorization agrees with the persisted decision: keep
                # the one-use decision byte-for-byte stable across retries.
                return existing.decision.allowed, existing.decision
            if existing.decision.allowed:
                # Never replay a pre-revocation allowed decision. Replace it with
                # a denial bound to the same request so retries fail closed.
                decision = DataActivationDecision(
                    job_id=req.job_id,
                    deployment_generation=req.deployment_generation,
                    nonce=req.nonce,
                    plan_digest=req.plan_digest,
                    allowed=False,
                    reason_code=reason if reason is not None else "data_access_denied",
                    issued_at=now,
                    expires_at=now + ACTIVATION_WINDOW_SECONDS,
                )
                state = _ActivationState(
                    job_id=req.job_id,
                    request=req,
                    decision=decision,
                    superseded_nonces=existing.superseded_nonces,
                )
                path = self._activation / f"{req.job_id}.json"
                self._write_doc_locked(path, state)
                return False, decision
            # A persisted denial is never upgraded to an allowed decision.
            return False, existing.decision

    def issue_activation_decision(
        self,
        req: DataActivationRequest,
        *,
        allowed: bool,
        reason_code: str | None = None,
    ) -> DataActivationDecision:
        if not isinstance(req, DataActivationRequest):
            raise DataAccessError("data_source_invalid", "activation request is invalid", 422)
        with self._locked():
            existing = self._load_activation_locked(req.job_id)
            if existing is not None:
                replayed = self._replayed_activation_locked(
                    existing, req, self._now()
                )
                if replayed is not None:
                    return replayed
                raise DataAccessError(
                    "request_state_conflict",
                    "conflicting activation request for job",
                    409,
                )
            _, decision = self._persist_activation_locked(
                req, allowed=allowed, reason_code=reason_code
            )
            if decision is None:  # pragma: no cover - defensive
                raise DataAccessError(
                    "state_corrupt", "persisted data state is corrupt", 503
                )
            return decision

    def get_activation_decision(
        self, job_id: str, *, now: float | None = None
    ) -> DataActivationDecision | None:
        with self._locked():
            state = self._load_activation_locked(job_id)
            if state is None:
                return None
            current = self._now() if now is None else float(now)
            if current >= state.decision.expires_at:
                return None
            return state.decision

    def stored_activation_decision(
        self, job_id: str
    ) -> DataActivationDecision | None:
        """Return the persisted decision even after its validity window."""
        with self._locked():
            state = self._load_activation_locked(job_id)
            return None if state is None else state.decision

    def activation_authorized(self, job_id: str) -> bool:
        decision = self.stored_activation_decision(job_id)
        return bool(decision is not None and decision.allowed)

    # -- public projections with linked grant/resource ----------------------

    def _decorate_public_request_locked(
        self, record: DataRequestRecord
    ) -> dict[str, Any]:
        grant: DataGrantRecord | None = None
        resource: DataResourceRecord | None = None
        if record.grant_id is not None:
            loaded = self._load_record_locked("grant", record.grant_id)
            if isinstance(loaded, DataGrantRecord):
                grant = loaded
                loaded_resource = self._load_record_locked(
                    "resource", grant.resource_id
                )
                if isinstance(loaded_resource, DataResourceRecord):
                    resource = loaded_resource
        return public_request(record, grant, resource)

    def request_projection(self, record: DataRequestRecord) -> dict[str, Any]:
        with self._locked():
            return self._decorate_public_request_locked(record)

    def grant_projection(self, record: DataGrantRecord) -> dict[str, Any]:
        with self._locked():
            resource = self._grant_resource_locked(record)
            return public_grant(record, resource)


# ---------------------------------------------------------------------------
# Public projection builders
# ---------------------------------------------------------------------------


def classify_grant_state(
    grant: DataGrantRecord,
    *,
    client_active: bool = True,
    generation_matches: bool = True,
) -> str:
    """Classify a grant's effective availability for diagnostics."""
    if grant.state != "active":
        return "revoked"
    if not client_active:
        return "client_removed"
    if not generation_matches:
        return "identity_mismatch"
    return "active"


def _resource_availability(resource: DataResourceRecord) -> str:
    metadata = resource.source_metadata
    if isinstance(metadata, dict):
        availability = metadata.get("availability")
        if availability in ("missing", "stale"):
            return availability
        if metadata.get("verified_on_route") is True:
            return "verified_on_route"
    return "unchecked"


def public_request(
    record: DataRequestRecord,
    grant: DataGrantRecord | None = None,
    resource: DataResourceRecord | None = None,
) -> dict[str, Any]:
    return {
        "request_id": record.request_id,
        "client": record.client,
        "client_generation": record.client_generation,
        "target": record.target,
        "requested_selector": record.requested_selector,
        "requested_path": record.requested_path,
        "requested_access": record.requested_access,
        "reason": record.reason,
        "label": record.label,
        "idempotency_key": record.idempotency_key,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "state": record.state,
        "decision_actor": record.decision_actor,
        "decision_reason": record.decision_reason,
        "decided_at": record.decided_at,
        "approved_path": record.approved_path,
        "approved_mount_path": record.approved_mount_path,
        "approved_access": record.approved_access,
        "handle": record.resource_id,
        "resource_id": record.resource_id,
        "grant_id": record.grant_id,
        "grant_state": grant.state if grant is not None else None,
        "grant": (
            public_grant(grant, resource)
            if grant is not None and resource is not None
            else None
        ),
    }


def public_grant(
    record: DataGrantRecord,
    resource: DataResourceRecord | None = None,
) -> dict[str, Any]:
    return {
        "grant_id": record.grant_id,
        "handle": record.resource_id,
        "resource_id": record.resource_id,
        "resource_revision": record.resource_revision,
        "target": resource.target if resource is not None else None,
        "native_path": resource.native_path if resource is not None else None,
        "mount_path": resource.mount_path if resource is not None else None,
        "label": resource.label if resource is not None else None,
        "client": record.client,
        "client_generation": record.client_generation,
        "access": record.access,
        "state": record.state,
        "revision": record.revision,
        "provenance_request": record.provenance_request,
        "approved_by": record.approved_by,
        "approved_at": record.approved_at,
        "updated_at": record.updated_at,
        "revoked_by": record.revoked_by,
        "revoked_at": record.revoked_at,
        "reason": record.reason,
        "expires_at": None,
    }


def public_resource(
    resource: DataResourceRecord,
    grant: DataGrantRecord | None = None,
) -> dict[str, Any]:
    metadata = (
        resource.source_metadata
        if isinstance(resource.source_metadata, dict)
        else {}
    )
    auto_created_at = metadata.get("auto_created_at")
    return {
        "handle": resource.resource_id,
        "resource_id": resource.resource_id,
        "grant_id": grant.grant_id if grant is not None else None,
        "target": resource.target,
        "native_path": resource.native_path,
        "mount_path": resource.mount_path,
        "access": grant.access if grant is not None else None,
        "resource_revision": (
            grant.resource_revision if grant is not None else resource.revision
        ),
        "grant_revision": grant.revision if grant is not None else None,
        "availability": _resource_availability(resource),
        "verified_at": metadata.get("verified_at"),
        "auto_created": auto_created_at is not None,
        "auto_created_at": auto_created_at,
        "label": resource.label,
        "expires_at": None,
    }


def public_mount_plan(plan: DataMountPlan) -> dict[str, Any]:
    return {
        "data_handles": list(plan.handles),
        "data_mounts": [
            {
                "handle": spec.handle,
                "grant_id": spec.grant_id,
                "native_path": spec.native_path,
                "mount_path": spec.mount_path,
                "access": spec.access,
                "resource_revision": spec.resource_revision,
                "grant_revision": spec.grant_revision,
                "availability": spec.availability,
            }
            for spec in plan.mounts
        ],
    }


__all__ = [
    "ACTIVATION_WINDOW_SECONDS",
    "DataAccessError",
    "DataAccessService",
    "classify_grant_state",
    "public_grant",
    "public_mount_plan",
    "public_request",
    "public_resource",
]
