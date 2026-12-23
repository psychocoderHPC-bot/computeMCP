# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Streaming plain-tar helpers for folder uploads.

The producer scans a local folder without following symlinks and emits a
POSIX ustar archive (with PAX path records for long names) chunk-by-chunk.
The validator parses the same stream incrementally and accepts only relative,
normalised regular-file and directory members with safe modes.  Nothing is
written to a temporary archive file and file contents are never buffered as a
whole.

The gateway runs ``tar`` on the remote side through a single SSH exec channel
and writes the validated stream into its stdin with backpressure.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import os
import stat as stat_module
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

BLOCK_SIZE = 512
DEFAULT_CHUNK_SIZE = 64 * 1024
MAX_METADATA_BYTES = 64 * 1024
# A PAX path record adds its length digits and key framing around the path.
# Keep the path bound below the metadata bound so every accepted path can
# actually be carried by one PAX header.
MAX_PATH_BYTES = 60 * 1024
MAX_STDERR_BYTES = 4096
PUBLIC_DETAIL_CHARS = 256
PROCESS_CLOSE_GRACE = 0.5

_ZERO_BLOCK = b"\x00" * BLOCK_SIZE
_UNSAFE_MODE_BITS = 0o7000
_UNSAFE_DIRECTORY_MODE_BITS = 0o4000
_DIRECTORY_INHERITED_MODE_BITS = 0o3000
_ALLOWED_PAX_IGNORED = frozenset(
    {"mtime", "atime", "ctime", "uid", "gid", "uname", "gname", "comment", "charset"}
)


class TarStreamError(ValueError):
    """A local or streamed tar payload is malformed or unsupported."""


class UnsafeTarError(TarStreamError):
    """A member path, type or mode would be unsafe to extract."""


class MalformedTarError(TarStreamError):
    """The tar stream is malformed, truncated or has trailing data."""


class TarUploadTooLarge(Exception):
    """The streamed tar body exceeded the configured request body limit."""

    def __init__(self) -> None:
        super().__init__("request body exceeds the permitted size")


class TarRemoteError(RuntimeError):
    """The remote tar process/channel failed or exited non-zero."""


@dataclass(frozen=True)
class LocalEntry:
    path: str
    kind: str
    mode: int
    size: int
    mtime: int
    source_path: str


@dataclass(frozen=True)
class TarUploadResult:
    bytes: int
    members: int


def _display(value: str, limit: int = 160) -> str:
    cleaned = "".join(ch if ch.isprintable() else "?" for ch in str(value))
    if len(cleaned) > limit:
        cleaned = cleaned[: limit - 3] + "..."
    return cleaned


def validate_member_path(name: str, *, kind: str = "file") -> str:
    """Validate and return a normalised relative POSIX tar member path."""
    if not isinstance(name, str) or not name:
        raise UnsafeTarError("empty tar member path")
    if "\x00" in name:
        raise UnsafeTarError(f"unsafe tar member path: '{_display(name)}'")
    text = name
    if kind == "directory":
        if text.endswith("/"):
            text = text[:-1]
        if not text or text.endswith("/"):
            raise UnsafeTarError(f"unsafe tar member path: '{_display(name)}'")
    elif kind == "file":
        if text.endswith("/"):
            raise UnsafeTarError(f"unsafe tar member path: '{_display(name)}'")
    else:
        raise UnsafeTarError(f"unsupported tar member kind: {_display(kind)}")
    if text.startswith("/"):
        raise UnsafeTarError(f"absolute tar member path: '{_display(name)}'")
    parts = text.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise UnsafeTarError(f"unsafe tar member path: '{_display(name)}'")
    try:
        encoded = text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise UnsafeTarError(f"invalid tar member path: '{_display(name)}'") from exc
    if len(encoded) > MAX_PATH_BYTES:
        raise UnsafeTarError(f"tar member path too long: '{_display(name, 80)}'")
    return text


def _validate_mode(mode: int, path: str, kind: str = "file") -> int:
    if isinstance(mode, bool) or not isinstance(mode, int) or mode < 0 or mode > 0o7777:
        raise UnsafeTarError(f"unsafe file mode for tar member '{_display(path)}'")
    if kind == "directory":
        if mode & _UNSAFE_DIRECTORY_MODE_BITS:
            raise UnsafeTarError(
                f"unsafe file mode {mode:04o} for tar member '{_display(path)}'"
            )
        return mode & ~_DIRECTORY_INHERITED_MODE_BITS
    if mode & _UNSAFE_MODE_BITS:
        raise UnsafeTarError(
            f"unsafe file mode {mode:04o} for tar member '{_display(path)}'"
        )
    return mode


def validate_local_root(local_path: str) -> os.stat_result:
    """Require *local_path* to be a real directory, never a symlink."""
    try:
        info = os.lstat(local_path)
    except OSError as exc:
        raise TarStreamError(f"local directory not found: {_display(local_path)}") from exc
    if stat_module.S_ISLNK(info.st_mode):
        raise UnsafeTarError("unsupported symlink in local folder: .")
    if not stat_module.S_ISDIR(info.st_mode):
        raise TarStreamError(f"local directory not found: {_display(local_path)}")
    return info


def _open_root_directory_fd(
    local_root: str, *, missing_is_not_found: bool
) -> int:
    flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_CLOEXEC", 0)
    )
    try:
        return os.open(local_root, flags)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            try:
                info = os.lstat(local_root)
            except OSError:
                info = None
            if info is not None and stat_module.S_ISLNK(info.st_mode):
                raise UnsafeTarError(
                    "unsupported symlink in local folder: ."
                ) from exc
        if missing_is_not_found:
            raise TarStreamError(
                f"local directory not found: {_display(local_root)}"
            ) from exc
        raise TarStreamError("local folder changed while streaming") from exc


def scan_local_folder(local_root: str) -> list[LocalEntry]:
    """Walk *local_root* without following links and return safe tar entries."""
    validate_local_root(local_root)
    root_path = os.path.abspath(local_root)
    root_fd = _open_root_directory_fd(
        root_path, missing_is_not_found=True
    )
    entries: list[LocalEntry] = []

    def _walk(dir_fd: int, rel_dir: str) -> None:
        try:
            names = sorted(os.listdir(dir_fd))
        except OSError as exc:
            label = rel_dir or "."
            raise TarStreamError(
                f"failed to list local folder entry '{_display(label)}'"
            ) from exc
        for name in names:
            rel = name if not rel_dir else f"{rel_dir}/{name}"
            try:
                info = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
            except OSError as exc:
                raise TarStreamError(
                    f"failed to stat local folder entry '{_display(rel)}'"
                ) from exc
            mode_bits = info.st_mode
            if stat_module.S_ISLNK(mode_bits):
                raise UnsafeTarError(
                    f"unsupported symlink in local folder: {_display(rel)}"
                )
            if stat_module.S_ISREG(mode_bits):
                path = validate_member_path(rel, kind="file")
                mode = _validate_mode(
                    stat_module.S_IMODE(mode_bits), path, "file"
                )
                entries.append(
                    LocalEntry(
                        path=path,
                        kind="file",
                        mode=mode,
                        size=int(info.st_size),
                        mtime=max(0, int(info.st_mtime)),
                        source_path=rel,
                    )
                )
                continue
            if stat_module.S_ISDIR(mode_bits):
                path = validate_member_path(rel, kind="directory")
                mode = _validate_mode(
                    stat_module.S_IMODE(mode_bits), path, "directory"
                )
                entries.append(
                    LocalEntry(
                        path=path,
                        kind="directory",
                        mode=mode,
                        size=0,
                        mtime=max(0, int(info.st_mtime)),
                        source_path=rel,
                    )
                )
                dir_flags = (
                    os.O_RDONLY
                    | getattr(os, "O_DIRECTORY", 0)
                    | getattr(os, "O_NOFOLLOW", 0)
                    | getattr(os, "O_CLOEXEC", 0)
                )
                try:
                    child_fd = os.open(name, dir_flags, dir_fd=dir_fd)
                except OSError as exc:
                    if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                        try:
                            current = os.stat(
                                name, dir_fd=dir_fd, follow_symlinks=False
                            )
                        except OSError:
                            current = None
                        if current is not None and stat_module.S_ISLNK(
                            current.st_mode
                        ):
                            raise UnsafeTarError(
                                "unsupported symlink in local folder: "
                                f"{_display(rel)}"
                            ) from exc
                        raise TarStreamError(
                            "local folder changed while scanning: "
                            f"{_display(rel)}"
                        ) from exc
                    raise TarStreamError(
                        "failed to list local folder entry "
                        f"'{_display(rel)}'"
                    ) from exc
                try:
                    _walk(child_fd, rel)
                finally:
                    os.close(child_fd)
                continue
            raise UnsafeTarError(
                f"unsupported special file in local folder: {_display(rel)}"
            )

    try:
        _walk(root_fd, "")
    finally:
        os.close(root_fd)
    return entries


def _put_octal(buffer: bytearray, offset: int, width: int, value: int) -> None:
    if value < 0:
        value = 0
    digits = f"{value:0{width - 1}o}".encode("ascii")
    if len(digits) > width - 1:
        raise TarStreamError("tar numeric field overflow")
    buffer[offset : offset + width - 1] = digits
    buffer[offset + width - 1] = 0


def _build_header(
    name: bytes,
    mode: int,
    size: int,
    typeflag: bytes,
    prefix: bytes,
    mtime: int,
) -> bytes:
    if len(name) > 100 or len(prefix) > 155:
        raise TarStreamError("tar header path field too long")
    header = bytearray(BLOCK_SIZE)
    header[0 : len(name)] = name
    _put_octal(header, 100, 8, mode)
    _put_octal(header, 108, 8, 0)
    _put_octal(header, 116, 8, 0)
    _put_octal(header, 124, 12, size)
    _put_octal(header, 136, 12, mtime & 0o77777777777)
    header[148:156] = b"        "
    header[156:157] = typeflag
    header[257:263] = b"ustar\x00"
    header[263:265] = b"00"
    header[345 : 345 + len(prefix)] = prefix
    checksum = sum(header)
    header[148:156] = f"{checksum:06o}".encode("ascii") + b"\x00 "
    return bytes(header)


def _split_ustar_path(raw: bytes) -> tuple[bytes, bytes] | None:
    if not raw or b"\x00" in raw:
        return None
    if len(raw) <= 100:
        return b"", raw
    for index in range(len(raw) - 1, -1, -1):
        if raw[index : index + 1] != b"/":
            continue
        prefix = raw[:index]
        name = raw[index + 1 :]
        if prefix and name and len(prefix) <= 155 and len(name) <= 100:
            return prefix, name
    return None


def _pax_record(key: str, value: bytes) -> bytes:
    body = b" " + key.encode("ascii") + b"=" + value + b"\n"
    length = len(body) + 1
    while len(str(length).encode("ascii")) + len(body) != length:
        length = len(str(length).encode("ascii")) + len(body)
    return str(length).encode("ascii") + body


def _entry_layout(
    entry: LocalEntry,
) -> tuple[bytes | None, bytes | None, bytes]:
    header_path = entry.path + ("/" if entry.kind == "directory" else "")
    raw_path = header_path.encode("utf-8")
    split = _split_ustar_path(raw_path)
    pax_header = None
    pax_payload = None
    if split is None:
        pax_payload = _pax_record("path", raw_path)
        name, prefix = b"pax-entry", b""
        pax_header = _build_header(
            b"PaxHeaders/path", 0o644, len(pax_payload), b"x", b"", 0
        )
    else:
        prefix, name = split
    size = entry.size if entry.kind == "file" else 0
    if size > 0o77777777777:
        raise TarStreamError(f"local file too large for tar stream: {_display(entry.path)}")
    typeflag = b"5" if entry.kind == "directory" else b"0"
    header = _build_header(
        name, entry.mode, size, typeflag, prefix, entry.mtime
    )
    return pax_header, pax_payload, header


class TarFolderStream:
    """Async byte stream producing a plain tar of a local folder."""

    def __init__(self, local_root: str, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.local_root = os.path.abspath(local_root)
        self.chunk_size = chunk_size
        self.entries = scan_local_folder(self.local_root)
        self.members = len(self.entries)
        self.size = self._compute_size()
        self._active_iter: AsyncIterator[bytes] | None = None

    def _compute_size(self) -> int:
        total = 0
        for entry in self.entries:
            pax_header, pax_payload, header = _entry_layout(entry)
            if pax_header is not None and pax_payload is not None:
                total += len(pax_header) + len(pax_payload)
                total += (-len(pax_payload)) % BLOCK_SIZE
            total += len(header)
            if entry.kind == "file":
                total += entry.size + ((-entry.size) % BLOCK_SIZE)
        return total + 2 * BLOCK_SIZE

    def __aiter__(self) -> AsyncIterator[bytes]:
        self._active_iter = self._iterate()
        return self._active_iter

    async def aclose(self) -> None:
        """Close the active producer immediately, releasing open descriptors."""
        iterator = self._active_iter
        self._active_iter = None
        if iterator is None:
            return
        aclose = getattr(iterator, "aclose", None)
        if callable(aclose):
            await aclose()

    def _open_root_fd(self) -> int:
        return _open_root_directory_fd(
            self.local_root, missing_is_not_found=False
        )

    @staticmethod
    def _open_entry_fd(root_fd: int, entry: LocalEntry) -> int:
        parts = entry.path.split("/")
        opened_dirs: list[int] = []
        dir_fd = root_fd
        try:
            for part in parts[:-1]:
                flags = (
                    os.O_RDONLY
                    | getattr(os, "O_DIRECTORY", 0)
                    | getattr(os, "O_NOFOLLOW", 0)
                    | getattr(os, "O_CLOEXEC", 0)
                )
                try:
                    next_fd = os.open(part, flags, dir_fd=dir_fd)
                except OSError as exc:
                    if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                        try:
                            info = os.stat(
                                part,
                                dir_fd=dir_fd,
                                follow_symlinks=False,
                            )
                        except OSError:
                            info = None
                        if info is not None and stat_module.S_ISLNK(
                            info.st_mode
                        ):
                            raise UnsafeTarError(
                                "unsupported symlink in local folder: "
                                f"{_display(entry.path)}"
                            ) from exc
                        raise TarStreamError(
                            "local folder changed while streaming: "
                            f"{_display(entry.path)}"
                        ) from exc
                    if exc.errno == errno.ENOENT:
                        raise TarStreamError(
                            "local folder changed while streaming: "
                            f"{_display(entry.path)}"
                        ) from exc
                    raise TarStreamError(
                        f"failed to read local folder entry '{_display(entry.path)}'"
                    ) from exc
                opened_dirs.append(next_fd)
                dir_fd = next_fd
            file_flags = (
                os.O_RDONLY
                | getattr(os, "O_NOFOLLOW", 0)
                | getattr(os, "O_NONBLOCK", 0)
                | getattr(os, "O_CLOEXEC", 0)
            )
            try:
                return os.open(parts[-1], file_flags, dir_fd=dir_fd)
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    try:
                        info = os.stat(
                            parts[-1],
                            dir_fd=dir_fd,
                            follow_symlinks=False,
                        )
                    except OSError:
                        info = None
                    if info is not None and stat_module.S_ISLNK(
                        info.st_mode
                    ):
                        raise UnsafeTarError(
                            "unsupported symlink in local folder: "
                            f"{_display(entry.path)}"
                        ) from exc
                    if exc.errno == errno.ENOTDIR:
                        raise TarStreamError(
                            "local folder changed while streaming: "
                            f"{_display(entry.path)}"
                        ) from exc
                if exc.errno == errno.ENOENT:
                    raise TarStreamError(
                        "local folder changed while streaming: "
                        f"{_display(entry.path)}"
                    ) from exc
                raise TarStreamError(
                    f"failed to read local folder entry '{_display(entry.path)}'"
                ) from exc
        finally:
            for fd in reversed(opened_dirs):
                os.close(fd)

    async def _iterate(self) -> AsyncIterator[bytes]:
        root_fd = self._open_root_fd()
        try:
            for entry in self.entries:
                pax_header, pax_payload, header = _entry_layout(entry)
                if pax_header is not None and pax_payload is not None:
                    yield pax_header
                    for offset in range(0, len(pax_payload), self.chunk_size):
                        yield pax_payload[offset : offset + self.chunk_size]
                    padding = (-len(pax_payload)) % BLOCK_SIZE
                    if padding:
                        yield b"\x00" * padding
                yield header
                if entry.kind == "file":
                    fd = self._open_entry_fd(root_fd, entry)
                    try:
                        info = os.fstat(fd)
                        if not stat_module.S_ISREG(info.st_mode):
                            raise UnsafeTarError(
                                "unsupported special file in local folder: "
                                f"{_display(entry.path)}"
                            )
                        if info.st_size != entry.size:
                            raise TarStreamError(
                                "local file changed while streaming: "
                                f"{_display(entry.path)}"
                            )
                        remaining = entry.size
                        while remaining > 0:
                            try:
                                chunk = os.read(
                                    fd, min(self.chunk_size, remaining)
                                )
                            except OSError as exc:
                                raise TarStreamError(
                                    "failed to read local folder entry "
                                    f"'{_display(entry.path)}'"
                                ) from exc
                            if not chunk:
                                raise TarStreamError(
                                    "local file truncated while streaming: "
                                    f"{_display(entry.path)}"
                                )
                            remaining -= len(chunk)
                            yield chunk
                    finally:
                        os.close(fd)
                    padding = (-entry.size) % BLOCK_SIZE
                    if padding:
                        yield b"\x00" * padding
            yield _ZERO_BLOCK
            yield _ZERO_BLOCK
        finally:
            os.close(root_fd)


def iter_tar_folder(local_root: str, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> AsyncIterator[bytes]:
    return TarFolderStream(local_root, chunk_size=chunk_size).__aiter__()


def _parse_octal(field: bytes, label: str) -> int:
    if field and field[0] & 0x80:
        raise MalformedTarError(f"unsupported numeric encoding in tar {label}")
    text = field.strip(b"\x00 ")
    if not text:
        return 0
    if any(byte < 48 or byte > 55 for byte in text):
        raise MalformedTarError(f"invalid tar {label} field")
    return int(text, 8)


def _verify_checksum(block: bytes) -> None:
    field = block[148:156]
    text = field.strip(b"\x00 ")
    if not text or any(byte < 48 or byte > 55 for byte in text):
        raise MalformedTarError("invalid tar header checksum")
    stored = int(text, 8)
    computed = sum(block[:148]) + 8 * 32 + sum(block[156:])
    if stored != computed:
        raise MalformedTarError("invalid tar header checksum")


def _header_name(block: bytes) -> str:
    raw_name = block[0:100].split(b"\x00", 1)[0]
    magic = block[257:263]
    prefix = b""
    if magic in (b"ustar\x00", b"ustar "):
        prefix = block[345:500].split(b"\x00", 1)[0]
    if prefix and raw_name:
        raw = prefix + b"/" + raw_name
    elif prefix:
        raw = prefix
    else:
        raw = raw_name
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise MalformedTarError("invalid UTF-8 in tar member path") from exc


def _parse_pax_path(data: bytes) -> str | None:
    index = 0
    records = 0
    path: str | None = None
    while index < len(data):
        space = data.find(b" ", index, min(len(data), index + 24))
        if space <= index:
            raise MalformedTarError("malformed PAX metadata record")
        length_bytes = data[index:space]
        if not length_bytes.isdigit():
            raise MalformedTarError("malformed PAX metadata length")
        length = int(length_bytes.decode("ascii"))
        if length <= space - index + 1 or index + length > len(data):
            raise MalformedTarError("malformed PAX metadata record")
        if data[index + length - 1 : index + length] != b"\n":
            raise MalformedTarError("malformed PAX metadata terminator")
        record = data[space + 1 : index + length - 1]
        if b"=" not in record:
            raise MalformedTarError("malformed PAX metadata record")
        key_bytes, value = record.split(b"=", 1)
        try:
            key = key_bytes.decode("ascii")
        except UnicodeDecodeError as exc:
            raise MalformedTarError("invalid PAX metadata key") from exc
        if key == "path":
            if path is not None:
                raise MalformedTarError("duplicate PAX path metadata")
            if b"\x00" in value:
                raise UnsafeTarError(
                    "unsafe tar member path: "
                    f"'{_display(value.decode('utf-8', 'replace'))}'"
                )
            try:
                path = value.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise MalformedTarError("invalid UTF-8 in PAX path") from exc
        elif key in _ALLOWED_PAX_IGNORED:
            pass
        else:
            raise UnsafeTarError(f"unsupported PAX override in tar: {_display(key)}")
        records += 1
        index += length
    if records == 0:
        raise MalformedTarError("empty PAX metadata header")
    return path


def _parse_gnu_longname(data: bytes) -> str:
    raw = data.rstrip(b"\x00")
    if b"\x00" in raw:
        raise MalformedTarError("invalid GNU long-name metadata")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise MalformedTarError("invalid UTF-8 in GNU long-name metadata") from exc


class TarStreamValidator:
    """Incrementally validate a tar stream while passing its bytes through."""

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._pending_data = 0
        self._remaining_payload = 0
        self._metadata_buffer: bytearray | None = None
        self._metadata_kind: str | None = None
        self._path_override: str | None = None
        self._metadata_pending_entry = False
        self._zero_blocks = 0
        self._ended = False
        self.members = 0

    def _finish_pending_data(self) -> None:
        if self._metadata_buffer is None:
            return
        data = bytes(self._metadata_buffer)
        kind = self._metadata_kind
        self._metadata_buffer = None
        self._metadata_kind = None
        if self._path_override is not None:
            raise MalformedTarError("duplicate tar path metadata")
        if kind == "pax":
            override = _parse_pax_path(data)
        elif kind == "longname":
            override = _parse_gnu_longname(data)
        else:  # pragma: no cover - internal invariant
            raise MalformedTarError("invalid tar metadata type")
        if override is not None:
            self._path_override = override
        self._metadata_pending_entry = True

    def _start_metadata(
        self, block: bytes, kind: str, mode: int, size: int, out: bytearray
    ) -> None:
        if self._path_override is not None or self._metadata_buffer is not None:
            raise MalformedTarError("duplicate tar path metadata")
        if size < 0 or size > MAX_METADATA_BYTES:
            raise MalformedTarError("tar metadata too large")
        _validate_mode(mode, "metadata", "file")
        out.extend(block)
        self._metadata_buffer = bytearray()
        self._metadata_kind = kind
        self._remaining_payload = size
        self._pending_data = ((size + BLOCK_SIZE - 1) // BLOCK_SIZE) * BLOCK_SIZE
        if self._pending_data == 0:
            self._finish_pending_data()

    def _handle_header(self, block: bytes, out: bytearray) -> None:
        _verify_checksum(block)
        typeflag = block[156:157]
        mode = _parse_octal(block[100:108], "mode")
        size = _parse_octal(block[124:136], "size")
        if typeflag in (b"x", b"L"):
            self._start_metadata(
                block, "pax" if typeflag == b"x" else "longname", mode, size, out
            )
            return
        if typeflag in (b"g", b"K"):
            raise UnsafeTarError("unsupported tar extension metadata")
        if typeflag not in (b"0", b"\x00", b"5"):
            name = _header_name(block)
            if typeflag == b"1":
                raise UnsafeTarError(
                    f"unsupported hardlink in tar: '{_display(name)}'"
                )
            if typeflag == b"2":
                raise UnsafeTarError(
                    f"unsupported symlink in tar: '{_display(name)}'"
                )
            if typeflag in (b"3", b"4", b"6"):
                raise UnsafeTarError(
                    f"unsupported special file in tar: '{_display(name)}'"
                )
            raise MalformedTarError(
                f"unsupported tar entry type {typeflag[0] if typeflag else 0}"
            )
        kind = "directory" if typeflag == b"5" else "file"
        header_path = _header_name(block)
        if self._path_override is not None:
            override = self._path_override
            self._path_override = None
            validate_member_path(header_path, kind=kind)
            path = validate_member_path(override, kind=kind)
        else:
            path = validate_member_path(header_path, kind=kind)
        _validate_mode(mode, path, kind)
        if kind == "directory" and size != 0:
            raise MalformedTarError(
                f"directory tar member has non-zero size: '{_display(path)}'"
            )
        if size > 0o77777777777:
            raise MalformedTarError(
                f"tar member size field overflow: '{_display(path)}'"
            )
        self._metadata_pending_entry = False
        self.members += 1
        out.extend(block)
        if kind == "file":
            self._remaining_payload = 0
            self._pending_data = ((size + BLOCK_SIZE - 1) // BLOCK_SIZE) * BLOCK_SIZE

    def feed(self, data: bytes) -> bytes:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("tar stream chunks must be bytes")
        self._buffer.extend(data)
        out = bytearray()
        while True:
            if self._pending_data:
                if not self._buffer:
                    break
                take = min(len(self._buffer), self._pending_data)
                chunk = bytes(self._buffer[:take])
                del self._buffer[:take]
                if self._metadata_buffer is not None:
                    payload_take = min(take, self._remaining_payload)
                    if payload_take:
                        self._metadata_buffer.extend(chunk[:payload_take])
                        self._remaining_payload -= payload_take
                    if len(self._metadata_buffer) > MAX_METADATA_BYTES:
                        raise MalformedTarError("tar metadata too large")
                out.extend(chunk)
                self._pending_data -= take
                if self._pending_data == 0:
                    self._finish_pending_data()
                continue
            if self._ended:
                if len(self._buffer) < BLOCK_SIZE:
                    break
                block = bytes(self._buffer[:BLOCK_SIZE])
                del self._buffer[:BLOCK_SIZE]
                if block != _ZERO_BLOCK:
                    raise MalformedTarError(
                        "nonzero data after tar end-of-archive marker"
                    )
                out.extend(block)
                continue
            if len(self._buffer) < BLOCK_SIZE:
                break
            block = bytes(self._buffer[:BLOCK_SIZE])
            del self._buffer[:BLOCK_SIZE]
            if block == _ZERO_BLOCK:
                if (
                    self._path_override is not None
                    or self._metadata_buffer is not None
                    or self._metadata_pending_entry
                ):
                    raise MalformedTarError(
                        "tar metadata header is not followed by an entry"
                    )
                self._zero_blocks += 1
                if self._zero_blocks >= 2:
                    self._ended = True
                out.extend(block)
                continue
            if self._zero_blocks:
                raise MalformedTarError(
                    "nonzero block after tar end-of-archive marker"
                )
            self._handle_header(block, out)
        return bytes(out)

    def finish(self) -> bytes:
        if self._pending_data or self._metadata_buffer is not None:
            raise MalformedTarError("truncated tar stream: incomplete member data")
        if self._path_override is not None or self._metadata_pending_entry:
            raise MalformedTarError("tar metadata header is not followed by an entry")
        if self._buffer:
            raise MalformedTarError("truncated tar stream: incomplete header block")
        if not self._ended:
            raise MalformedTarError(
                "truncated tar stream: missing end-of-archive marker"
            )
        return b""


def validate_tar_bytes(data: bytes) -> int:
    """Validate a complete in-memory tar payload and return its member count."""
    validator = TarStreamValidator()
    validator.feed(data)
    validator.finish()
    return validator.members


def _shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


def build_extract_command(destination: str, *, parents: bool = True) -> str:
    """Build the fixed remote tar extraction command.

    ``destination`` is shell-quoted as data and never interpolated as syntax.
    The tar flags are fixed and cannot be overridden by a caller.
    """
    if not isinstance(destination, str) or not destination:
        raise TarStreamError("remote destination path is required")
    if "\x00" in destination:
        raise UnsafeTarError("unsafe remote destination path")
    quoted = _shell_quote(destination)
    extract = (
        "exec tar --no-same-owner --no-same-permissions --no-overwrite-dir "
        f"-xf - --directory={quoted}"
    )
    if parents:
        return f"mkdir -p -- {quoted} && {extract}"
    return extract


def _bounded_stderr(data: bytes | bytearray) -> str:
    text = bytes(data).decode("utf-8", errors="replace")
    cleaned = "".join(ch if ch.isprintable() else " " for ch in text)
    cleaned = " ".join(cleaned.split())
    if len(cleaned) > PUBLIC_DETAIL_CHARS:
        cleaned = cleaned[: PUBLIC_DETAIL_CHARS - 3].rstrip() + "..."
    return cleaned


def _remote_failure_message(exit_status: Any, stderr: bytes | bytearray) -> str:
    message = "remote tar extraction failed"
    if isinstance(exit_status, int) and not isinstance(exit_status, bool):
        message += f" (exit status {exit_status})"
    detail = _bounded_stderr(stderr)
    if detail:
        message += f": {detail}"
    return message


async def _drain_reader(
    reader: Any, keep: bytearray | None, keep_limit: int
) -> None:
    if reader is None:
        return
    while True:
        try:
            chunk = await reader.read(4096)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - best effort output drain
            return
        if not chunk:
            return
        if isinstance(chunk, str):
            chunk = chunk.encode("utf-8", errors="replace")
        if keep is not None:
            keep.extend(chunk)
            overflow = len(keep) - keep_limit
            if overflow > 0:
                del keep[:overflow]


def _split_chunk(chunk: Any, chunk_size: int) -> list[bytes]:
    if isinstance(chunk, str):
        chunk = chunk.encode("utf-8")
    if not isinstance(chunk, (bytes, bytearray, memoryview)):
        raise TarStreamError("tar stream chunk is not bytes")
    data = bytes(chunk)
    if not data:
        return []
    if len(data) <= chunk_size:
        return [data]
    return [data[offset : offset + chunk_size] for offset in range(0, len(data), chunk_size)]


async def _iter_source_chunks(source: Any, chunk_size: int) -> AsyncIterator[bytes]:
    if isinstance(source, (bytes, bytearray, memoryview)):
        for piece in _split_chunk(source, chunk_size):
            yield piece
        return
    if hasattr(source, "readany"):
        while True:
            chunk = await source.readany()
            if not chunk:
                return
            for piece in _split_chunk(chunk, chunk_size):
                yield piece
    if hasattr(source, "__aiter__"):
        async for chunk in source:
            for piece in _split_chunk(chunk, chunk_size):
                yield piece
        return
    read = getattr(source, "read", None)
    if read is not None:
        while True:
            chunk = read(chunk_size)
            if hasattr(chunk, "__await__"):
                chunk = await chunk
            if not chunk:
                return
            for piece in _split_chunk(chunk, chunk_size):
                yield piece
    for chunk in source:  # type: ignore[union-attr]
        for piece in _split_chunk(chunk, chunk_size):
            yield piece


async def close_process(process: Any, *, grace: float = PROCESS_CLOSE_GRACE) -> None:
    """Best-effort kill/close cleanup for one SSH exec process."""
    wait_closed = getattr(process, "wait_closed", None)
    stdin = getattr(process, "stdin", None)
    if getattr(process, "exit_status", None) is None:
        # An unfinished remote process must not keep waiting for input after a
        # malformed/truncated stream, cancellation or size overflow.
        kill = getattr(process, "kill", None)
        if callable(kill):
            with contextlib.suppress(Exception):
                kill()
        else:
            terminate = getattr(process, "terminate", None)
            if callable(terminate):
                with contextlib.suppress(Exception):
                    terminate()
        if stdin is not None:
            close_stdin = getattr(stdin, "close", None)
            if callable(close_stdin):
                with contextlib.suppress(Exception):
                    close_stdin()
        if callable(wait_closed):
            with contextlib.suppress(Exception):
                await asyncio.wait_for(wait_closed(), grace)
    close = getattr(process, "close", None)
    if callable(close):
        with contextlib.suppress(Exception):
            close()
    if callable(wait_closed):
        with contextlib.suppress(Exception):
            await asyncio.wait_for(wait_closed(), grace)


async def stream_tar_to_process(
    process: Any,
    source: Any,
    *,
    max_bytes: int | None = None,
    content_length: int | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    stderr_limit: int = MAX_STDERR_BYTES,
) -> TarUploadResult:
    """Validate *source* and stream it into a remote tar process stdin."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if max_bytes is not None and content_length is not None and content_length > max_bytes:
        raise TarUploadTooLarge()
    stdin = getattr(process, "stdin", None)
    if stdin is None:
        raise TarRemoteError("remote tar process has no stdin")
    validator = TarStreamValidator()
    stderr_tail = bytearray()
    tasks: list[asyncio.Task[Any]] = []
    stdout = getattr(process, "stdout", None)
    stderr = getattr(process, "stderr", None)
    if stdout is not None:
        tasks.append(asyncio.create_task(_drain_reader(stdout, None, stderr_limit)))
    if stderr is not None:
        tasks.append(
            asyncio.create_task(_drain_reader(stderr, stderr_tail, stderr_limit))
        )
    total = 0
    write_error: BaseException | None = None

    async def _await_completion() -> None:
        if tasks:
            await asyncio.gather(*tasks)
        wait_closed = getattr(process, "wait_closed", None)
        if callable(wait_closed):
            await wait_closed()

    source_iter = _iter_source_chunks(source, chunk_size)
    try:
        try:
            async for piece in source_iter:
                total += len(piece)
                if max_bytes is not None and total > max_bytes:
                    raise TarUploadTooLarge()
                approved = validator.feed(piece)
                if not approved:
                    continue
                try:
                    stdin.write(approved)
                    drain = getattr(stdin, "drain", None)
                    if callable(drain):
                        await drain()
                except (BrokenPipeError, ConnectionError, OSError, EOFError) as exc:
                    write_error = exc
                    break
        except (TarUploadTooLarge, TarStreamError, asyncio.CancelledError):
            raise
        except Exception as exc:  # noqa: BLE001 - client body/read failure
            if getattr(exc, "status", None) == 413:
                raise TarUploadTooLarge() from exc
            raise TarStreamError("tar upload body could not be read") from exc
        if write_error is None:
            trailing = validator.finish()
            if trailing:
                stdin.write(trailing)
                drain = getattr(stdin, "drain", None)
                if callable(drain):
                    await drain()
            if content_length is not None and total != content_length:
                raise MalformedTarError(
                    "tar upload body length does not match Content-Length"
                )
            write_eof = getattr(stdin, "write_eof", None)
            if callable(write_eof):
                with contextlib.suppress(OSError, ConnectionError):
                    write_eof()
            else:
                close = getattr(stdin, "close", None)
                if callable(close):
                    with contextlib.suppress(OSError, ConnectionError):
                        close()
        await _await_completion()
        exit_status = getattr(process, "exit_status", None)
        if write_error is not None:
            raise TarRemoteError(
                _remote_failure_message(exit_status, stderr_tail)
            )
        if exit_status != 0:
            raise TarRemoteError(
                _remote_failure_message(exit_status, stderr_tail)
            )
        return TarUploadResult(bytes=total, members=validator.members)
    except BaseException:
        aclose = getattr(source_iter, "aclose", None)
        if callable(aclose):
            with contextlib.suppress(Exception):
                await aclose()
        for task in tasks:
            if not task.done():
                task.cancel()
        await close_process(process)
        if tasks:
            with contextlib.suppress(Exception):
                await asyncio.gather(*tasks, return_exceptions=True)
        raise
