# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Hidden terminal prompt for a per-request second factor."""

from __future__ import annotations

import os
import select
import termios
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager


class FactorPromptError(RuntimeError):
    """The operator could not be prompted for a second factor."""


_CANCEL_CLEANUP_TIMEOUT = 1.0


class FactorPromptCancellation:
    """Cancel an in-flight hidden prompt from another thread.

    ``cancel`` is safe before, during or after ``prompt_factor``.  When a
    prompt already disabled terminal echo, ``cancel`` waits up to
    ``_CANCEL_CLEANUP_TIMEOUT`` seconds for that prompt to restore the saved
    termios attributes and close the tty fd.
    """

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._cancelled = False
        self._waking = False
        self._wakeup: Callable[[], None] | None = None
        self._idle = threading.Event()
        self._idle.set()

    @property
    def cancelled(self) -> bool:
        with self._condition:
            return self._cancelled

    def cancel(self) -> None:
        with self._condition:
            first = not self._cancelled
            self._cancelled = True
            wakeup = self._wakeup if first else None
            if wakeup is not None:
                self._waking = True
        if wakeup is not None:
            try:
                wakeup()
            finally:
                with self._condition:
                    self._waking = False
                    self._condition.notify_all()
        self._idle.wait(_CANCEL_CLEANUP_TIMEOUT)

    def _enter(self, wakeup: Callable[[], None]) -> bool:
        with self._condition:
            if self._cancelled:
                return False
            self._wakeup = wakeup
            self._idle.clear()
            return True

    def _detach_wakeup(self) -> None:
        with self._condition:
            while self._waking:
                self._condition.wait()
            self._wakeup = None

    def _leave(self) -> None:
        with self._condition:
            self._idle.set()


_prompt_cancellation = threading.local()


@contextmanager
def prompt_cancellation(cancellation: FactorPromptCancellation) -> Iterator[None]:
    """Make ``prompt_factor`` honour ``cancellation`` on this thread."""
    previous = getattr(_prompt_cancellation, "handle", None)
    _prompt_cancellation.handle = cancellation
    try:
        yield
    finally:
        _prompt_cancellation.handle = previous


def _active_cancellation() -> FactorPromptCancellation | None:
    handle = getattr(_prompt_cancellation, "handle", None)
    return handle if isinstance(handle, FactorPromptCancellation) else None


def _open_controlling_terminal() -> int:
    """Open ``/dev/tty`` and confirm it is a terminal.

    Opening ``/dev/tty`` fails when the process has no controlling terminal;
    there is no stdin fallback because stdin may be a pipe or an echoed
    non-terminal file.
    """
    try:
        fd = os.open("/dev/tty", os.O_RDWR | os.O_NOCTTY)
    except OSError as exc:
        raise FactorPromptError(
            "--2fa requires a controlling terminal; the token is not read from "
            "stdin or a pipe"
        ) from exc
    try:
        if not os.isatty(fd):
            raise FactorPromptError(
                "--2fa requires a controlling terminal; the token is not read "
                "from a non-terminal file"
            )
    except BaseException:
        os.close(fd)
        raise
    return fd


def _read_hidden_line(fd: int) -> str:
    chunks = bytearray()
    while True:
        try:
            chunk = os.read(fd, 1)
        except InterruptedError:
            continue
        if not chunk:
            if not chunks:
                raise EOFError
            break
        if chunk in (b"\n", b"\r"):
            break
        chunks.extend(chunk)
    try:
        return chunks.decode("utf-8")
    except UnicodeDecodeError:
        raise FactorPromptError("invalid 2FA token encoding") from None


def _drain_wakeup(wake_fd: int) -> None:
    while True:
        try:
            ready, _, _ = select.select([wake_fd], [], [], 0)
        except OSError:
            return
        if wake_fd not in ready:
            return
        try:
            chunk = os.read(wake_fd, 1024)
        except (BlockingIOError, InterruptedError, OSError):
            return
        if not chunk:
            return


def _read_hidden_line_cancellable(
    fd: int,
    wake_fd: int,
    cancellation: FactorPromptCancellation,
) -> str:
    chunks = bytearray()
    while True:
        if cancellation.cancelled:
            _drain_wakeup(wake_fd)
            raise FactorPromptError("2FA prompt cancelled")
        try:
            ready, _, _ = select.select([fd, wake_fd], [], [])
        except InterruptedError:
            continue
        except OSError as exc:
            raise FactorPromptError("could not read hidden 2FA input") from exc
        if wake_fd in ready:
            _drain_wakeup(wake_fd)
            raise FactorPromptError("2FA prompt cancelled")
        if cancellation.cancelled:
            _drain_wakeup(wake_fd)
            raise FactorPromptError("2FA prompt cancelled")
        if fd not in ready:
            continue
        try:
            chunk = os.read(fd, 1)
        except InterruptedError:
            continue
        except BlockingIOError:
            continue
        except OSError as exc:
            raise FactorPromptError("could not read hidden 2FA input") from exc
        if not chunk:
            if not chunks:
                raise EOFError
            break
        if chunk in (b"\n", b"\r"):
            break
        chunks.extend(chunk)
    try:
        return chunks.decode("utf-8")
    except UnicodeDecodeError:
        raise FactorPromptError("invalid 2FA token encoding") from None


def _make_nonblocking(fd: int) -> bool:
    try:
        if not os.get_blocking(fd):
            return False
        os.set_blocking(fd, False)
    except (AttributeError, OSError):
        return False
    return True


def _write_all_cancellable(
    fd: int,
    data: bytes,
    wake_fd: int,
    cancellation: FactorPromptCancellation,
) -> None:
    view = memoryview(data)
    offset = 0
    while offset < len(view):
        if cancellation.cancelled:
            _drain_wakeup(wake_fd)
            raise FactorPromptError("2FA prompt cancelled")
        try:
            readable, writable, _ = select.select([wake_fd], [fd], [])
        except InterruptedError:
            continue
        except OSError as exc:
            raise FactorPromptError("could not read hidden 2FA input") from exc
        if wake_fd in readable:
            _drain_wakeup(wake_fd)
            raise FactorPromptError("2FA prompt cancelled")
        if cancellation.cancelled:
            _drain_wakeup(wake_fd)
            raise FactorPromptError("2FA prompt cancelled")
        if fd not in writable:
            continue
        try:
            written = os.write(fd, view[offset:])
        except InterruptedError:
            continue
        except BlockingIOError:
            continue
        except OSError as exc:
            raise FactorPromptError("could not read hidden 2FA input") from exc
        if written <= 0:
            raise FactorPromptError("could not read hidden 2FA input")
        offset += written


def _wakeup_writer(fd: int) -> Callable[[], None]:
    def _wake() -> None:
        try:
            os.write(fd, b"\0")
        except OSError:
            pass

    return _wake


def prompt_factor(prompt: str = "2FA token: ") -> str:
    """Read a second factor from the controlling terminal without echoing it.

    The token is never accepted on the command line or read from a pipe.  A
    process without a controlling terminal is rejected instead of falling back
    to echoed input.  ``sys.stdin`` is never inspected, so a missing or closed
    stdin cannot leak ``AttributeError``, ``ValueError`` or ``OSError`` past
    ``FactorPromptError``.  Echo is disabled and verified before any token is
    read.  Inside ``prompt_cancellation`` a helper thread can wake the read and
    cancel the prompt while echo is restored before the descriptor is closed.
    """
    cancellation = _active_cancellation()
    if cancellation is not None and cancellation.cancelled:
        raise FactorPromptError("2FA prompt cancelled")
    fd = _open_controlling_terminal()
    wake_r: int | None = None
    wake_w: int | None = None
    registered = False
    restore_blocking = False
    try:
        if cancellation is not None and cancellation.cancelled:
            raise FactorPromptError("2FA prompt cancelled")
        try:
            original_attrs = termios.tcgetattr(fd)
        except (OSError, termios.error) as exc:
            raise FactorPromptError(
                "could not configure hidden terminal input"
            ) from exc

        hidden_attrs = [*original_attrs]
        hidden_attrs[3] &= ~(termios.ECHO | termios.ECHONL)
        try:
            if cancellation is not None:
                try:
                    wake_r, wake_w = os.pipe()
                except OSError as exc:
                    raise FactorPromptError(
                        "could not configure hidden terminal input"
                    ) from exc
                registered = cancellation._enter(_wakeup_writer(wake_w))
                if not registered or cancellation.cancelled:
                    raise FactorPromptError("2FA prompt cancelled")
            termios.tcsetattr(fd, termios.TCSANOW, hidden_attrs)
            effective_attrs = termios.tcgetattr(fd)
            if effective_attrs[3] & (termios.ECHO | termios.ECHONL):
                raise FactorPromptError("could not disable terminal echo")
            if cancellation is None:
                os.write(fd, prompt.encode("utf-8"))
                factor = _read_hidden_line(fd)
                os.write(fd, b"\n")
            else:
                assert wake_r is not None
                restore_blocking = _make_nonblocking(fd)
                _write_all_cancellable(
                    fd, prompt.encode("utf-8"), wake_r, cancellation
                )
                factor = _read_hidden_line_cancellable(fd, wake_r, cancellation)
                _write_all_cancellable(fd, b"\n", wake_r, cancellation)
        except (EOFError, KeyboardInterrupt):
            raise FactorPromptError("2FA prompt cancelled") from None
        except FactorPromptError:
            raise
        except (OSError, termios.error) as exc:
            raise FactorPromptError("could not read hidden 2FA input") from exc
        finally:
            try:
                termios.tcsetattr(fd, termios.TCSANOW, original_attrs)
            except (OSError, termios.error):
                pass
            if restore_blocking:
                try:
                    os.set_blocking(fd, True)
                except OSError:
                    pass
    finally:
        try:
            os.close(fd)
        finally:
            if registered and cancellation is not None:
                cancellation._detach_wakeup()
            try:
                for wake_fd in (wake_r, wake_w):
                    if wake_fd is not None:
                        try:
                            os.close(wake_fd)
                        except OSError:
                            pass
            finally:
                if registered and cancellation is not None:
                    cancellation._leave()

    if not factor:
        raise FactorPromptError("no 2FA token supplied")
    return factor
