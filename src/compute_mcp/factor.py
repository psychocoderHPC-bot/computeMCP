# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Hidden terminal prompt for a per-request second factor."""

from __future__ import annotations

import os
import termios


class FactorPromptError(RuntimeError):
    """The operator could not be prompted for a second factor."""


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


def prompt_factor(prompt: str = "2FA token: ") -> str:
    """Read a second factor from the controlling terminal without echoing it.

    The token is never accepted on the command line or read from a pipe.  A
    process without a controlling terminal is rejected instead of falling back
    to echoed input.  ``sys.stdin`` is never inspected, so a missing or closed
    stdin cannot leak ``AttributeError``, ``ValueError`` or ``OSError`` past
    ``FactorPromptError``.  Echo is disabled and verified before any token is
    read.
    """
    fd = _open_controlling_terminal()
    try:
        try:
            original_attrs = termios.tcgetattr(fd)
        except (OSError, termios.error) as exc:
            raise FactorPromptError(
                "could not configure hidden terminal input"
            ) from exc

        hidden_attrs = [*original_attrs]
        hidden_attrs[3] &= ~(termios.ECHO | termios.ECHONL)
        try:
            termios.tcsetattr(fd, termios.TCSANOW, hidden_attrs)
            effective_attrs = termios.tcgetattr(fd)
            if effective_attrs[3] & (termios.ECHO | termios.ECHONL):
                raise FactorPromptError("could not disable terminal echo")
            os.write(fd, prompt.encode("utf-8"))
            factor = _read_hidden_line(fd)
            os.write(fd, b"\n")
        except (EOFError, KeyboardInterrupt):
            raise FactorPromptError("2FA prompt cancelled") from None
        except FactorPromptError:
            raise
        except (OSError, termios.error) as exc:
            raise FactorPromptError("could not read hidden 2FA input") from exc
        finally:
            try:
                termios.tcsetattr(fd, termios.TCSADRAIN, original_attrs)
            except (OSError, termios.error):
                pass
    finally:
        os.close(fd)

    if not factor:
        raise FactorPromptError("no 2FA token supplied")
    return factor
