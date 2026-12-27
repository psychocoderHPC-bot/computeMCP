# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Private bash shell-integration markers for persistent PTY sessions.

The wrapper rcfile installed by :func:`build_bash_wrapper_script` emits
private OSC sequences on the terminal output stream:

``ESC ] 6973 ; <token> ; <event> BEL``

Events are ``I`` (integration installed), ``B`` (a foreground command is
about to run, from ``PS0``) and ``D;<rc>`` (the shell prompt returned after a
command, with ``$?`` as decimal 0..255).  :class:`SessionMarkerParser` strips
these markers from the byte stream so they never reach callers; every other
byte, including unrelated OSC/CSI sequences and markers carrying a different
token, passes through unchanged.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

MARKER_OSC = 6973
ESC = b"\x1b"
BEL = b"\x07"
MARKER_INTRO = b"\x1b]" + str(MARKER_OSC).encode("ascii") + b";"

# Longest valid event payload is ``D;255``.  Bound how long a malformed
# prefix can be held while waiting for a terminator.
_MAX_EVENT_PAYLOAD = 32

_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]+")

MarkerKind = Literal["I", "B", "D"]


def _validate_token(token: str) -> None:
    if not isinstance(token, str) or not _TOKEN_RE.fullmatch(token):
        raise ValueError("session marker token must match [A-Za-z0-9_-]+")


@dataclass(frozen=True)
class MarkerEvent:
    """One parsed shell-integration marker."""

    kind: MarkerKind
    exit_status: int | None = None


def make_marker(
    token: str, kind: MarkerKind, exit_status: int | None = None
) -> bytes:
    """Encode one shell-integration marker for *token*."""
    _validate_token(token)
    token_bytes = token.encode("ascii")
    if kind == "D":
        if exit_status is None or not (0 <= exit_status <= 255):
            raise ValueError("D marker requires an exit status in 0..255")
        event = f"D;{exit_status}".encode("ascii")
    elif kind in ("I", "B"):
        if exit_status is not None:
            raise ValueError(f"{kind} marker takes no exit status")
        event = kind.encode("ascii")
    else:
        raise ValueError(f"unknown marker kind: {kind!r}")
    return MARKER_INTRO + token_bytes + b";" + event + BEL


def _parse_event(payload: bytes) -> MarkerEvent | None:
    if payload == b"I":
        return MarkerEvent("I")
    if payload == b"B":
        return MarkerEvent("B")
    if payload.startswith(b"D;"):
        status = payload[2:]
        if status.isdigit():
            value = int(status)
            if 0 <= value <= 255:
                return MarkerEvent("D", value)
    return None


class SessionMarkerParser:
    """Incrementally strip this session's markers from a PTY byte stream."""

    def __init__(self, token: str) -> None:
        _validate_token(token)
        self._prefix = MARKER_INTRO + token.encode("ascii") + b";"
        self._pending = bytearray()

    def feed(self, data: bytes) -> tuple[bytes, list[MarkerEvent]]:
        """Consume *data*, returning visible bytes and parsed marker events."""
        self._pending.extend(data)
        visible = bytearray()
        events: list[MarkerEvent] = []
        while self._pending:
            index = self._pending.find(ESC)
            if index < 0:
                visible.extend(self._pending)
                self._pending.clear()
                break
            if index > 0:
                visible.extend(self._pending[:index])
                del self._pending[:index]

            # ``_pending`` now starts with ESC.
            prefix_len = len(self._prefix)
            overlap = min(len(self._pending), prefix_len)
            if bytes(self._pending[:overlap]) == self._prefix[:overlap]:
                if len(self._pending) < prefix_len:
                    break
                bel = self._pending.find(
                    BEL, prefix_len, prefix_len + _MAX_EVENT_PAYLOAD + 1
                )
                if bel < 0:
                    if len(self._pending) <= prefix_len + _MAX_EVENT_PAYLOAD:
                        break
                    # Too long to be one of our markers: pass ESC through and
                    # rescan the remainder as ordinary output.
                    visible.append(self._pending[0])
                    del self._pending[0]
                    continue
                payload = bytes(self._pending[prefix_len:bel])
                event = _parse_event(payload)
                if event is not None:
                    events.append(event)
                # A marker carrying this session's token is always stripped,
                # including unknown future events.
                del self._pending[: bel + 1]
                continue

            # Not our prefix: emit ESC immediately and keep scanning.
            visible.append(self._pending[0])
            del self._pending[0]
        return bytes(visible), events

    def flush(self) -> bytes:
        """Return an unresolved tail as ordinary output at stream end."""
        tail = bytes(self._pending)
        self._pending.clear()
        return tail


def build_bash_wrapper_script(token: str) -> str:
    """Build the bash rcfile wrapper content for *token*.

    The script approximates a login-shell startup (``/etc/profile`` and the
    first existing of ``~/.bash_profile``, ``~/.bash_login``, ``~/.profile``)
    before installing ``PS0``/``PROMPT_COMMAND`` hooks on bash >= 4.4.  An
    array ``PROMPT_COMMAND`` (bash >= 5.1, including exported or readonly
    arrays) and a readonly ``PROMPT_COMMAND`` or ``PS0`` scalar are left
    untouched and emit no ``I`` marker so callers see integration as
    unavailable instead of risking a broken hook chain.  A writable scalar
    ``PROMPT_COMMAND`` is retained through a dispatcher that re-arms the hook
    whenever a prompt command rewrites or removes ``PROMPT_COMMAND``, so
    one-shot prompt hooks such as Apptainer's PS1 initializer cannot disable
    completion markers.
    """
    _validate_token(token)
    d_format = "\\033]6973;" + token + ";D;%s\\007"
    b_format = "\\033]6973;" + token + ";B\\007"
    i_format = "\\033]6973;" + token + ";I\\007"
    return (
        "# computeMCP bash shell-integration wrapper (per-session token).\n"
        "if [ -r /etc/profile ]; then . /etc/profile; fi\n"
        'if [ -r "${HOME-}/.bash_profile" ]; then\n'
        '  . "${HOME-}/.bash_profile"\n'
        'elif [ -r "${HOME-}/.bash_login" ]; then\n'
        '  . "${HOME-}/.bash_login"\n'
        'elif [ -r "${HOME-}/.profile" ]; then\n'
        '  . "${HOME-}/.profile"\n'
        "fi\n"
        "if [ \"${BASH_VERSINFO[0]:-0}\" -gt 4 ] || "
        "{ [ \"${BASH_VERSINFO[0]:-0}\" -eq 4 ] && "
        "[ \"${BASH_VERSINFO[1]:-0}\" -ge 4 ]; }; then\n"
        '  __cmcp_pc_decl=$(declare -p PROMPT_COMMAND 2>/dev/null) || __cmcp_pc_decl=""\n'
        '  __cmcp_pc_attrs="${__cmcp_pc_decl#declare -}"\n'
        '  __cmcp_pc_attrs="${__cmcp_pc_attrs%% *}"\n'
        '  __cmcp_ps0_decl=$(declare -p PS0 2>/dev/null) || __cmcp_ps0_decl=""\n'
        '  __cmcp_ps0_attrs="${__cmcp_ps0_decl#declare -}"\n'
        '  __cmcp_ps0_attrs="${__cmcp_ps0_attrs%% *}"\n'
        '  __cmcp_attrs="$__cmcp_pc_attrs $__cmcp_ps0_attrs"\n'
        "  unset __cmcp_pc_decl __cmcp_ps0_decl __cmcp_pc_attrs __cmcp_ps0_attrs\n"
        '  case "$__cmcp_attrs" in\n'
        "    *r*)\n"
        "      unset __cmcp_attrs\n"
        "      : # readonly PROMPT_COMMAND or PS0: leave hooks disabled\n"
        "      ;;\n"
        "    *[aA]*)\n"
        "      unset __cmcp_attrs\n"
        "      : # PROMPT_COMMAND is an array: leave hooks disabled\n"
        "      ;;\n"
        "    *)\n"
        "      unset __cmcp_attrs\n"
        '      __cmcp_prompt_user_command="${PROMPT_COMMAND-}"\n'
        "      export -n PROMPT_COMMAND 2>/dev/null || :\n"
        "      __cmcp_prompt_hook() {\n"
        "        local __cmcp_rc=$?\n"
        f"        printf '{d_format}' \"$__cmcp_rc\"\n"
        '        return "$__cmcp_rc"\n'
        "      }\n"
        "      __cmcp_set_prompt_command() {\n"
        '        if [ -n "${__cmcp_prompt_user_command-}" ]; then\n'
        '          __cmcp_prompt_command="__cmcp_prompt_hook\n${__cmcp_prompt_user_command}\n__cmcp_prompt_rearm"\n'
        "        else\n"
        '          __cmcp_prompt_command="__cmcp_prompt_hook\n__cmcp_prompt_rearm"\n'
        "        fi\n"
        '        PROMPT_COMMAND="${__cmcp_prompt_command}"\n'
        "      }\n"
        "      __cmcp_prompt_rearm() {\n"
        "        local __cmcp_rc=$?\n"
        '        local __cmcp_current="${PROMPT_COMMAND-}"\n'
        '        if [ "$__cmcp_current" != "${__cmcp_prompt_command-}" ]; then\n'
        '          __cmcp_prompt_user_command="$__cmcp_current"\n'
        '          case "$__cmcp_prompt_user_command" in\n'
        "            __cmcp_prompt_hook)\n"
        '              __cmcp_prompt_user_command=""\n'
        "              ;;\n"
        '            "__cmcp_prompt_hook\n"*)\n'
        '              __cmcp_prompt_user_command="${__cmcp_prompt_user_command#__cmcp_prompt_hook\n}"\n'
        "              ;;\n"
        "          esac\n"
        '          case "$__cmcp_prompt_user_command" in\n'
        '            *"\n__cmcp_prompt_rearm")\n'
        '              __cmcp_prompt_user_command="${__cmcp_prompt_user_command%\n__cmcp_prompt_rearm}"\n'
        "              ;;\n"
        "          esac\n"
        "          __cmcp_set_prompt_command\n"
        "        fi\n"
        '        return "$__cmcp_rc"\n'
        "      }\n"
        "      __cmcp_set_prompt_command\n"
        "      printf -v __cmcp_b_prefix "
        f"'{b_format}'\n"
        '      PS0="${__cmcp_b_prefix}${PS0-}"\n'
        "      unset __cmcp_b_prefix\n"
        f"      printf '{i_format}'\n"
        "      ;;\n"
        "  esac\n"
        "fi\n"
    )
