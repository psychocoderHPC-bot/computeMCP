# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared Pydantic boundary configuration and validation error mapping.

The models in this package sit on trust boundaries: MCP tool arguments,
gateway JSON requests, configuration records and parsed text values.  Their
constructors and validators are pure: they never perform I/O, network access,
environment reads or authentication.

Error messages are part of the public boundary contract.  Pydantic core error
messages are templates that do not include the submitted input, and project
validators in this package raise static messages that never interpolate user
values.  Pydantic's discriminated-union tag error is the known exception
because its default message embeds the supplied tag; :func:`field_issues`
replaces that message with a static one.  :func:`to_issue` additionally
redacts a message when it detects the supplied value (or its ``repr``) and can
be used by callers that have the original value available.
"""

from __future__ import annotations

import re
from typing import Final, TypeVar, TypedDict

from pydantic import BaseModel, ConfigDict, ValidationError

MAX_ISSUES: Final[int] = 50
MAX_LOC_LENGTH: Final[int] = 200
MAX_MSG_LENGTH: Final[int] = 500

_UNION_TAG_MSG_RE = re.compile(r"Input tag '")
_SAFE_UNION_TAG_MSG = "Input is not one of the allowed variants"
_REDACTED_MSG = "Input value is not accepted"
_NO_VALUE: Final[object] = object()

ModelT = TypeVar("ModelT", bound=BaseModel)


class ClosedRequest(BaseModel):
    """Closed JSON/HTTP request model: unknown keys rejected, strict scalars, defaults validated."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        validate_default=True,
        frozen=True,
    )


class ParsedTextRequest(BaseModel):
    """Boundary model for values parsed from text (CLI args, env vars) before canonical typing."""

    model_config = ConfigDict(
        extra="forbid",
        strict=False,
        validate_default=True,
        frozen=True,
    )


class ForwardResponse(BaseModel):
    """Forward-compatible response model: unknown keys ignored, never side-effecting."""

    model_config = ConfigDict(
        extra="ignore",
        validate_default=True,
        frozen=True,
    )


class FieldIssue(TypedDict):
    """One sanitized validation issue at a dotted field location."""

    loc: str
    type: str
    msg: str


class BoundaryError(Exception):
    """A boundary validation failure carrying sanitized field issues."""

    boundary: str
    issues: list[FieldIssue]

    def __init__(self, boundary: str, issues: list[FieldIssue]) -> None:
        self.boundary = boundary
        self.issues = list(issues)
        super().__init__(
            f"{boundary}: {len(self.issues)} validation issue(s)"
        )


def _sanitize_message(msg: str, type_: str) -> str:
    """Return a message that cannot echo the submitted input."""
    if type_ == "union_tag_invalid" or _UNION_TAG_MSG_RE.search(msg):
        return _SAFE_UNION_TAG_MSG
    return msg


def _message_embeds_value(msg: str, value: object) -> bool:
    candidates: list[str] = []
    try:
        rendered = str(value)
    except Exception:
        rendered = ""
    if rendered:
        candidates.append(rendered)
    try:
        represented = repr(value)
    except Exception:
        represented = ""
    if represented and represented not in candidates:
        candidates.append(represented)
    return any(candidate in msg for candidate in candidates)


def to_issue(
    value: object, *, loc: str, type_: str, msg: str
) -> FieldIssue:
    """Build a bounded, sanitized issue, redacting a message embedding ``value``.

    Location and message strings are truncated to :data:`MAX_LOC_LENGTH` and
    :data:`MAX_MSG_LENGTH` characters so a caller-chosen unknown field name
    cannot produce an unbounded error.
    """
    safe_msg = _sanitize_message(msg, type_)
    if value is not _NO_VALUE and _message_embeds_value(safe_msg, value):
        safe_msg = _REDACTED_MSG
    return {
        "loc": loc[:MAX_LOC_LENGTH],
        "type": type_,
        "msg": safe_msg[:MAX_MSG_LENGTH],
    }


def field_issues(exc: ValidationError) -> list[FieldIssue]:
    """Map a Pydantic validation error to bounded, input-free field issues.

    Location components are joined with ``.`` and non-string components
    (sequence indexes, union tags) are stringified.  At most
    :data:`MAX_ISSUES` issues are returned; each location and message is
    truncated as described in :func:`to_issue`.
    """
    details = exc.errors(
        include_url=False,
        include_input=False,
        include_context=False,
    )
    issues: list[FieldIssue] = []
    for detail in details[:MAX_ISSUES]:
        loc = ".".join(str(part) for part in detail["loc"])
        issues.append(
            to_issue(
                _NO_VALUE,
                loc=loc,
                type_=detail["type"],
                msg=detail["msg"],
            )
        )
    return issues


def parse_closed(
    model: type[ModelT], data: object, boundary: str
) -> ModelT:
    """Validate closed JSON/HTTP input and raise :class:`BoundaryError`."""
    try:
        return model.model_validate(data)
    except ValidationError as exc:
        raise BoundaryError(boundary, field_issues(exc)) from None


def parse_text(model: type[ModelT], data: object, boundary: str) -> ModelT:
    """Validate text-parsed input and raise :class:`BoundaryError`."""
    try:
        return model.model_validate(data)
    except ValidationError as exc:
        raise BoundaryError(boundary, field_issues(exc)) from None


__all__ = [
    "BoundaryError",
    "ClosedRequest",
    "FieldIssue",
    "ForwardResponse",
    "MAX_ISSUES",
    "MAX_LOC_LENGTH",
    "MAX_MSG_LENGTH",
    "ParsedTextRequest",
    "field_issues",
    "parse_closed",
    "parse_text",
    "to_issue",
]
