# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Gateway receiving-boundary adapters and sanitized error mapping.

``parse_gateway_request`` validates a decoded JSON request body against a
boundary model and raises :class:`BoundaryError` without swallowing failures.
The remaining helpers translate that failure into the gateway's existing
structured error contract: code ``invalid_request`` (HTTP 400) with the same
flat ``{"code", "message", "correlation_id"}`` payload produced by
``gateway._structured_error``.  Field paths are included in the human-readable
message; submitted values are never echoed.  No helper performs I/O or logs
raw request bodies.
"""

from __future__ import annotations

from typing import TypeVar

from pydantic import BaseModel, ValidationError

from .schemas.base import BoundaryError, field_issues
from .slurm_policy import PolicyError

ModelT = TypeVar("ModelT", bound=BaseModel)

_MAX_MESSAGE_ISSUES = 8
_MAX_MESSAGE_CHARS = 1000
_MAX_LOC_CHARS = 256
_MAX_MSG_CHARS = 256


def _truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    if limit <= 3:
        return text[:limit]
    return text[: limit - 3] + "..."


def parse_gateway_request(
    model: type[ModelT], raw: object, boundary: str
) -> ModelT:
    """Validate a gateway JSON request against *model*.

    Raises :class:`BoundaryError` with bounded, input-free :class:`FieldIssue`
    entries.  Pydantic's discriminated-union tag message is replaced by
    :func:`compute_mcp.schemas.base.field_issues` so submitted tags are never
    echoed.
    """
    try:
        return model.model_validate(raw)
    except ValidationError as exc:
        raise BoundaryError(boundary, field_issues(exc)) from None


def boundary_error_message(
    exc: BoundaryError, *, max_items: int = _MAX_MESSAGE_ISSUES
) -> str:
    """Render a bounded, value-free summary that names each failing field path.

    Each field path and message is truncated and the complete rendered message
    is capped at :data:`_MAX_MESSAGE_CHARS`; submitted values are never read.
    """
    parts: list[str] = []
    for issue in exc.issues[:max_items]:
        loc = _truncate(issue["loc"] or "<body>", _MAX_LOC_CHARS)
        msg = _truncate(issue["msg"], _MAX_MSG_CHARS)
        type_name = _truncate(issue["type"], _MAX_LOC_CHARS)
        parts.append(f"{loc}: {msg} [{type_name}]")
    remaining = len(exc.issues) - max_items
    if remaining > 0:
        parts.append(f"+{remaining} more issue(s)")
    detail = "; ".join(parts) if parts else "request validation failed"
    message = f"{exc.boundary}: invalid request ({detail})"
    return _truncate(message, _MAX_MESSAGE_CHARS)


def gateway_error_payload(exc: BoundaryError) -> dict[str, str]:
    """Return the gateway error body fields for a boundary failure.

    The gateway middleware adds ``correlation_id`` and the HTTP status exactly
    as it does for an existing ``PolicyError("invalid_request", ...)``; no new
    envelope or field is introduced.
    """
    return {
        "code": "invalid_request",
        "message": boundary_error_message(exc),
    }


def boundary_to_policy_error(exc: BoundaryError) -> PolicyError:
    """Translate a boundary failure into the gateway's existing policy error."""
    payload = gateway_error_payload(exc)
    return PolicyError(payload["code"], payload["message"])


__all__ = [
    "boundary_error_message",
    "boundary_to_policy_error",
    "gateway_error_payload",
    "parse_gateway_request",
]
