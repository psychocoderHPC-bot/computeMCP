# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Strict validation and canonicalization for Slurm placement filters.

Agent-facing placement overrides (``constraint``, ``exclude`` and
``nodelist``) are bounded native Slurm filters.  This module owns the exact
grammar shared by config validation, policy planning and helper parity:

- ``nodelist``/``exclude`` accept native Slurm hostlist syntax: comma-separated
  host names and bracketed numeric ranges (``gv[006-007]``) with optional
  range strides (``gv[00-08:2]``).  They are bounded to 512 bytes, 64 comma
  groups, 64 range items per bracket, 256 expanded nodes and a 128-byte literal
  host name.  Special tokens (``none``, ``(null)``, ``n/a``, ``unknown``),
  wildcards, empty groups and duplicate expanded names are rejected.  Values
  are expanded and canonicalized to a sorted comma-separated literal hostlist.
- ``constraint`` accepts a boolean feature expression over literal feature
  atoms using native Slurm ``&`` (AND), ``|`` (OR) and parentheses.  Negation
  (``!``/``~``), wildcards, counts (``*``), brackets, commas and whitespace are
  deliberately outside this managed grammar.  Queue placement modes decide
  whether overrides are accepted: ``allow`` accepts grammar-valid atoms and an
  explicit empty allowlist denies, ``allowlist`` requires listed atoms, and
  ``deny`` rejects overrides.
"""

from __future__ import annotations

import re

PLACEMENT_OVERRIDE_KEYS = ("constraint", "exclude", "nodelist")

MAX_PLACEMENT_VALUE_BYTES = 512
MAX_PLACEMENT_HOSTLIST_GROUPS = 64
MAX_PLACEMENT_RANGE_ITEMS = 64
MAX_PLACEMENT_HOSTLIST_NODES = 256
MAX_PLACEMENT_POLICY_ITEMS = 256
MAX_CONSTRAINT_EXPRESSION_DEPTH = 16

_NODE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_CONSTRAINT_ATOM_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:+-]{0,63}$")
_HOSTLIST_ALLOWED_RE = re.compile(r"^[A-Za-z0-9_.\[\],:-]+$")
_HOSTLIST_LITERAL_RE = re.compile(r"^[A-Za-z0-9_.-]$")
_DIGITS_RE = re.compile(r"^[0-9]{1,18}$")
_STRIDE_RE = re.compile(r"^[0-9]{1,6}$")
_SPECIAL_HOST_TOKENS = frozenset({"(null)", "none", "n/a", "unknown"})
# Operator-configured constraint values that can be safely wrapped and ANDed
# with an agent expression without nesting parentheses/brackets or relying on
# count/negation/legacy comma semantics.
_COMPOSABLE_OPERATOR_CONSTRAINT_RE = re.compile(
    r"^[A-Za-z0-9_.:/@+=%+-]+(?:[&|][A-Za-z0-9_.:/@+=%+-]+)*$"
)
_HELPER_CONSTRAINT_VALUE_RE = re.compile(
    r"^[A-Za-z0-9_./:@+,=%+*!~&|()\[\]-]{1,512}$"
)


class PlacementError(ValueError):
    """A placement value violates the bounded native-Slurm filter grammar."""


def _check_text_bounds(value: object, field: str) -> str:
    if not isinstance(value, str):
        raise PlacementError(f"{field} must be a string")
    if not value:
        raise PlacementError(f"{field} must not be empty")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise PlacementError(f"{field} must not contain control characters")
    if any(ch.isspace() for ch in value):
        raise PlacementError(f"{field} must not contain whitespace")
    if len(value.encode("utf-8")) > MAX_PLACEMENT_VALUE_BYTES:
        raise PlacementError(f"{field} exceeds {MAX_PLACEMENT_VALUE_BYTES} bytes")
    if value.startswith("-"):
        raise PlacementError(f"{field} must not start with '-'")
    return value


def validate_placement_atom(value: object, *, field: str = "constraint atom") -> str:
    """Validate a single approved constraint feature atom."""
    if not isinstance(value, str):
        raise PlacementError(f"{field} must be a string")
    if not value or len(value.encode("utf-8")) > 64:
        raise PlacementError(f"{field} is out of range")
    if not _CONSTRAINT_ATOM_RE.fullmatch(value):
        raise PlacementError(f"{field} is not a valid feature atom")
    return value


def validate_placement_node_name(
    value: object, *, field: str = "node name"
) -> str:
    """Validate one literal approved host name (no ranges or wildcards)."""
    if not isinstance(value, str):
        raise PlacementError(f"{field} must be a string")
    if not value or len(value.encode("utf-8")) > 128:
        raise PlacementError(f"{field} is out of range")
    if not _NODE_NAME_RE.fullmatch(value):
        raise PlacementError(f"{field} is not a valid literal host name")
    if value.lower() in _SPECIAL_HOST_TOKENS:
        raise PlacementError(f"{field} uses a reserved special token")
    return value


def _split_hostlist_groups(value: str) -> list[str]:
    groups: list[str] = []
    current: list[str] = []
    depth = 0
    for ch in value:
        if ch == "[":
            depth += 1
            if depth > 1:
                raise PlacementError("nested hostlist range")
            current.append(ch)
        elif ch == "]":
            if depth == 0:
                raise PlacementError("unmatched hostlist bracket")
            depth -= 1
            current.append(ch)
        elif ch == "," and depth == 0:
            group = "".join(current)
            if not group:
                raise PlacementError("empty hostlist group")
            groups.append(group)
            current = []
        else:
            current.append(ch)
    if depth != 0:
        raise PlacementError("unterminated hostlist range")
    group = "".join(current)
    if not group:
        raise PlacementError("empty hostlist group")
    groups.append(group)
    if len(groups) > MAX_PLACEMENT_HOSTLIST_GROUPS:
        raise PlacementError("too many hostlist groups")
    return groups


def _expand_bracket(content: str) -> list[str]:
    if not content:
        raise PlacementError("empty hostlist range")
    items = content.split(",")
    if len(items) > MAX_PLACEMENT_RANGE_ITEMS:
        raise PlacementError("too many hostlist range items")
    expanded: list[str] = []
    for item in items:
        if not item:
            raise PlacementError("empty hostlist range item")
        if ":" in item:
            item_text, _sep, stride_text = item.partition(":")
            if ":" in stride_text or not _STRIDE_RE.fullmatch(stride_text):
                raise PlacementError("invalid hostlist range stride")
            stride = int(stride_text)
            if stride <= 0:
                raise PlacementError("invalid hostlist range stride")
        else:
            item_text = item
            stride = 1
        if "-" in item_text:
            if item_text.count("-") != 1:
                raise PlacementError("invalid hostlist range")
            low, high = item_text.split("-", 1)
        else:
            if stride != 1:
                raise PlacementError("hostlist range stride requires a range")
            low = high = item_text
        if not _DIGITS_RE.fullmatch(low) or not _DIGITS_RE.fullmatch(high):
            raise PlacementError("invalid hostlist range")
        low_value = int(low)
        high_value = int(high)
        if low_value > high_value:
            raise PlacementError("descending hostlist range")
        count = (high_value - low_value) // stride + 1
        if len(expanded) + count > MAX_PLACEMENT_HOSTLIST_NODES:
            raise PlacementError("hostlist expands to too many nodes")
        width = (
            max(len(low), len(high))
            if (len(low) > 1 and low.startswith("0"))
            or (len(high) > 1 and high.startswith("0"))
            else 0
        )
        for number in range(low_value, high_value + 1, stride):
            text = str(number)
            if width:
                text = text.zfill(width)
            expanded.append(text)
    return expanded


def _expand_group(group: str) -> list[str]:
    if len(group) > 256:
        raise PlacementError("hostlist group too long")
    segments: list[list[str]] = []
    literal: list[str] = []
    index = 0
    while index < len(group):
        ch = group[index]
        if ch == "[":
            end = group.find("]", index + 1)
            if end == -1:
                raise PlacementError("unterminated hostlist range")
            content = group[index + 1 : end]
            if "[" in content or "]" in content:
                raise PlacementError("nested hostlist range")
            if literal:
                segments.append(["".join(literal)])
                literal = []
            segments.append(_expand_bracket(content))
            index = end + 1
        elif ch == "]":
            raise PlacementError("unmatched hostlist bracket")
        elif _HOSTLIST_LITERAL_RE.fullmatch(ch):
            literal.append(ch)
            index += 1
        else:
            raise PlacementError("invalid hostlist character")
    if literal:
        segments.append(["".join(literal)])
    if not segments:
        raise PlacementError("empty hostlist group")
    combinations = [""]
    for alternatives in segments:
        next_combinations: list[str] = []
        for prefix in combinations:
            for alternative in alternatives:
                next_combinations.append(prefix + alternative)
                if len(next_combinations) > MAX_PLACEMENT_HOSTLIST_NODES:
                    raise PlacementError("hostlist expands to too many nodes")
        combinations = next_combinations
    return combinations


def expand_hostlist(raw: object, *, field: str = "hostlist") -> tuple[str, ...]:
    """Validate a bounded native Slurm hostlist and return its expanded nodes.

    The returned tuple is sorted and de-duplicated only after duplicate
    expanded names have been rejected, giving a deterministic canonical form.
    """
    value = _check_text_bounds(raw, field)
    if value.lower() in _SPECIAL_HOST_TOKENS:
        raise PlacementError(f"{field} uses a reserved special token")
    if not _HOSTLIST_ALLOWED_RE.fullmatch(value):
        raise PlacementError(f"{field} contains invalid characters")
    groups = _split_hostlist_groups(value)
    seen: set[str] = set()
    expanded: list[str] = []
    for group in groups:
        for name in _expand_group(group):
            validate_placement_node_name(name, field=field)
            if name in seen:
                raise PlacementError(f"{field} contains duplicate nodes")
            seen.add(name)
            expanded.append(name)
            if len(expanded) > MAX_PLACEMENT_HOSTLIST_NODES:
                raise PlacementError("hostlist expands to too many nodes")
    return tuple(sorted(expanded))


def canonical_hostlist(raw: object, *, field: str = "hostlist") -> str:
    """Validate a hostlist and return its canonical literal comma list."""
    nodes = expand_hostlist(raw, field=field)
    canonical = ",".join(nodes)
    if len(canonical.encode("utf-8")) > MAX_PLACEMENT_VALUE_BYTES:
        raise PlacementError(f"{field} canonical form is too long")
    return canonical


def validate_constraint_expression(
    raw: object,
    allowed_atoms: frozenset[str] | tuple[str, ...] | set[str] | None,
    *,
    field: str = "constraint",
) -> str:
    """Validate a feature expression over approved atoms and return it.

    Grammar::

        expr    := or
        or      := and ( '|' and )*
        and     := unary ( '&' unary )*
        unary   := atom | '(' expr ')'
        atom    := [A-Za-z0-9][A-Za-z0-9_.:+-]{0,63}

    Parentheses may be nested up to 16 levels.  The expression string is
    returned unchanged so Slurm evaluates it with its native semantics.
    """
    value = _check_text_bounds(raw, field)
    tokens: list[object] = []
    index = 0
    while index < len(value):
        ch = value[index]
        if ch in "()&|":
            tokens.append(ch)
            index += 1
            continue
        start = index
        while index < len(value) and value[index] not in "()&|":
            index += 1
        atom = value[start:index]
        if not _CONSTRAINT_ATOM_RE.fullmatch(atom):
            raise PlacementError(f"{field} contains an invalid feature atom")
        if allowed_atoms is not None and atom not in allowed_atoms:
            raise PlacementError(f"{field} uses an unapproved feature atom")
        tokens.append(("atom", atom))
    if not tokens:
        raise PlacementError(f"{field} must not be empty")

    position = 0
    depth = 0

    def parse_or() -> None:
        nonlocal position
        parse_and()
        while position < len(tokens) and tokens[position] == "|":
            position += 1
            parse_and()

    def parse_and() -> None:
        nonlocal position
        parse_unary()
        while position < len(tokens) and tokens[position] == "&":
            position += 1
            parse_unary()

    def parse_unary() -> None:
        nonlocal position, depth
        if position >= len(tokens):
            raise PlacementError(f"{field} is incomplete")
        token = tokens[position]
        if token == "(":
            depth += 1
            if depth > MAX_CONSTRAINT_EXPRESSION_DEPTH:
                raise PlacementError(f"{field} parentheses are too deeply nested")
            position += 1
            parse_or()
            if position >= len(tokens) or tokens[position] != ")":
                raise PlacementError(f"{field} has an unclosed parenthesis")
            position += 1
            depth -= 1
        elif isinstance(token, tuple):
            position += 1
        else:
            raise PlacementError(f"{field} has an unexpected operator")

    parse_or()
    if position != len(tokens):
        raise PlacementError(f"{field} has an unexpected token")
    return value


def _max_parenthesis_depth(value: str) -> int:
    depth = 0
    maximum = 0
    for ch in value:
        if ch == "(":
            depth += 1
            if depth > maximum:
                maximum = depth
        elif ch == ")" and depth > 0:
            depth -= 1
    return maximum


def compose_constraint_with_operator(
    operator_constraint: object,
    agent_expression: str,
) -> str:
    """AND-combine an operator stage constraint with an agent expression.

    The operator value must already be a plain expression that can be wrapped
    for unambiguous native Slurm AND composition.  Parentheses, brackets,
    commas, counts, negation, whitespace and unapproved punctuation make the
    composition unrepresentable and are rejected rather than approximated.

    The wrapper adds five bytes and one parenthesis nesting level around the
    agent expression, so the agent expression's effective bounds are
    ``512 - len(operator) - 5`` bytes and ``15`` parenthesis levels.  Combined
    overflows are rejected with an explicit combined-limit error.
    """
    if not isinstance(operator_constraint, str):
        raise PlacementError("operator constraint must be a string")
    if not isinstance(agent_expression, str):
        raise PlacementError("agent constraint must be a string")
    if not operator_constraint or len(operator_constraint.encode("utf-8")) > MAX_PLACEMENT_VALUE_BYTES:
        raise PlacementError("operator constraint is not composable")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F or ch.isspace() for ch in operator_constraint):
        raise PlacementError("operator constraint is not composable")
    if not _COMPOSABLE_OPERATOR_CONSTRAINT_RE.fullmatch(operator_constraint):
        raise PlacementError("operator constraint is not composable")
    wrapper_bytes = len(operator_constraint.encode("utf-8")) + len("()&()")
    effective_agent_bytes = MAX_PLACEMENT_VALUE_BYTES - wrapper_bytes
    if (
        effective_agent_bytes <= 0
        or len(agent_expression.encode("utf-8")) > effective_agent_bytes
    ):
        raise PlacementError(
            "combined operator and agent constraint exceeds the "
            f"{MAX_PLACEMENT_VALUE_BYTES}-byte limit "
            f"(the operator wrapper uses {wrapper_bytes} bytes, leaving at most "
            f"{max(effective_agent_bytes, 0)} bytes for the agent expression)"
        )
    combined = f"({operator_constraint})&({agent_expression})"
    if _max_parenthesis_depth(combined) > MAX_CONSTRAINT_EXPRESSION_DEPTH:
        raise PlacementError(
            "combined operator and agent constraint parentheses exceed the "
            f"{MAX_CONSTRAINT_EXPRESSION_DEPTH}-level limit "
            "(the operator wrapper adds one level; the agent expression may "
            f"use at most {MAX_CONSTRAINT_EXPRESSION_DEPTH - 1} levels)"
        )
    if len(combined.encode("utf-8")) > MAX_PLACEMENT_VALUE_BYTES:
        raise PlacementError(
            "combined operator and agent constraint exceeds the "
            f"{MAX_PLACEMENT_VALUE_BYTES}-byte limit"
        )
    validate_rendered_constraint(combined)
    return combined


def _validate_constraint_structure(value: str, *, field: str) -> None:
    paren_depth = 0
    bracket_depth = 0
    segment: list[str] = []
    previous_operator = True

    def _flush() -> None:
        nonlocal previous_operator
        if not segment:
            return
        atom = "".join(segment)
        segment.clear()
        if len(atom.encode("utf-8")) > 64:
            raise PlacementError(f"{field} contains an oversized feature atom")
        if not re.fullmatch(r"[A-Za-z0-9_.:/@+=%+-]+", atom):
            raise PlacementError(f"{field} contains an invalid feature atom")
        previous_operator = False

    for index, ch in enumerate(value):
        if ch == "(":
            _flush()
            paren_depth += 1
            if paren_depth > MAX_CONSTRAINT_EXPRESSION_DEPTH:
                raise PlacementError(f"{field} parentheses are too deeply nested")
            previous_operator = True
        elif ch == ")":
            _flush()
            if paren_depth == 0:
                raise PlacementError(f"{field} has an unmatched parenthesis")
            paren_depth -= 1
            if value[index - 1 : index] == "(":
                raise PlacementError(f"{field} has an empty parenthesis group")
            previous_operator = False
        elif ch == "[":
            _flush()
            bracket_depth += 1
            if bracket_depth > MAX_CONSTRAINT_EXPRESSION_DEPTH:
                raise PlacementError(f"{field} brackets are too deeply nested")
            previous_operator = True
        elif ch == "]":
            _flush()
            if bracket_depth == 0:
                raise PlacementError(f"{field} has an unmatched bracket")
            bracket_depth -= 1
            if value[index - 1 : index] == "[":
                raise PlacementError(f"{field} has an empty bracket group")
            previous_operator = False
        elif ch in "&|,^":
            _flush()
            if previous_operator:
                raise PlacementError(f"{field} has a misplaced operator")
            previous_operator = True
        elif ch == "*":
            _flush()
            # Slurm feature counts use <feature>*<count>; the count is digits.
            count_start = index + 1
            count_end = count_start
            while count_end < len(value) and value[count_end].isdigit():
                count_end += 1
            if count_end == count_start:
                raise PlacementError(f"{field} has an invalid feature count")
            previous_operator = False
        elif ch in "!~":
            if not previous_operator:
                raise PlacementError(f"{field} has a misplaced negation")
            previous_operator = True
        else:
            segment.append(ch)
            previous_operator = False
    _flush()
    if paren_depth:
        raise PlacementError(f"{field} has an unclosed parenthesis")
    if bracket_depth:
        raise PlacementError(f"{field} has an unclosed bracket")
    if previous_operator:
        # Empty expression was handled earlier; a trailing operator is invalid.
        raise PlacementError(f"{field} has a trailing operator")


def validate_rendered_constraint(value: object, *, field: str = "constraint") -> str:
    """Validate a rendered/operator constraint token against helper syntax."""
    if not isinstance(value, str) or not value:
        raise PlacementError(f"{field} must be a non-empty string")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise PlacementError(f"{field} must not contain control characters")
    if not _HELPER_CONSTRAINT_VALUE_RE.fullmatch(value):
        raise PlacementError(f"{field} contains invalid characters")
    _validate_constraint_structure(value, field=field)
    return value


def validate_rendered_hostlist(value: object, *, field: str = "hostlist") -> str:
    """Validate a rendered/operator hostlist token and its canonical length."""
    canonical_hostlist(value, field=field)
    return str(value)
