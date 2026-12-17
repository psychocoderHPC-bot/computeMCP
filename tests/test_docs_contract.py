# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Documentation/skill contract: names and examples match the implementation.

The managed Slurm design requires the operator docs, configuration examples,
agent skill and tests to describe the shipped CLI, MCP tools, shim and policy
schema. These checks parse every documented TOML/JSON snippet, load the
complete policy example with the real loader, verify CLI flags by parser
introspection, exercise the C05 worked include with the policy renderer, and
check internal links and required security/rollback/site-limitation sections.
"""

from __future__ import annotations

import argparse
import importlib.resources
import json
import re
import tomllib
from pathlib import Path

import pytest

from compute_mcp.config import load_config
from compute_mcp.control import build_parser as build_control_parser
from compute_mcp.slurm_cli import build_shim_parser
from compute_mcp.slurm_policy import PlanInput, render_plan, resolve_effective_plan

REPO = Path(__file__).resolve().parents[1]
BUNDLE = REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm"
CLI_COMMANDS = (
    "target-open",
    "target-shared",
    "target-sbatch",
    "job-list",
    "job-status",
    "job-wait",
    "job-stop",
)
NEW_CLI_COMMANDS = (
    "slurm-inspect",
    "target-draft",
    "target-sbatch-test",
    "job-diagnose",
    "draft-export",
    "installer-preview",
    "installer-apply",
)
MCP_JOBS = (
    "computeMCP_job_start",
    "computeMCP_job_list",
    "computeMCP_job_status",
    "computeMCP_job_wait",
    "computeMCP_job_stop",
)
NEW_MCP_TOOLS = (
    "computeMCP_slurm",
    "computeMCP_job_preview",
    "computeMCP_target_draft",
    "computeMCP_job_test",
    "computeMCP_job_diagnose",
)
SHIM_VIEWS = ("sinfo", "squeue", "sacct")
HELPERS = (
    "computemcp-provision.sh",
    "computemcp-container.sh",
    "computemcp-job.sh",
    "computemcp-relay.py",
    "computemcp-mux.py",
    "computemcp-slurm-ops.py",
)


def test_bundle_helpers_exist_and_are_packaged():
    names = sorted(p.name for p in BUNDLE.iterdir() if p.is_file())
    for name in HELPERS:
        assert name in names, name
    assert "bundle-manifest.json" in names
    packaged = importlib.resources.files("compute_mcp.bundles").joinpath(
        "computemcp-slurm"
    )
    for name in HELPERS:
        assert (packaged / name).is_file(), name
    assert (packaged / "bundle-manifest.json").is_file()
    pyproject = (REPO / "pyproject.toml").read_text()
    assert '"computemcp-slurm/*.sh"' in pyproject
    assert '"computemcp-slurm/*.py"' in pyproject
    assert '"computemcp-slurm/*.json"' in pyproject
    manifest = json.loads((BUNDLE / "bundle-manifest.json").read_text())
    assert manifest["renderer_revision"] == "computemcp-slurm-renderer-v1"
    assert manifest["helper_protocol"] == 1
    assert {"INSPECT", "TEST_ONLY", "SUBMIT", "OBSERVE", "CANCEL"} <= set(
        manifest["operations"]
    )


def test_docs_describe_every_cli_command():
    operations = (REPO / "docs" / "operations.md").read_text()
    for command in CLI_COMMANDS + NEW_CLI_COMMANDS:
        assert command in operations, f"docs/operations.md omits {command}"
    mention = re.compile("|".join(re.escape(c) for c in CLI_COMMANDS))
    assert mention.search((REPO / "docs" / "architecture.md").read_text())
    assert mention.search((REPO / "docs" / "troubleshooting.md").read_text())
    managed = (REPO / "docs" / "slurm-managed-queues.md").read_text()
    for command in NEW_CLI_COMMANDS:
        assert command in managed, f"docs/slurm-managed-queues.md omits {command}"
    for view in SHIM_VIEWS:
        assert f"computeMCP-slurm" in managed
        assert view in managed
        assert view in (REPO / "skills" / "computeMCP" / "SKILL.md").read_text()


def test_skill_names_match_mcp_tools():
    server = (REPO / "src" / "compute_mcp" / "mcp_server.py").read_text()
    skill = (REPO / "skills" / "computeMCP" / "SKILL.md").read_text()
    defined = set(re.findall(r"async def (computeMCP_[A-Za-z0-9_]+)\(", server))
    for tool in MCP_JOBS + NEW_MCP_TOOLS:
        assert tool in defined, f"mcp_server.py missing {tool}"
        assert tool in skill, f"skill omits {tool}"
    # Existing non-submitting wait loop and job_id selection guidance remain.
    assert "Do not submit again" in skill
    assert "job_id" in skill
    # Managed Slurm guidance and safety rules must be present in the skill.
    for phrase in (
        "slurm_capabilities",
        "gpus-per-node",
        "fail closed",
        "fake-tested only",
        "shared_create",
        "draft_id",
        "computeMCP-slurm",
    ):
        assert phrase.lower() in skill.lower(), f"skill omits {phrase}"
    for command in NEW_CLI_COMMANDS:
        assert command in skill, f"skill omits {command}"


def _fenced_blocks(text: str) -> list[tuple[str, str]]:
    return [
        (match.group(1), match.group(2))
        for match in re.finditer(r"```(toml|json)\n(.*?)```", text, re.S)
    ]


def _markdown_files() -> list[Path]:
    return [
        REPO / "README.md",
        *sorted((REPO / "docs").glob("*.md")),
        REPO / "skills" / "computeMCP" / "SKILL.md",
    ]


def test_documented_toml_and_json_snippets_parse():
    checked = 0
    for path in _markdown_files():
        for index, (language, body) in enumerate(_fenced_blocks(path.read_text()), 1):
            try:
                if language == "toml":
                    tomllib.loads(body)
                else:
                    json.loads(body)
            except Exception as exc:  # pragma: no cover - failure detail
                pytest.fail(f"{path.name} block {index} ({language}) does not parse: {exc}")
            checked += 1
    assert checked > 10
    # The example configuration itself must be valid TOML and load through the
    # real gateway loader.
    example_raw = tomllib.loads((REPO / "config.example.toml").read_text())
    assert "server" in example_raw and "targets" in example_raw
    loaded = load_config(REPO / "config.example.toml")
    assert loaded.clients
    assert loaded.targets
    assert loaded.policy_snapshot is not None
    # Managed policy examples are documented as comments in the example file.
    example_text = (REPO / "config.example.toml").read_text()
    for key in (
        "resource-pool",
        "default-queue",
        "shared-queue",
        "slurm.queues",
        "slurm.inspect",
        "slurm.discovery",
        "slurm.tests",
        "resource_pools",
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "shared_create",
        "resource_limits",
        "[drafts]",
        "[pagination]",
    ):
        assert key in example_text, f"config.example.toml omits {key}"


def test_documented_complete_policy_example_loads_with_real_loader(tmp_path):
    managed = (REPO / "docs" / "slurm-managed-queues.md").read_text()
    candidates = []
    for language, body in _fenced_blocks(managed):
        if language != "toml":
            continue
        parsed = tomllib.loads(body)
        if (
            isinstance(parsed.get("targets"), dict)
            and "rosi" in parsed["targets"]
            and "resource_pools" in parsed
            and "drafts" in parsed
        ):
            candidates.append((body, parsed))
    assert len(candidates) == 1, "complete policy example block not found"
    body, _raw = candidates[0]
    config_path = tmp_path / "config.toml"
    config_path.write_text(body)
    config = load_config(config_path)
    assert "rosi" in config.targets
    assert "alpaka" in config.clients
    assert config.policy_snapshot is not None
    snapshot = config.policy_snapshot
    assert set(snapshot.targets["rosi"].queues) == {"short", "long"}
    assert snapshot.targets["rosi"].resource_pool == "rosi-site"
    assert "rosi-site" in snapshot.pools
    assert snapshot.clients["alpaka"].allowed_queues["rosi"] == frozenset(
        {"short", "long"}
    )
    assert snapshot.pagination.default == 100
    capabilities = snapshot.capabilities("alpaka", "rosi")
    assert "inspect" in capabilities.operations
    assert "discover_partitions" in capabilities.operations
    assert "test" in capabilities.operations


# ---------------------------------------------------------------------------
# CLI parser introspection
# ---------------------------------------------------------------------------

def _subcommands(parser: argparse.ArgumentParser) -> dict[str, argparse.ArgumentParser]:
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return dict(action.choices)
    raise AssertionError("parser has no subcommands")


def _option_strings(parser: argparse.ArgumentParser) -> set[str]:
    return {
        option
        for action in parser._actions
        for option in action.option_strings
    }


def test_documented_cli_commands_and_flags_exist_in_parsers():
    parser = build_control_parser()
    subcommands = _subcommands(parser)
    documented_commands = (
        CLI_COMMANDS
        + NEW_CLI_COMMANDS
        + ("approve", "target-connect", "reload", "enrollments", "deny")
    )
    for command in documented_commands:
        assert command in subcommands, f"gatewayctl parser missing {command}"
    expected_flags = {
        "target-sbatch": {"--set", "--queue", "--walltime", "--dry-run", "--request-id"},
        "target-sbatch-test": {
            "--draft-id",
            "--revision",
            "--queue",
            "--walltime",
            "--set",
        },
        "target-draft": {
            "--partition",
            "--name",
            "--set",
            "--walltime",
            "--account",
            "--qos",
            "--use-site-account",
            "--use-site-qos",
            "--previous",
        },
        "slurm-inspect": {"--queue", "--job-id", "--partition", "--cursor"},
        "job-diagnose": set(),
        "draft-export": {
            "--revision",
            "--owner",
            "--state-dir",
            "--output-dir",
        },
        "installer-preview": {
            "--fragment",
            "--target",
            "--include-entry",
            "--expected-revision",
            "--expected-digest",
        },
        "installer-apply": {
            "--fragment",
            "--target",
            "--include-entry",
            "--expected-revision",
            "--expected-digest",
            "--confirm-digest",
        },
        "approve": {
            "--job-limit",
            "--allowed-queue",
            "--queue-limit",
            "--slurm-discovery",
            "--slurm-test",
            "--shared-create",
            "--resource-limit",
        },
    }
    for command, flags in expected_flags.items():
        available = _option_strings(subcommands[command])
        missing = flags - available
        assert not missing, f"{command} missing flags {sorted(missing)}"
    # New CLI commands must be documented in operations.md.
    operations = (REPO / "docs" / "operations.md").read_text()
    for flag in (
        "--queue",
        "--walltime",
        "--partition",
        "--draft-id",
        "--revision",
        "--expected-revision",
    ):
        assert flag in operations

    shim_parser = build_shim_parser()
    views = _subcommands(shim_parser)
    assert set(views) == set(SHIM_VIEWS)
    assert {"--target", "--cursor", "--json"} <= _option_strings(shim_parser)
    for view in ("sinfo", "squeue"):
        assert "--queue" in _option_strings(views[view])
        assert "--target" in _option_strings(views[view])
    assert {"-j", "--job-id"} <= _option_strings(views["sacct"])


def test_documented_commands_do_not_accept_forbidden_native_forms():
    from compute_mcp.slurm_cli import _forbidden_command

    for command in ("sbatch", "srun", "salloc", "scancel", "scontrol", "sacctmgr"):
        assert _forbidden_command(["--target", "rosi", command]) == command
    # A documented read-only view is not treated as forbidden.
    assert _forbidden_command(["--target", "rosi", "sinfo"]) is None


# ---------------------------------------------------------------------------
# C05 worked example through include + policy renderer
# ---------------------------------------------------------------------------

def test_worked_example_include_resolves_and_renders_1_2_4_gpus(tmp_path):
    managed = (REPO / "docs" / "slurm-managed-queues.md").read_text()
    worked_fragment = None
    include_root = None
    for language, body in _fenced_blocks(managed):
        if language != "toml":
            continue
        parsed = tomllib.loads(body)
        targets = parsed.get("targets")
        if (
            isinstance(targets, dict)
            and "rosi-long" in targets
            and "container" in targets["rosi-long"]
        ):
            worked_fragment = body
        if "include" in parsed and "clients" in parsed and "server" not in parsed:
            include_root = body
    assert worked_fragment is not None, "C05 worked target fragment not found"
    assert include_root is not None, "C05 root include example not found"

    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "rosi-long.toml").write_text(worked_fragment)
    root = tmp_path / "gateway.toml"
    root.write_text(include_root)

    config = load_config(root)
    assert config.include_paths == (str(systems / "rosi-long.toml"),)
    assert config.targets["rosi-long"].slurm_policy is None
    snapshot = config.policy_snapshot
    assert snapshot is not None

    expected_steps = {
        1: (24, 64000),
        2: (48, 128000),
        4: (96, 256000),
    }
    for gpus, (cpus, mem) in expected_steps.items():
        plan = resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="ci",
                target="rosi-long",
                overrides={"gpus-per-node": gpus},
            ),
            mode="preview",
        )
        assert plan.resources.gpus == gpus
        assert plan.resources.cpus == cpus
        assert plan.resources.memory_mib == mem
        assert plan.walltime_minutes == 60
        assert plan.partition == "gpu-long"
        assert plan.association.account == "proj-a"
        assert plan.association.qos == "normal"
        expected_sbatch = (
            "--account=proj-a",
            "--partition=gpu-long",
            "--qos=normal",
            "--time=01:00:00",
            "--ntasks-per-node=1",
            "--nodes=1",
            f"--gres=gpu:{gpus}",
            f"--cpus-per-task={cpus}",
            f"--mem={mem}M",
            "--parsable",
        )
        expected_srun = (
            "--ntasks-per-node=1",
            "--cpu-bind=none",
            "--nodes=1",
            f"--cpus-per-task={cpus}",
        )
        assert plan.rendered.sbatch_argv == expected_sbatch
        assert plan.rendered.srun_argv == expected_srun
        # Explicit test-only render keeps allocation options, strips submit
        # protocol flags and requires --test-only.
        test_only = render_plan(plan, mode="test_only")
        assert "--test-only" in test_only.sbatch_argv
        assert "--parsable" not in test_only.sbatch_argv
        assert test_only.sbatch_argv[:-1] == expected_sbatch[:-1]
        assert test_only.srun_argv == expected_srun


# ---------------------------------------------------------------------------
# Links, sections and security/rollback/site-limitation statements
# ---------------------------------------------------------------------------

def _github_slug(heading: str) -> str:
    text = heading.strip().lower()
    text = re.sub(r"[`*_~]", "", text)
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"\s+", "-", text)
    return text.strip("-")


def _headings(path: Path) -> set[str]:
    slugs = set()
    for line in path.read_text().splitlines():
        match = re.match(r"^#{1,6}\s+(.*)$", line)
        if match:
            slugs.add(_github_slug(match.group(1)))
    return slugs


def test_internal_doc_links_resolve():
    files = [
        REPO / "README.md",
        REPO / "CHANGELOG.md",
        *sorted((REPO / "docs").glob("*.md")),
        REPO / "skills" / "computeMCP" / "SKILL.md",
    ]
    headings_cache: dict[Path, set[str]] = {}
    checked = 0
    for path in files:
        text = path.read_text()
        # Ignore fenced code blocks so example markdown is not mistaken for a
        # real cross-reference.
        text = re.sub(r"```.*?```", "", text, flags=re.S)
        for match in re.finditer(r"(?<!!)\[[^\]]*\]\(([^)]+)\)", text):
            target = match.group(1).strip()
            if not target:
                continue
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target_path, _, anchor = target.partition("#")
            if not target_path:
                continue
            destination = (path.parent / target_path).resolve()
            assert destination.exists(), f"{path.name}: broken link {target}"
            checked += 1
            if anchor and destination.suffix == ".md":
                if destination not in headings_cache:
                    headings_cache[destination] = _headings(destination)
                assert anchor in headings_cache[destination], (
                    f"{path.name}: missing anchor #{anchor} in {destination.name}"
                )
    assert checked > 20


def test_security_rollback_and_site_limitation_sections_present():
    managed = (REPO / "docs" / "slurm-managed-queues.md").read_text()
    headings = _headings(REPO / "docs" / "slurm-managed-queues.md")
    for expected in (
        "2-permissions-matrix",
        "9-security-and-threat-model",
        "11-migration-and-compatibility",
        "12-rollback",
        "13-site-checklist-and-unsupported-cases",
    ):
        assert expected in headings, f"missing section anchor {expected}"
    for phrase in (
        "Permissions matrix",
        "Security and threat model",
        "Rollback",
        "Site checklist and unsupported cases",
        "site-dependent checks are fake-tested only",
        "C05",
        "computeMCP-slurm",
        "computeMCP_slurm",
        "computeMCP_target_draft",
        "computeMCP_job_test",
        "computeMCP_job_diagnose",
        "computeMCP_job_preview",
    ):
        assert phrase.lower() in managed.lower(), f"managed doc omits {phrase}"
    readme = (REPO / "README.md").read_text().lower()
    changelog = (REPO / "CHANGELOG.md").read_text().lower()
    for text in (readme, changelog):
        assert "security" in text
        assert "rollback" in text
        assert "fake-tested only" in text
        assert "docs/slurm-managed-queues.md" in text
    # Rejected legacy/compat notes and permission examples are documented.
    for phrase in (
        "Legacy unprofiled",
        "raw parameters",
        "Rejected",
        "permission",
    ):
        assert phrase.lower() in managed.lower(), f"managed doc omits {phrase}"
