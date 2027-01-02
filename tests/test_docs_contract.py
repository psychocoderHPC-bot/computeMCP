# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Documentation/skill contract: names and examples match the implementation.

The clean-start managed Slurm design requires the operator docs, configuration
examples, agent skill and tests to describe the shipped CLI, MCP tools, shim
and config v2 policy schema. These checks parse every documented TOML/JSON
snippet, load the complete v2 policy example with the real loader, verify CLI
flags by parser introspection, exercise the C05 worked include with the policy
renderer, and check internal links and required security/rollback/clean-start/
site-limitation sections.
"""

from __future__ import annotations

import argparse
import importlib.resources
import json
import os
import re
import subprocess
import tomllib
from pathlib import Path

import pytest

from compute_mcp.auth import hash_token
from compute_mcp.config import ConfigError, load_config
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
    "job-release",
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
    "computemcp-sudo.sh",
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
    assert manifest["renderer_revision"] == "computemcp-slurm-renderer-v3"
    assert manifest["helper_protocol"] == 1
    assert {
        "INSPECT",
        "TEST_ONLY",
        "SUBMIT",
        "OBSERVE",
        "CANCEL",
        "DATA_CREATE_SOURCE",
    } <= set(manifest["operations"])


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


def test_managed_slurm_docs_reject_short_n_alias():
    old_wording = (
        "maps to `ntasks`",
        "canonicalized to `ntasks`",
        "canonicalizes to `ntasks`",
        "`ntasks`/`n` mapping",
    )
    for path in (
        REPO / "examples" / "README.md",
        REPO / "README.md",
        REPO / "docs" / "slurm-managed-queues.md",
        REPO / "docs" / "config-v2.md",
        REPO / "docs" / "provisioning.md",
        REPO / "docs" / "architecture.md",
        REPO / "docs" / "configuration.md",
        REPO / "CHANGELOG.md",
    ):
        text = " ".join(path.read_text(encoding="utf-8").split())
        assert (
            "`ntasks` is the only accepted task-count key and short `n` is rejected"
            in text
        ), f"{path.relative_to(REPO)} omits the managed `ntasks`-only contract"
        for wording in old_wording:
            assert wording not in text, (
                f"{path.relative_to(REPO)} still states {wording!r}"
            )
    fakes = " ".join(
        (REPO / "tests" / "fakes" / "fakes.md").read_text(encoding="utf-8").split()
    )
    for wording in old_wording:
        assert wording not in fakes, f"tests/fakes/fakes.md still states {wording!r}"


def test_readme_wizard_prompt_order_matches_setup_source():
    setup = (REPO / "src" / "compute_mcp" / "setup.py").read_text()
    for prompt in ("Route control", "Add another target?", "Endpoint login user"):
        assert f'"{prompt}"' in setup, f"setup.py no longer asks {prompt!r}"
    run_targets = setup.split("def _run_targets(", 1)[1].split(
        "def _append_include_locked(", 1
    )[0]
    assert run_targets.index('"Set up a target now?"') < run_targets.index(
        '"Add another target?"'
    )
    setup_lower = setup.lower()
    collect_target = setup_lower.split("def collect_target(", 1)[1].split(
        "def collect_minimal_target(", 1
    )[0]
    minimal_target = setup_lower.split("def collect_minimal_target(", 1)[1].split(
        "def _first_target_preset_example(", 1
    )[0]
    assert (
        collect_target.index('"automatically connect this target on gateway start?"')
        < collect_target.index('"route control"')
        < collect_target.index('"configure the development container?"')
    )
    assert (
        minimal_target.index('"does the login node require a second factor')
        < minimal_target.index('"route control"')
        < minimal_target.index('"bundle deploy directory"')
    )

    readme = " ".join((REPO / "README.md").read_text().split()).lower()
    bootstrap = readme.split("answer the wizard", 1)[1].split(
        "### minimal inspection-only target", 1
    )[0]
    full_order = (
        "set up a target now?",
        "target name",
        "transport",
        "ssh alias",
        "remote user",
        "private key path",
        "remote host",
        "remote port",
        "endpoint login user",
        "container host-key fingerprint",
        "does the login node require a second factor",
        "automatically connect this target on gateway start?",
        "route control",
        "configure the development container?",
        "should the gateway build and start this container?",
        "pre-provision shell lines",
        "is this target behind a slurm scheduler?",
        "add another target?",
    )
    position = 0
    for prompt in full_order:
        found = bootstrap.find(prompt, position)
        assert found >= 0, f"README full wizard omits or misorders {prompt!r}"
        position = found
    minimal = readme.split("### minimal inspection-only target", 1)[1].split(
        "### 3. gateway host", 1
    )[0]
    minimal_order = (
        "2fa",
        "route control",
        "bundle deploy directory",
        "discovery stubs",
    )
    position = 0
    for prompt in minimal_order:
        found = minimal.find(prompt, position)
        assert found >= 0, f"README minimal wizard omits or misorders {prompt!r}"
        position = found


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
        "shared-create",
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
        REPO / "CHANGELOG.md",
        *sorted((REPO / "docs").glob("*.md")),
        REPO / "skills" / "computeMCP" / "SKILL.md",
        REPO / "examples" / "README.md",
        BUNDLE / "README.md",
        REPO / "tests" / "fakes" / "fakes.md",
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
    assert example_raw["config-version"] == 2
    loaded = load_config(REPO / "config.example.toml")
    assert loaded.config_version == 2
    assert loaded.clients
    assert loaded.targets
    assert loaded.policy_snapshot is not None
    # Clean-start managed policy examples are documented as v2 comments.
    example_text = (REPO / "config.example.toml").read_text()
    for key in (
        "config-version = 2",
        "Config v2 is the only supported schema",
        "config version 1 are rejected",
        "no migration tool",
        "resource-pool",
        "default-queue",
        "shared-queue",
        "queues.gpu-v100",
        "slurm.inspect.fields",
        "resource_pools",
        "access.",
        "shared-create",
        "environment-limits",
        "resource_limits",
        "presets.",
        "[drafts]",
        "[pagination]",
        "native_access",
    ):
        assert key in example_text, f"config.example.toml omits {key}"


def test_manual_connect_recovery_example_targets_route_host_recovery():
    example = REPO / "examples" / "manual-connect-recovery.toml"
    text = example.read_text(encoding="utf-8")
    parsed = tomllib.loads(text)
    connect = parsed["targets"]["mcm-host"]["connect_command"]
    assert connect, "manual-connect-recovery example needs connect_command"
    assert all("ensure-container.sh" not in arg for arg in connect)
    lowered = text.lower()
    assert "route host" in lowered
    assert "compute node" in lowered
    assert "allocation" in lowered
    provisioning = (REPO / "docs" / "provisioning.md").read_text(encoding="utf-8")
    assert "manual-connect-recovery.toml" in provisioning
    assert "srun --jobid" in provisioning


def _uncomment_example_ci_block(text: str) -> str:
    lines = text.splitlines()
    start = next(
        i for i, line in enumerate(lines) if line.strip() == "# [clients.example-ci]"
    )
    end = next(
        i
        for i, line in enumerate(lines)
        if line.strip()
        == "# Explicit operator identity: admin is a strict boolean in both schemas. Set"
    )
    out = lines[:]
    for index in range(start, end):
        line = lines[index]
        if line == "#":
            out[index] = ""
            continue
        if not line.startswith("# "):
            continue
        candidate = line[2:]
        try:
            tomllib.loads(candidate)
        except tomllib.TOMLDecodeError:
            continue
        out[index] = candidate
    return "\n".join(out) + "\n"


@pytest.mark.parametrize(
    "rel",
    ("config.example.toml", "examples/config-v2.example.toml"),
)
def test_example_ci_snippet_uses_single_token_credential(tmp_path, rel):
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\nalpaka = "synthetic-example-alpaka"\n'
        'restricted = "synthetic-example-restricted"\n'
    )
    candidate = tmp_path / "config.toml"
    candidate.write_text(_uncomment_example_ci_block((REPO / rel).read_text()))
    cfg = load_config(candidate, token_file=str(tokens))
    assert cfg.clients["example-ci"].token_sha256 == hash_token(
        "REPLACE_WITH_EXAMPLE_TOKEN"
    )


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
    assert config.config_version == 2
    assert "rosi" in config.targets
    assert "alpaka" in config.clients
    assert config.policy_snapshot is not None
    snapshot = config.policy_snapshot
    assert snapshot.config_version == 2
    assert set(snapshot.targets["rosi"].queues) == {
        "gpu-v100",
        "gpu-debug",
        "cpu-new",
    }
    assert snapshot.targets["rosi"].resource_pool == "rosi-site"
    assert "rosi-site" in snapshot.pools
    alpaka = snapshot.clients["alpaka"].access["rosi"]
    assert alpaka.max_jobs == 2
    assert alpaka.shared_create is False
    assert alpaka.environment_limits["development"] == 1
    assert alpaka.queues["gpu-v100"].environments == frozenset(
        {"development", "benchmark"}
    )
    assert alpaka.queues["gpu-v100"].max_jobs == 2
    assert alpaka.queues["gpu-debug"].test is True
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
        + (
            "target-add",
            "approve",
            "target-connect",
            "reload",
            "enrollments",
            "deny",
        )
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
        "job-release": {"--reason", "--scheduler-evidence", "--confirm-absent"},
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
        "target-add": {"--minimal"},
        "approve": {
            "--resource-limit",
        },
    }
    assert "--minimal" in _option_strings(parser)
    for command, flags in expected_flags.items():
        available = _option_strings(subcommands[command])
        missing = flags - available
        assert not missing, f"{command} missing flags {sorted(missing)}"
    removed_approve_flags = {
        "--job-limit",
        "--allowed-queue",
        "--queue-limit",
        "--slurm-discovery",
        "--slurm-test",
        "--shared-create",
    }
    available_approve = _option_strings(subcommands["approve"])
    assert not (removed_approve_flags & available_approve)
    approve_help = subcommands["approve"].format_help()
    for flag in removed_approve_flags:
        assert flag not in approve_help
    # --2fa opens a route (target-connect/target-open) and is not accepted by
    # target-sbatch; CHANGELOG must not advertise the removed combination.
    assert "--2fa" in _option_strings(subcommands["target-connect"])
    assert "--2fa" in _option_strings(subcommands["target-open"])
    assert "--2fa" not in _option_strings(subcommands["target-sbatch"])
    changelog = (REPO / "CHANGELOG.md").read_text(encoding="utf-8")
    assert "`target-sbatch --2fa`" not in changelog
    # New CLI commands must be documented in operations.md.
    operations = (REPO / "docs" / "operations.md").read_text()
    for flag in (
        "--queue",
        "--walltime",
        "--partition",
        "--draft-id",
        "--revision",
        "--expected-revision",
        "--reason",
        "--scheduler-evidence",
        "--confirm-absent",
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
    assert config.config_version == 2
    assert config.include_paths == (str(systems / "rosi-long.toml"),)
    policy = config.targets["rosi-long"].slurm_policy
    assert policy is not None
    assert policy.resource_pool == "rosi-long-pool"
    assert policy.default_queue == "gpu-long"
    assert set(policy.queues) == {"gpu-long"}
    assert policy.queues["gpu-long"].partition == "gpu-long"
    snapshot = config.policy_snapshot
    assert snapshot is not None
    assert snapshot.config_version == 2
    assert snapshot.targets["rosi-long"].resource_pool == "rosi-long-pool"
    assert snapshot.targets["rosi-long"].default_queue == "gpu-long"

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
        "11-compatibility-and-clean-start",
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
        "base legacy",
        "config-version = 2",
        "no migration tool",
        "raw parameters",
        "Rejected",
        "permission",
    ):
        assert phrase.lower() in managed.lower(), f"managed doc omits {phrase}"


# ---------------------------------------------------------------------------
# Config v2: canonical example, CLI/MCP surface, docs/skill sync and sections
# ---------------------------------------------------------------------------

V2_EXAMPLE = REPO / "examples" / "config-v2.example.toml"
V2_DOC = REPO / "docs" / "config-v2.md"
V2_MCP_ENV_TOOLS = (
    "computeMCP_job_start",
    "computeMCP_job_preview",
    "computeMCP_slurm",
    "computeMCP_target_draft",
    "computeMCP_job_test",
    "computeMCP_job_diagnose",
)


def _write_synthetic_tokens(tmp_path: Path) -> Path:
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\nalpaka = "synthetic-v2-alpaka"\n'
        'restricted = "synthetic-v2-restricted"\n'
    )
    return tokens


def test_example_known_hosts_comment_matches_fail_closed_loader():
    """Empty known_hosts is treated as unset; it does not use a local default."""
    from compute_mcp.setup import TARGET_ROOT_OPTIONALS

    for path in (REPO / "config.example.toml", V2_EXAMPLE):
        text = path.read_text()
        line = next(
            line
            for line in text.splitlines()
            if line.lstrip("# ").startswith('known_hosts = ""')
        )
        assert "local default" not in line
        assert "empty" in line.lower()
        assert "unset" in line.lower()
        assert "fails closed" in line.lower()
    hint = next(
        hint for key, _default, hint in TARGET_ROOT_OPTIONALS if key == "known_hosts"
    )
    assert "local default" not in hint
    assert "unset" in hint.lower()


def test_config_v2_example_loads_with_real_loader(tmp_path):
    from compute_mcp.slurm_policy import QueueProfile, StubQueue

    assert V2_EXAMPLE.is_file(), "examples/config-v2.example.toml missing"
    raw = tomllib.loads(V2_EXAMPLE.read_text())
    assert raw["config-version"] == 2
    assert "targets" in raw and "clients" in raw
    tokens = _write_synthetic_tokens(tmp_path)
    config = load_config(V2_EXAMPLE, token_file=str(tokens))
    assert config.config_version == 2
    snapshot = config.policy_snapshot
    assert snapshot is not None
    assert snapshot.config_version == 2
    assert "rosi" in config.targets
    assert "rosi" not in set(config.clients)
    assert set(snapshot.targets["rosi"].queues) == {
        "gpu-v100",
        "gpu-h100",
        "cpu-new",
        "next",
    }
    target = snapshot.targets["rosi"]
    assert target.inspect is not None
    assert "own-associations" in target.inspect.fields
    assert "development" in config.targets["rosi"].environment_recipes

    v100 = target.queues["gpu-v100"]
    assert isinstance(v100, QueueProfile)
    assert v100.partition == "gpu-v100-int"
    assert v100.default_environment == "development"
    assert set(v100.environments) == {"development", "benchmark"}
    assert v100.environments["development"].root_mode == "fakeroot"
    assert v100.environments["development"].gpus_per_node == 1
    assert v100.environments["development"].container_user == "developer"
    # build-revision: recipe value, overridden locally for this environment.
    assert (
        config.targets["rosi"].environment_recipes["development"].build_revision
        == "recipe-2026-01"
    )
    assert (
        v100.environments["development"].build_revision == "dev-rebuild-2026-01"
    )
    assert v100.environments["development"].defaults_origin["build_revision"] == "local"
    benchmark = v100.environments["benchmark"]
    assert benchmark.root_mode == "clean"
    assert benchmark.image_digest.startswith("sha256:")
    assert benchmark.container_user == "runner"
    # Explicit trusted module initialization precedes bare module calls.
    assert v100.provision_env.login == (
        "source /etc/profile.d/modules.sh",
        "module load apptainer",
    )
    assert v100.provision_env.compute == (
        "source /etc/profile.d/modules.sh",
        "module load apptainer",
        "module load openmpi/4.1",
    )

    h100 = target.queues["gpu-h100"]
    assert isinstance(h100, QueueProfile)
    assert h100.environments["development"].gpus_per_node == 2
    assert h100.environments["development"].build_revision == "recipe-2026-01"
    assert h100.environments["development"].defaults_origin["build_revision"] == "recipe"
    # The same-named recipe is deployed independently on another queue.
    assert (
        h100.environments["development"].host_key_sha256
        != v100.environments["development"].host_key_sha256
    )

    cpu_new = target.queues["cpu-new"]
    assert isinstance(cpu_new, StubQueue)
    assert cpu_new.partition == "cpu-new"
    nxt = target.queues["next"]
    assert isinstance(nxt, StubQueue)
    assert nxt.partition == "gpu-next"
    assert nxt.test is not None

    alpaka = snapshot.clients["alpaka"].access["rosi"]
    assert alpaka.max_jobs == 2
    assert alpaka.shared_create is False
    assert alpaka.queues["gpu-v100"].environments == frozenset(
        {"development", "benchmark"}
    )
    assert alpaka.queues["gpu-v100"].max_jobs == 2
    assert alpaka.queues["gpu-h100"].environments == frozenset({"development"})
    assert alpaka.queues["gpu-h100"].max_jobs == 1
    assert alpaka.queues["cpu-new"].environments == frozenset()
    assert alpaka.queues["next"].test is True
    assert alpaka.queues["next"].associations is True

    restricted = snapshot.clients["restricted"].access["rosi"]
    assert restricted.max_jobs == 1
    assert set(restricted.queues) == {"gpu-v100"}
    assert restricted.queues["gpu-v100"].environments == frozenset({"development"})
    assert restricted.queues["gpu-v100"].max_jobs == 1


def test_config_v2_example_canonical_target_omits_rejected_provision_command(tmp_path):
    """Canonical Slurm target examples must not offer provision_command."""
    from compute_mcp.config import parse_config_v2

    tokens = _write_synthetic_tokens(tmp_path)
    cases = (
        (V2_EXAMPLE, str(tokens)),
        (REPO / "config.example.toml", None),
    )
    for path, token_file in cases:
        text = path.read_text(encoding="utf-8")
        assert "# provision_command = " not in text, path
        assert "# provision_timeout = " not in text, path
        assert "rejects a non-empty provision_command" in text, path
        raw = tomllib.loads(text)
        raw["targets"]["rosi"]["provision_command"] = ["print-endpoint"]
        with pytest.raises(ConfigError, match="provision_command is not permitted"):
            parse_config_v2(raw, token_file=token_file)


def test_provisioning_docs_canonical_slurm_reject_provision_command():
    """The workflow A bundle note must match the canonical Slurm loader."""
    text = (REPO / "docs" / "provisioning.md").read_text(encoding="utf-8")
    assert "Only set `provision_command` to" not in text
    assert "opt back into manual management" in text
    assert "Canonical Slurm targets reject a" in text
    assert "non-empty `provision_command` at config load" in text
    assert "only a non-Slurm bundle target may set `provision_command`" in text


def test_sparse_legacy_configs_rejected_and_example_loads_v2(tmp_path):
    config = load_config(REPO / "config.example.toml")
    assert config.config_version == 2
    assert config.clients and config.targets
    assert config.policy_snapshot is not None
    assert config.policy_snapshot.config_version == 2

    sparse_target = (
        "[server]\n"
        'listen = "127.0.0.1"\n'
        "\n"
        "[targets.example]\n"
        'ssh_targets = ["example"]\n'
        'user = "agent"\n'
        'container_user = "ubuntu"\n'
        'client_key = "/home/operator/.ssh/computemcp"\n'
        "\n"
        "[targets.example.slurm]\n"
        'allowed_queues = ["gpu"]\n'
        "\n"
        "[clients.ci]\n"
        'token = "synthetic-ci-token"\n'
        'targets = ["example"]\n'
    )
    legacy_cases = (
        ("versionless-legacy", sparse_target, "config-version = 2"),
        (
            "config-version-1",
            "config-version = 1\n" + sparse_target,
            "unsupported config-version 1",
        ),
        (
            "v2-with-legacy-fields",
            "config-version = 2\n" + sparse_target,
            "unprofiled Slurm target",
        ),
    )
    for name, body, match in legacy_cases:
        path = tmp_path / f"{name}.toml"
        path.write_text(body)
        with pytest.raises(ConfigError, match=match):
            load_config(path)


def test_config_v2_docs_snippets_parse():
    assert V2_DOC.is_file(), "docs/config-v2.md missing"
    blocks = _fenced_blocks(V2_DOC.read_text())
    assert any(language == "toml" for language, _ in blocks)
    assert any(language == "json" for language, _ in blocks)
    for language, body in blocks:
        if language == "toml":
            tomllib.loads(body)
        elif language == "json":
            json.loads(body)
    # The documented config v2 example is itself valid TOML.
    tomllib.loads(V2_EXAMPLE.read_text())


@pytest.mark.parametrize(
    "example",
    sorted((REPO / "examples").glob("*.toml")),
    ids=lambda path: path.name,
)
def test_all_example_toml_files_parse(example):
    parsed = tomllib.loads(example.read_text(encoding="utf-8"))
    assert isinstance(parsed, dict) and parsed


def test_documented_v2_cli_commands_and_flags_exist_in_parsers():
    parser = build_control_parser()
    subcommands = _subcommands(parser)
    assert "config-migrate-environments" not in subcommands
    expected = {
        "target-sbatch": {
            "--queue",
            "--environment",
            "--set",
            "--walltime",
            "--root-mode",
            "--clean-home",
            "--request-id",
            "--dry-run",
        },
        "target-shared": {
            "--environment",
            "--set",
            "--root-mode",
            "--clean-home",
            "--dry-run",
        },
        "target-sbatch-test": {"--environment", "--queue", "--set", "--walltime"},
        "target-draft": {"--environment", "--partition", "--name", "--set"},
        "slurm-inspect": {"--environment", "--queue", "--job-id", "--partition", "--cursor"},
        "job-diagnose": {"--environment"},
        "approve": {
            "--access-json",
            "--access",
            "--access-target",
            "--access-environment",
            "--access-queue-max-jobs",
            "--access-queue-test",
            "--access-queue-associations",
            "--access-queue-shared-use",
            "--access-environment-limit",
            "--resource-limit",
        },
    }
    for command, flags in expected.items():
        available = _option_strings(subcommands[command])
        missing = flags - available
        assert not missing, f"{command} missing v2 flags {sorted(missing)}"
        help_text = subcommands[command].format_help()
        for flag in flags:
            assert flag in help_text, f"{command} help omits {flag}"
        assert "--preset" not in help_text, f"{command} help exposes removed --preset"
    for command in ("target-sbatch", "target-shared"):
        assert "--preset" not in _option_strings(subcommands[command])
    assert "config-migrate-environments" not in parser.format_help()

    shim_parser = build_shim_parser()
    views = _subcommands(shim_parser)
    for view in SHIM_VIEWS:
        assert "--environment" in _option_strings(views[view])
        assert "--environment" in views[view].format_help()

    for path in (REPO / "docs" / "operations.md", V2_DOC):
        text = path.read_text()
        for flag in (
            "--environment",
            "--access-target",
            "--access-environment-limit",
        ):
            assert flag in text, f"{path.name} omits {flag}"
        assert "config-migrate-environments" not in text, (
            f"{path.name} keeps removed migration CLI"
        )
    skill = (REPO / "skills" / "computeMCP" / "SKILL.md").read_text()
    for term in (
        "--environment",
        "--access-target",
        "--access-environment-limit",
        "no migration tool",
    ):
        assert term in skill, f"skill omits {term}"
    assert "config-migrate-environments" not in skill


def test_mcp_v2_environment_parameters_exist_in_closed_tool_set():
    import ast

    source = (REPO / "src" / "compute_mcp" / "mcp_server.py").read_text()
    tree = ast.parse(source)
    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    for tool in V2_MCP_ENV_TOOLS:
        assert tool in functions, f"mcp_server.py missing {tool}"
        fn = functions[tool]
        names = [arg.arg for arg in fn.args.args + fn.args.kwonlyargs]
        assert "environment" in names, f"{tool} missing environment parameter"
        positional = fn.args.args
        kwonly = fn.args.kwonlyargs
        defaults = [None] * (len(positional) - len(fn.args.defaults)) + list(
            fn.args.defaults
        )
        all_defaults = dict(zip([a.arg for a in positional], defaults))
        all_defaults.update(dict(zip([a.arg for a in kwonly], fn.args.kw_defaults)))
        default = all_defaults.get("environment")
        assert isinstance(default, ast.Constant) and default.value is None, (
            f"{tool} environment default must be None"
        )
    # The six tools remain in the closed-schema list and the public tool list.
    for tool in V2_MCP_ENV_TOOLS:
        assert f'"{tool}"' in source
    closed_call = source.rsplit("_close_tool_schemas(", 1)[1]
    for tool in V2_MCP_ENV_TOOLS:
        assert f'"{tool}"' in closed_call.split(")", 1)[0]
    # No MCP tool exposes migration or preset parameters.
    assert "config-migrate-environments" not in source
    assert "preset" not in " ".join(
        arg.arg
        for tool in V2_MCP_ENV_TOOLS
        for arg in functions[tool].args.args + functions[tool].args.kwonlyargs
    )


def test_config_v2_docs_and_skill_cover_required_topics():
    text = V2_DOC.read_text()
    headings = _headings(V2_DOC)
    for anchor in (
        "1-version-dispatch-includes-and-ownership",
        "2-queue-local-environments-and-recipes",
        "3-client-access-trees-limits-and-shared-use",
        "4-discovery-stubs-and-scheduler-test-policy",
        "5-deployment-identity-root-modes-and-homes",
        "6-host-key-trust-accept-new-and-operator-pins",
        "7-cli-mcp-http-and-shim-delta",
        "8-clean-start-and-authoring-config-v2",
        "9-legacy-compatibility-and-deprecation",
        "10-security-boundaries-and-threat-model",
        "11-limits-and-defaults",
        "12-rollback",
        "13-site-checklist-and-limitations",
        "14-behavior-coverage-guidance",
    ):
        assert anchor in headings, f"docs/config-v2.md missing anchor {anchor}"
    assert "migration-from-legacy-v1" not in headings
    lower = text.lower()
    for phrase in (
        "clean-start",
        "config-version = 2",
        "no migration tool",
        "legacy v1 policy schema is removed",
        "entry file",
        "queue-local",
        "no deep merge",
        "gpus = []",
        "t.environments",
        "t.queues",
        "t.slurm.inspect.fields",
        "q.test",
        "max-jobs",
        "shared-create",
        "shared-use",
        "environment-limits",
        "admin = true",
        "stub",
        "pending trust",
        "clean-image",
        "image-digest",
        "fakeroot",
        "home_base",
        "container_user",
        "accept-new",
        "host_key_sha256",
        "rollback",
        "security",
        "site checklist",
        "unsupported/deferred",
        "site-dependent checks are fake-tested only",
        "multi-line",
        "no http route or `gatewayctl` subcommand",
    ):
        assert phrase in lower, f"docs/config-v2.md omits {phrase}"
    assert "config-migrate-environments" not in lower

    skill = (REPO / "skills" / "computeMCP" / "SKILL.md").read_text()
    skill_lower = skill.lower()
    for phrase in (
        "config v2",
        "clean start",
        "no migration tool",
        "queue-local environments",
        "environment_support",
        "queue_environments",
        "environment-limits",
        "shared-use",
        "shared-create",
        "admin = true",
        "pending trust",
        "--environment",
        "--access-target",
        "multi-line compute hooks",
        "computemcp_compute_provision_env",
        "never supply image",
        "no fallback",
        "hidden/absent names",
    ):
        assert phrase in skill_lower, f"skill omits {phrase}"
    assert "config-migrate-environments" not in skill_lower
    # Required base legacy skill guidance and commands remain documented.
    for legacy in (
        "slurm_capabilities",
        "gpus-per-node",
        "fail closed",
        "fake-tested only",
        "shared-create",
        "draft_id",
        "computeMCP-slurm",
        "slurm-inspect",
        "target-sbatch-test",
    ):
        assert legacy.lower() in skill_lower, f"skill lost legacy term {legacy}"

    # The config example documents the complete config v2 clean start.
    example = (REPO / "config.example.toml").read_text()
    example_lower = example.lower()
    for phrase in (
        "config-version = 2",
        "config v2 is the only supported schema",
        "config version 1 are rejected",
        "no migration tool",
        "queues.gpu-v100",
        "environments.development",
        "inspect.fields",
        "q.test",
        "environment-limits",
        "shared-create",
        "shared-use",
        "admin = true",
        "clean-image",
        "image-digest",
        "home_base",
        "root_mode",
        "accept-new",
        "host_key_sha256",
        "pending trust",
        "rollback",
        "security boundary",
        "site checklist",
        "unsupported/deferred",
        "multi-line",
        "presets.",
        "native_access",
        "resource_pools",
        "[drafts]",
        "[pagination]",
    ):
        assert phrase in example_lower, f"config.example.toml omits v2 note {phrase}"
    assert "config-migrate-environments" not in example_lower

    readme = (REPO / "README.md").read_text()
    readme_lower = readme.lower()
    for term in (
        "config-v2.example.toml",
        "docs/config-v2.md",
        "clean start",
        "no migration tool",
        "environment-limits",
        "admin = true",
        "environment_support",
        "fake-tested only",
    ):
        assert term.lower() in readme_lower, f"README omits {term}"
    assert "config-migrate-environments" not in readme_lower
    changelog = (REPO / "CHANGELOG.md").read_text()
    changelog_lower = changelog.lower()
    for term in (
        "config v2",
        "clean start",
        "no migration tool",
        "environment-limits",
        "admin = true",
        "rollback",
        "security",
    ):
        assert term.lower() in changelog_lower, f"CHANGELOG omits {term}"
    assert "config-migrate-environments" not in changelog_lower


def _normalized_lower(path: Path) -> str:
    return " ".join(path.read_text(encoding="utf-8").lower().split())


def test_multijob_target_connect_documented_as_route_only():
    route_phrase = {
        REPO / "README.md": "route-only like `target-open`",
        REPO / "docs" / "operations.md": "route-only like `target-open`",
        REPO / "docs" / "troubleshooting.md": "route-only",
    }
    for path, expected_route in route_phrase.items():
        text = _normalized_lower(path)
        for phrase in (
            expected_route,
            "never creates or starts the shared job",
            "never returns the shared-job `pending` state",
            "target-shared",
        ):
            assert phrase in text, f"{path.name} omits {phrase!r}"
        for stale in (
            "composes `target-open` and `target-shared`",
            "successful `target-connect` may return `pending`",
            "`target-connect frontier` composes steps 1 and 2",
            "gets or creates the shared job",
            "composed multi-job connect",
        ):
            assert stale not in text, f"{path.name} keeps stale claim {stale!r}"


def test_docs_cover_required_v2_security_and_operational_topics():
    coverage = {
        REPO / "docs" / "slurm-managed-queues.md": (
            "human enrollment approval requires an explicit access tree",
            "--access-json",
            "approval never grants `admin`",
            "cluster scoping is operation-specific",
            "scopes `sacct` accounting and `sacctmgr` own-association queries",
            "configured `cluster_id` scopes accounting/`own_associations` only",
            "preview/status call still returns http 200",
            "quota_available: false",
            "schema-3/schema-4",
            "schema 1/2 records are rejected",
            "protocol 3 with minimum protocol version 3",
            "`attach`",
            "`detach`",
        ),
        REPO / "docs" / "config-v2.md": (
            "approval requires a human operator and never sets `admin`",
            "explicit access tree",
            "--access-json",
            "scopes accounting and `own_associations`",
            "never threads through `sinfo`/`squeue` discovery",
            "route_control",
            "operation_denied",
            "route is operator-managed",
            "preview and status return http 200",
            "quota_available: false",
            "job-wait` accepts a finite timeout in 0..86400 seconds",
            "schema 3 and schema 4 records load",
            "mux protocol version 3 is required with minimum protocol 3",
            "`attach`",
            "`detach`",
            "there is no versionless or v1 configuration path",
        ),
        REPO / "docs" / "operations.md": (
            "approval requires a human operator and never sets `admin`",
            "explicit access tree",
            "--access-json",
            "`cluster_id` scopes `sacct` accounting and `sacctmgr` `own_associations`",
            "stay unscoped",
            "route_control",
            "operation_denied",
            "preview/status return http 200",
            "quota_available: false",
            "job-wait <job_id>",
            "0..86400 seconds",
            "schema-3 or schema-4",
            "schema-3 and schema-4",
        ),
        REPO / "docs" / "configuration.md": (
            "human operator approval requires an explicit `access` tree",
            "--access-json",
            "preview/status return http 200",
            "0..86400 seconds",
            "schema-3/schema-4",
            "cluster_id",
            "own_associations",
        ),
        REPO / "docs" / "architecture.md": (
            "route-control",
            "route-only",
            "preview/status return http 200",
            "state_corrupt",
            "schema-4",
            "protocol v3",
            "protocol 3",
            "`attach`",
            "`detach`",
            "cluster_id` scopes `sacct` accounting",
        ),
        REPO / "docs" / "provisioning.md": (
            "`cluster_id` scopes `sacct` accounting and `sacctmgr` `own_associations`",
            "protocol 3",
            "`attach` and `detach`",
            "config-version = 2` and explicit access trees",
        ),
        REPO / "docs" / "troubleshooting.md": (
            "route_control",
            "operator-managed route returns 403",
            "route is operator-managed",
            "preview/status reports http 200",
            "quota_available: false",
            "schema 3/4 requires",
            "protocol 3 with minimum protocol 3 required",
            "attach`/`detach",
            "--access-json",
        ),
        REPO / "README.md": (
            "explicit access tree",
            "--access-json",
            "own_associations` use the route/policy cluster",
            "stay unscoped",
            "route-control/route-only gate",
            "0` and `86400` seconds",
            "schema versions 3 and 4",
            "protocol 3 (minimum 3)",
            "attach`/`detach",
            "state_corrupt",
        ),
        REPO / "CHANGELOG.md": (
            "schema versions 3 and 4",
            "protocol version 3",
            "`attach`/`detach",
            "0 and 86400 seconds",
            "explicit access tree",
            "--access-json",
            "state_corrupt",
            "config v2",
            "no migration tool",
        ),
        REPO / "skills" / "computeMCP" / "SKILL.md": (
            "explicit config v2 access tree",
            "a human must approve it",
            "approval never grants admin",
            "--access-json",
            "config-version = 2",
            "versionless configs and config version 1 fail load",
            "no migration tool",
            "config v2 is the only schema",
            "cluster_id",
            "own_associations",
            "schema 3/4 only",
            "state_corrupt",
            "quota_available: false",
        ),
        REPO / "examples" / "README.md": (
            "config-version = 2",
            "config v2 is required for every",
            "config version 1 are rejected",
            "no migration tool",
        ),
        REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm" / "README.md": (
            "config v2 is required",
            "config-version = 2",
            "there is no legacy config or action path",
            "cluster scoping follows the code",
            "accounting` and `own_associations` use the route/policy cluster",
            "protocol 3, minimum 3",
            "`attach`/`detach",
            "no legacy layout fallback",
            "with the docker runtime the login node skips the image build and the compute-node job builds the image and creates the container there",
        ),
        REPO / "config.example.toml": (
            "config v2 is the only supported schema",
            "config version 1 are rejected",
            "no migration tool",
            "config-version = 2",
            "schema-3/schema-4",
        ),
    }
    for path, phrases in coverage.items():
        text = _normalized_lower(path)
        for phrase in phrases:
            assert phrase in text, f"{path.relative_to(REPO)} omits {phrase!r}"


def test_corrupt_store_docs_distinguish_preview_and_status_shapes():
    text = _normalized_lower(REPO / "docs" / "operations.md")
    for conflated in (
        "returns http 200 preview/status with `quota_available: false` "
        "and unavailable `state_corrupt` blocks",
        "preview/status use one validated job-store snapshot and report "
        "`quota_available: false` plus",
        "return http 200 preview/status payloads with "
        "`quota_available: false` and `unavailable`/`state_corrupt`",
        "preview/status return http 200 with `quota_available: false` "
        "and `state_corrupt` blocks",
    ):
        assert conflated not in text
    # Preview carries quota_available/quota_remaining; target status has only
    # the unavailable usage block.
    assert "preview returns `quota_available: false`" in text
    assert "preview reports `quota_available: false`" in text
    assert "preview adds `quota_available: false`" in text
    assert text.count("omits `quota_available` and `quota_remaining`") >= 4


_REMOVED_V1_SUPPORT_PATTERNS = {
    "config-version 1": re.compile(
        r"\bconfig[- ]version\s*=?\s*1\b|\b--config-version\s+1\b", re.IGNORECASE
    ),
    "--job-limit": re.compile(r"(?<![\w-])--job-limit\b", re.IGNORECASE),
    "migration tool": re.compile(
        r"\bmigration\s+(?:tool|tooling|command)\b", re.IGNORECASE
    ),
    "SlurmProvisioner": re.compile(r"\bSlurmProvisioner\b", re.IGNORECASE),
    "legacy *-map": re.compile(
        r"\*[–-]map\b|\b(?:sbatch|srun|job|queue|stage)-map\b", re.IGNORECASE
    ),
    "flat/sibling caps": re.compile(
        r"\bflat\s+cap(?:s|abilit\w*)?\b|\bsibling\s+cap(?:s)?\b|\bflat\s*/\s*sibling\b",
        re.IGNORECASE,
    ),
    "remote_state=gateway": re.compile(
        r"\bremote_state\s*=\s*[\"']?gateway\b", re.IGNORECASE
    ),
    "mux protocol 2": re.compile(r"\bprotocol[ -]?2\b", re.IGNORECASE),
    "legacy actions/aliases": re.compile(
        r"\blegacy\s+(?:mux\s+)?action(?:s)?\b|\blegacy\s+(?:mux\s+)?alias(?:es)?\b|"
        r"\baliases/actions\b",
        re.IGNORECASE,
    ),
}
_NEGATIVE_DOC_CONTEXT = re.compile(
    r"\b(?:no|not|never|without|none|removed?|removes?|removing|reject(?:ed|s|ing)?|"
    r"unsupported|forbid(?:den)?|disallowed|retired|dropped|fail(?:s|ed|ing)?\s+closed|"
    r"must\s+not|cannot|fail(?:s)?\s+load|not\s+accepted|not\s+supported|"
    r"no\s+longer|only\s+integer\s+2|legacy\s+only|replaced|deleted)\b",
    re.IGNORECASE,
)


def _removed_v1_support_hits(text: str) -> list[str]:
    lines = text.splitlines()
    hits = []
    for label, pattern in _REMOVED_V1_SUPPORT_PATTERNS.items():
        for match in pattern.finditer(text):
            line_no = text.count("\n", 0, match.start()) + 1
            lo = max(0, line_no - 4)
            hi = min(len(lines), line_no + 3)
            context = "\n".join(lines[lo:hi])
            if _NEGATIVE_DOC_CONTEXT.search(context):
                continue
            hits.append(f"line {line_no}: {label}: {lines[line_no - 1].strip()}")
    return hits


def test_connect_refresh_set_overrides_qualified_to_legacy_targets():
    # The managed v2 handlers accept only `factor` on /connect and no body
    # fields on /refresh; docs and README must not present `--set` as universal.
    for rel in ("README.md", "docs/operations.md"):
        text = _normalized_lower(REPO / rel)
        for phrase in (
            "legacy/non-managed targets",
            "managed config v2 slurm target",
            "`/connect` accepts only",
            "`/refresh` accepts no body fields",
            "including with `--dry-run`",
            "typed overrides",
            "invalid_request",
        ):
            assert phrase in text, f"{rel} omits {phrase!r}"


def test_docs_describe_enrollment_listings_as_live_only():
    operations = _normalized_lower(REPO / "docs" / "operations.md")
    assert "retained only for requester polling of `get /v1/enroll/{request}`" in operations
    assert (
        "live pending/approved enrollment requests with a status column"
        in operations
    )
    assert "live pending/approved only with status" in operations
    assert "returns only live pending/approved requests with status" in operations
    assert operations.count(
        "retained only for requester polling of `get /v1/enroll/{request}`"
    ) >= 4
    for name in ("configuration.md", "config-v2.md", "troubleshooting.md"):
        normalized = _normalized_lower(REPO / "docs" / name)
        assert (
            "retained only for requester polling of `get /v1/enroll/{request}`"
            in normalized
        ), name
    for path in _markdown_files():
        if not path.is_file():
            continue
        normalized = _normalized_lower(path)
        for phrase in (
            "status + bounded terminal history",
            "status plus bounded terminal history",
            "status and bounded terminal history",
            "column plus bounded terminal history",
            "plus bounded terminal history",
            "and bounded terminal history",
        ):
            assert phrase not in normalized, (
                f"{path.name} overstates enrollment listings: {phrase}"
            )


def test_exec_timeout_contract_documented_in_skill_and_readme():
    from compute_mcp.config import ServerConfig
    from compute_mcp.mcp_server import EXEC_TIMEOUT_PADDING

    default_timeout = f"{ServerConfig().exec_timeout:g}"
    padding = f"{EXEC_TIMEOUT_PADDING:g}"
    common = (
        "server.exec_timeout",
        default_timeout,
        "http 502",
        "persistent session",
    )
    for rel in (
        "README.md",
        "skills/computeMCP/SKILL.md",
        "docs/configuration.md",
    ):
        text = _normalized_lower(REPO / rel)
        for anchor in common:
            assert anchor in text, f"{rel} omits {anchor}"
    for rel in ("README.md", "skills/computeMCP/SKILL.md"):
        text = _normalized_lower(REPO / rel)
        for anchor in (
            "synchronous",
            "computemcp_session_create",
            "computemcp_job_start",
            f"timeout + {padding}",
        ):
            assert anchor in text, f"{rel} omits {anchor}"


def test_preset_alias_data_route_documentation_matches_resolver():
    operations = _normalized_lower(REPO / "docs" / "operations.md")
    for phrase in (
        "denied surfaces and data routes",
        "`post`/`get /v1/data/requests`",
        "`get /v1/data/resources`",
        "`post /v1/data/resolve`",
        "`get`/`post /v1/data/grants`",
        "data routes resolve alias selectors",
        "non-admin callers",
        "ungranted or unknown aliases return non-enumerating `not_found` 404",
        "administrators resolve any configured alias without an alias grant",
        "other admin/operator routes deny aliases",
    ):
        assert phrase in operations, f"docs/operations.md omits {phrase!r}"
    assert "alias selectors are accepted only for private" not in operations


def test_compute_node_prerequisites_cover_batch_script_tools():
    text = " ".join((REPO / "docs" / "provisioning.md").read_text().split())
    prereq_start = text.index("Login-node prerequisites:")
    prereq_end = text.index("Optional Slurm helper environment", prereq_start)
    prereq = text[prereq_start:prereq_end]
    compute_clause = prereq.split("Compute nodes need", 1)[1]
    compute_clause = compute_clause.split(".", 1)[0]
    for tool in ("runtime", "`python3`", "Bash", "`flock`"):
        assert tool in compute_clause, (
            f"compute-node prerequisites omit {tool}: {compute_clause}"
        )
    job_script = (BUNDLE / "computemcp-job.sh").read_text()
    assert job_script.startswith("#!/usr/bin/env bash\n")
    assert re.search(r"^flock ", job_script, re.MULTILINE)


def test_skill_documents_exec_stdin_eof_contract():
    text = _normalized_lower(REPO / "skills/computeMCP/SKILL.md")
    assert "never reaches eof" not in text
    assert "stdin is an open pipe" not in text
    assert "closes the writer immediately" in text
    assert "receives eof after the input" in text


def test_docs_do_not_advertise_removed_v1_legacy_support():
    # The scan must catch positive advertising, not reject negative or
    # warning statements that say the removed form is rejected.
    advertised = (
        "Use config-version = 1 for older gateways.",
        "Approve requests with approve --job-limit 4.",
        "Run the migration tool to convert your config.",
        "The SlurmProvisioner stage is still supported.",
        "Legacy sbatch-map tables are accepted.",
        "Flat caps are accepted at queue scope.",
        "Set remote_state = gateway in the target.",
        "Mux protocol 2 fallback remains supported.",
        "Legacy actions and legacy aliases remain supported.",
    )
    for sentence in advertised:
        assert _removed_v1_support_hits(sentence), sentence
    rejected = (
        "There is no migration tool; author config v2 fresh.",
        "The removed `--job-limit` flag is not accepted.",
        "Protocol 2 peers and legacy mux aliases/actions are rejected.",
        "Mux protocol 2 is unsupported and fails closed.",
        'The old `remote_state = "gateway"` layout is rejected.',
        "SlurmProvisioner stages are removed or rejected.",
        "sbatch-map tables are rejected.",
        "Flat caps are rejected; only nested limits are accepted.",
        "Versionless configs and config version 1 are rejected.",
    )
    for sentence in rejected:
        assert not _removed_v1_support_hits(sentence), sentence

    paths = [
        REPO / "README.md",
        REPO / "CHANGELOG.md",
        *sorted((REPO / "docs").glob("*.md")),
        REPO / "skills" / "computeMCP" / "SKILL.md",
        REPO / "config.example.toml",
        REPO / "examples" / "README.md",
        *sorted((REPO / "examples").glob("*.toml")),
        BUNDLE / "README.md",
        REPO / "tests" / "fakes" / "fakes.md",
    ]
    for path in paths:
        if not path.is_file():
            continue
        hits = _removed_v1_support_hits(path.read_text(encoding="utf-8"))
        assert not hits, (
            f"{path.relative_to(REPO)} advertises removed v1/legacy support: "
            + "; ".join(hits[:3])
        )


# ---------------------------------------------------------------------------
# Build manifest v2, helper capabilities, pending-trust API,
# readiness/unavailable reporting and docs/skill sync
# ---------------------------------------------------------------------------


def test_build_manifest_v2_example_and_helper_capabilities(tmp_path):
    import dataclasses

    from compute_mcp.slurm_policy import (
        BUILD_MANIFEST_VERSION,
        build_manifest_inputs_for,
        deployment_identity_digest,
        recipe_build_revision_for,
        source_identity_for,
    )

    tokens = _write_synthetic_tokens(tmp_path)
    config = load_config(V2_EXAMPLE, token_file=str(tokens))
    snapshot = config.policy_snapshot
    assert snapshot is not None
    target = snapshot.targets["rosi"]
    v100 = target.queues["gpu-v100"]
    target_cfg = config.targets["rosi"]
    inputs = build_manifest_inputs_for(target_cfg, v100, "development")
    assert BUILD_MANIFEST_VERSION == 2
    assert inputs["build_manifest_version"] == 2
    assert inputs["build_revision"] == "dev-rebuild-2026-01"
    assert inputs["source_identity"] == {
        "kind": "mutable-tag",
        "ref": "docker://ubuntu:24.04",
        "digest": None,
        "verified": False,
    }
    assert inputs["source_identity_verified"] is False
    assert str(inputs["build_setup_digest"]).startswith("sha256:")
    assert str(inputs["build_helper_revision"]).startswith("sha256:")
    # Mutable OCI tags are never content-verified; digest pins are.
    assert source_identity_for("fakeroot", image="docker://ubuntu:24.04")["verified"] is False
    pinned = source_identity_for(
        "fakeroot",
        image="registry.example/ubuntu@sha256:" + "a" * 64,
    )
    assert pinned["kind"] == "oci-digest" and pinned["verified"] is True
    benchmark_inputs = build_manifest_inputs_for(target_cfg, v100, "benchmark")
    assert benchmark_inputs["source_identity"]["kind"] == "clean-sif"
    assert benchmark_inputs["source_identity_verified"] is True
    # build-revision rotates the generation; deployment identity digest is
    # canonical and stable for the same frozen mapping.
    original = recipe_build_revision_for(target_cfg, v100, "development")
    rotated_env = dataclasses.replace(
        v100.environments["development"], build_revision="rotated-2026-02"
    )
    rotated_profile = dataclasses.replace(
        v100,
        environments={**v100.environments, "development": rotated_env},
    )
    assert recipe_build_revision_for(target_cfg, rotated_profile, "development") != original
    assert deployment_identity_digest({"target": "rosi", "pin": None}) == (
        deployment_identity_digest({"pin": None, "target": "rosi"})
    )

    manifest = json.loads((BUNDLE / "bundle-manifest.json").read_text())
    assert manifest["bundle_revision"] == 8
    assert manifest["helper_protocol"] == 1
    assert manifest["renderer_revision"] == "computemcp-slurm-renderer-v3"
    assert manifest["parser_version"] == "computemcp-slurm-ops-parser-v8"
    assert "DATA_CREATE_SOURCE" in manifest["operations"]
    for capability in (
        "environment_support",
        "job_name_binding_v1",
        "stdout_stderr_separated",
        "test_only_estimate",
        "build_manifest_v2",
        "headless_jobs_v1",
        "target_workspace_v1",
        "data_mounts_v1",
        "job_artifacts_v1",
        "data_source_create_v1",
        "placement_overrides_v1",
        "test_only_placement_verify_v1",
        "prepared_sandbox_v1",
        "derived_clean_v1",
    ):
        assert manifest[capability] is True, capability
    assert manifest["parser_versions"] == {
        "sinfo": "sinfo-delimited-v2",
        "nodes": "nodes-delimited-v1",
        "squeue": "squeue-delimited-v4",
        "sacct": "sacct-delimited-v4",
        "sacctmgr": "sacctmgr-delimited-v1",
        "squeue_binding": "squeue-binding-v4",
        "sacct_binding": "sacct-binding-v4",
        "sbatch": "sbatch-delimited-v1",
    }
    helper_source = (BUNDLE / "computemcp-slurm-ops.py").read_text()
    for term in (
        "job_name_binding_v1",
        "stdout_stderr_separated",
        "test_only_estimate",
        "build_manifest_v2",
        "job_artifacts_v1",
        "data_source_create_v1",
        "placement_overrides_v1",
        "test_only_placement_verify_v1",
        "DATA_CREATE_SOURCE",
        '"TZ": "UTC"',
        "computemcp-slurm-ops-parser-v8",
    ):
        assert term in helper_source, f"helper omits {term}"


def test_pending_trust_adoption_is_operator_api_only():
    gateway_source = (REPO / "src" / "compute_mcp" / "gateway.py").read_text()
    assert "async def adopt_pending_job_host_key(" in gateway_source
    for term in ("scheduler_running", "endpoint_published", "authenticated_ready"):
        assert term in gateway_source
    assert '"unavailable": True, "code": "state_corrupt"' in gateway_source
    # No HTTP route, CLI subcommand or MCP tool exposes pending-trust adoption.
    control_source = (REPO / "src" / "compute_mcp" / "control.py").read_text()
    mcp_source = (REPO / "src" / "compute_mcp" / "mcp_server.py").read_text()
    assert "adopt_pending_job_host_key" not in control_source
    assert "adopt_pending_job_host_key" not in mcp_source
    assert "/adopt" not in gateway_source
    assert "adopt_pending" not in control_source
    assert "adopt_pending" not in mcp_source
    parser = build_control_parser()
    assert "adopt" not in _subcommands(parser)
    shim = build_shim_parser()
    assert "adopt" not in _subcommands(shim)
    # Pending-trust / credential redaction terms remain in the public contract.
    for term in (
        "pending_trust",
        "identity_mismatch",
        "incomplete_binding",
        "state_corrupt",
        "unsupported_capability",
    ):
        assert term in gateway_source


def test_docs_cover_binding_readiness_and_release_checks():
    manifest = json.loads((BUNDLE / "bundle-manifest.json").read_text())
    parser_versions = (
        manifest["parser_version"],
        *manifest["parser_versions"].values(),
    )
    config_v2 = V2_DOC.read_text()
    config_lower = config_v2.lower()
    for phrase in (
        "build-revision",
        "build_manifest_v2",
        "build_manifest_version",
        "source_identity",
        "source_identity_verified",
        "mutable-tag",
        "build_setup_digest",
        "build_helper_revision",
        ".staging-<generation>",
        "dropbear_ed25519_host_key",
        "protected host identity",
        "/computemcp-identity",
        "adopt_pending_job_host_key",
        "pending_trust",
        "identity_mismatch",
        "incomplete_binding",
        "scheduler_running",
        "endpoint_published",
        "authenticated_ready",
        "state_corrupt",
        "binding_mismatch",
        "binding_not_found",
        "ambiguous_binding",
        "accounting_unavailable",
        "scheduler_unavailable",
        "permission_denied",
        "unsupported_capability",
        "stale_generation",
        "binding_conflict",
        "not_pending",
        "scheduler_id_required",
        "verify-to-cancel",
        "job_name_binding_v1",
        "stdout_stderr_separated",
        "test_only_estimate",
        "profile.d/modules.sh",
        "multi_node_scope",
        "first allocated node only",
        "no-replace",
        "tz=utc",
        "state_inconsistent",
        "stale_policy",
        "authorization_failed",
        "scheduler_id_conflict",
        "dispatch_owner",
        "905",
        "cancelled",
        "squeue --all",
        "writable lock",
        "host_home",
        "clean_home",
    ):
        assert phrase in config_lower, f"docs/config-v2.md omits {phrase}"
    for version in parser_versions:
        assert version.lower() in config_lower, (
            f"docs/config-v2.md omits parser version {version}"
        )

    managed = (REPO / "docs" / "slurm-managed-queues.md").read_text().lower()
    for phrase in (
        "job_name_binding_v1",
        "build_manifest_v2",
        "binding_mismatch",
        "binding_not_found",
        "ambiguous_binding",
        "accounting_unavailable",
        "scheduler_unavailable",
        "permission_denied",
        "unsupported_capability",
        "state_corrupt",
        "adopt_pending_job_host_key",
        "dropbear_ed25519_host_key",
        "tz=utc",
        "no-replace",
        "multi_node_scope",
        "first allocated node",
        "stdout and stderr",
        "estimated_start",
        "estimate_status",
        "nodelist",
        "array/step",
        "profile.d/modules.sh",
        "state_inconsistent",
        "stale_policy",
        "authorization_failed",
        "scheduler_id_conflict",
        "dispatch_owner",
        "905",
        "--starttime",
        "--all",
        "squeue --all",
        "writable lock",
        "holder",
        "host_home",
        "clean_home",
    ):
        assert phrase in managed, f"slurm-managed-queues.md omits {phrase}"
    for version in parser_versions:
        assert version.lower() in managed, (
            f"slurm-managed-queues.md omits parser version {version}"
        )

    for path, phrases in {
        REPO / "README.md": (
            "build-revision",
            "adopt_pending_job_host_key",
            "job_name_binding_v1",
            "build_manifest_v2",
            "scheduler_running",
            "endpoint_published",
            "authenticated_ready",
            "state_corrupt",
            "state_inconsistent",
            "stale_policy",
            "authorization_failed",
            "scheduler_id_conflict",
            "dispatch_owner",
            "905",
            "multi_node_scope",
            "dropbear_ed25519_host_key",
            "profile.d/modules.sh",
        ),
        REPO / "CHANGELOG.md": (
            "adopt_pending_job_host_key",
            "build_manifest_v2",
            "state_corrupt",
            "state_inconsistent",
            "stale_policy",
            "authorization_failed",
            "scheduler_id_conflict",
            "dispatch_owner",
            "905",
            "multi_node_scope",
            "job_name_binding_v1",
            "build-revision",
            "dropbear_ed25519_host_key",
        ),
        REPO / "config.example.toml": (
            "build-revision",
            "adopt_pending_job_host_key",
            "dropbear_ed25519_host_key",
            "/computemcp-identity",
            "ssh_host_ed25519_key",
            "/computemcp-identity/dropbear_ed25519_host_key",
            "/run/computemcp-identity",
            "key is missing or unsafe",
            "creates or regenerates missing key files",
            "owner/mode/symlink/overlap storage",
            "stages a root-owned 0600 copy",
            "build_manifest_v2",
            "profile.d/modules.sh",
            "state_corrupt",
            "multi_node_scope",
        ),
        REPO / "skills" / "computeMCP" / "SKILL.md": (
            "scheduler_running",
            "endpoint_published",
            "authenticated_ready",
            "adopt_pending_job_host_key",
            "build_manifest_v2",
            "build-revision",
            "state_corrupt",
            "multi_node_scope",
            "job_name_binding_v1",
            "profile.d/modules.sh",
            "dropbear_ed25519_host_key",
            "pending_trust",
            "no http/cli/mcp",
        ),
        REPO / "docs" / "provisioning.md": (
            "build-revision",
            "build_manifest_v2",
            "adopt_pending_job_host_key",
            "dropbear_ed25519_host_key",
            "profile.d/modules.sh",
            "multi_node_scope",
            "scheduler_running",
            "authorization_failed",
            "scheduler_id_conflict",
            "dispatch_owner",
            "905",
        ),
        REPO / "docs" / "operations.md": (
            "adopt_pending_job_host_key",
            "scheduler_running",
            "endpoint_published",
            "authenticated_ready",
            "state_corrupt",
            "state_inconsistent",
            "stale_policy",
            "authorization_failed",
            "scheduler_id_conflict",
            "dispatch_owner",
            "905",
            "build-revision",
            "build_manifest_v2",
            "dropbear_ed25519_host_key",
            "multi_node_scope",
            "no-replace",
            "job_name_binding_v1",
        ),
        REPO / "docs" / "architecture.md": (
            "job_name_binding_v1",
            "adopt_pending_job_host_key",
            "scheduler_running",
            "stale_policy",
            "authorization_failed",
            "scheduler_id_conflict",
            "dispatch_owner",
            "905",
            "multi_node_scope",
            "build_manifest_v2",
            "dropbear_ed25519_host_key",
        ),
        REPO / "docs" / "configuration.md": (
            "build-revision",
            "adopt_pending_job_host_key",
            "profile.d/modules.sh",
            "build_manifest_v2",
            "scheduler_running",
            "multi_node_scope",
            "state_corrupt",
            "job_name_binding_v1",
        ),
        REPO / "docs" / "troubleshooting.md": (
            "pending_trust",
            "adopt_pending_job_host_key",
            "state_corrupt",
            "state_inconsistent",
            "stale_policy",
            "authorization_failed",
            "scheduler_id_conflict",
            "dispatch_owner",
            "905",
            "dropbear_ed25519_host_key",
            "profile.d/modules.sh",
            "build manifest v2",
            "job_name_binding_v1",
            "identity_mismatch",
            "multi_node_scope",
        ),
    }.items():
        lower = path.read_text().lower()
        for phrase in phrases:
            assert phrase in lower, f"{path.name} omits {phrase}"


def test_derived_clean_docs_and_skill_contract():
    skill = _normalized_lower(REPO / "skills" / "computeMCP" / "SKILL.md")
    for phrase in (
        "derived_clean_v1",
        "operator clean has `clean-image` and `image-digest` configured",
        "derived clean has both keys absent",
        "never adds `root_mode`, `clean-image` or `image-digest`",
        "clean start never builds",
        "available_root_modes",
    ):
        assert phrase in skill, f"SKILL.md omits derived clean contract: {phrase!r}"
    for stale in (
        "requires operator `clean-image` and `image-digest`",
        "is the lock-free concurrent mode where an operator configured",
        "pair is still required for `root_mode=\"clean\"`",
        "clean mode uses the operator-prepared immutable sif identity",
        "`root_mode=\"clean\"` needs an operator `clean-image`",
    ):
        assert stale not in skill, f"SKILL.md keeps stale clean wording: {stale!r}"

    docs = {
        V2_DOC: {
            "required": (
                "derived_clean_v1",
                "computemcp_clean_source",
                "computemcp_derived_source_revision",
                "derived-sandbox",
                "verify only their own derived manifest",
                "configure verifies the source stamp",
                "start and headless run never build",
                "migrate operator clean to derived",
                "writer changes to the shared sandbox",
                "fresh dropbear host key per derived rebuild",
                "a request override of `root_mode = \"clean\"` resolves to "
                "derived clean",
                "available_root_modes",
            ),
            "stale": (
                "the identity path is always `<image-dir>/identity/"
                "dropbear_ed25519_host_key`",
                "clean mode uses the prepared sif's own identity",
                "a local `root_mode = \"clean\"` requires `clean-image` "
                "and `image-digest`",
                "a request override of `root_mode = \"clean\"` on a fakeroot "
                "environment is refused",
            ),
        },
        REPO / "README.md": {
            "required": (
                "derived_clean_v1",
                "computemcp_clean_source",
                "computemcp_derived_source_revision",
                "derived-sandbox",
                "only its own derived manifest",
                "never builds",
                "fresh dropbear host key",
                "a client override of `root_mode = \"clean\"` selects derived "
                "clean",
            ),
            "stale": (
                "`root_mode = \"clean\"` needs an operator `clean-image` and "
                "`image-digest` pair",
                "derived start verifies manifest, `sif_digest` and stamp",
                "a client override of `root_mode = \"clean\"` on a fakeroot "
                "environment",
            ),
        },
        REPO / "docs" / "provisioning.md": {
            "required": (
                "derived_clean_v1",
                "computemcp_clean_source",
                "computemcp_derived_source_revision",
                "derived-sandbox",
                "only its own derived manifest",
                "never builds",
                "configure verifies the source stamp",
                "fresh dropbear key",
                "a client override of `root_mode=\"clean\"` selects derived "
                "clean",
            ),
            "stale": (
                "clean start never builds and takes no generation or writer "
                "lock: it verifies the manifest",
                "a client override of `root_mode=\"clean\"` on a fakeroot "
                "environment",
            ),
        },
        REPO / "docs" / "troubleshooting.md": {
            "required": (
                "derived_clean_v1",
                "computemcp_clean_source",
                "computemcp_derived_source_revision",
                "derived-sandbox",
                "only its own derived manifest",
                "never build",
                "configure verifies the source stamp",
            ),
            "stale": (
                "`root_mode=\"clean\"` needs an operator `clean-image`/"
                "`image-digest` pair",
                "the verified fakeroot template manifest is checked instead",
            ),
        },
        REPO / "docs" / "slurm-managed-queues.md": {
            "required": (
                "derived_clean_v1",
                "computemcp_clean_source",
                "computemcp_derived_source_revision",
                "derived-sandbox",
                "only its own derived manifest",
                "never builds",
                "configure verifies the source stamp",
            ),
            "stale": (
                "clean mode uses the operator-prepared immutable sif identity",
            ),
        },
    }
    for path, checks in docs.items():
        text = _normalized_lower(path)
        for phrase in checks["required"]:
            assert phrase in text, (
                f"{path.relative_to(REPO)} omits derived clean contract: "
                f"{phrase!r}"
            )
        for stale in checks["stale"]:
            assert stale not in text, (
                f"{path.relative_to(REPO)} keeps stale clean wording: "
                f"{stale!r}"
            )


def test_configuration_docs_reject_hyphenated_target_key_aliases():
    # The strict config-v2 loader accepts only the underscore target keys.
    docs = (REPO / "docs" / "configuration.md").read_text(encoding="utf-8")
    for key, hyphen in (
        ("root_mode", "root-mode"),
        ("home_base", "home-base"),
        ("clean_home", "clean-home"),
    ):
        assert f"| `{key}` |" in docs, f"configuration.md omits {key}"
        assert (
            f"the hyphenated spelling `{hyphen}` is rejected" in docs
        ), f"configuration.md does not reject {hyphen}"
    for stale in (
        "The key alias `root-mode` is also accepted.",
        "Also accepted as `home-base`.",
        "Also accepted as `clean-home`.",
    ):
        assert stale not in docs, f"configuration.md still claims {stale!r}"


# ---------------------------------------------------------------------------
# Tracked docs/examples/config hygiene
# ---------------------------------------------------------------------------

_REVIEW_LEFTOVER_PATTERNS = (
    r"review[- ]remediation",
    r"/tmp/alpaka",
    r"acceptance-matrix",
    r"\bPR\s*#52\b",
    r"\bDEF-\d+\b",
    r"\bcm-slurm-\d+\b",
    r"\bQE\d{2}\b",
    r"\bfindings?\s+(?:0[1-9]|1[0-2])\b",
    r"\bR[3-6]\b",
    r"\bR-F2[A-Z]?\b",
)
_COMMIT_SHA_PATTERN = r"(?<![0-9a-f])[0-9a-f]{40}(?![0-9a-f])"
_CLEAN_START_LEFTOVER_PATTERNS = (
    r"config-migrate-environments",
    r"\ballowed_queues\b",
    r"\bslurm_discovery\b",
    r"\bslurm_tests\b",
    r"\[targets\.[^\]]*\.slurm\.queues\b",
    r"\bT\.slurm\.(?:queues|discovery|tests)\b",
    r"--allowed-queue\b",
    r"--queue-limit\b",
    r"--slurm-discovery\b",
    r"--slurm-test\b",
    r"--shared-create\b",
    r"migration-from-legacy-v1",
    r"\bshared_create\b(?!_denied)",
    r"\bqueue_limits\s*=\s*\{",
    r"parser-v[0-3]\b",
)


def test_no_review_migration_or_v1_policy_leftovers_in_docs_examples_and_config():
    paths = [
        REPO / "README.md",
        REPO / "CHANGELOG.md",
        *sorted((REPO / "docs").glob("*.md")),
        REPO / "skills" / "computeMCP" / "SKILL.md",
        REPO / "config.example.toml",
        REPO / "examples" / "README.md",
        *sorted((REPO / "examples").glob("*.toml")),
        BUNDLE / "README.md",
        REPO / "tests" / "fakes" / "fakes.md",
    ]
    for path in paths:
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        for line_no, line in enumerate(text.splitlines(), 1):
            where = f"{path.relative_to(REPO)}:{line_no}"
            for pattern in _REVIEW_LEFTOVER_PATTERNS:
                assert not re.search(pattern, line, re.IGNORECASE), (
                    f"{where}: review-process leftover matching {pattern!r}: {line.strip()}"
                )
            for pattern in _CLEAN_START_LEFTOVER_PATTERNS:
                assert not re.search(pattern, line, re.IGNORECASE), (
                    f"{where}: clean-start leftover matching {pattern!r}: {line.strip()}"
                )
            assert not re.search(_COMMIT_SHA_PATTERN, line), (
                f"{where}: internal commit SHA in tracked doc/config: {line.strip()}"
            )


_SOURCE_TEST_REVIEW_PATTERNS = (
    r"review[- ]remediation",
    r"/tmp/alpaka",
    r"\bDEF-\d+\b",
    r"\bcm-slurm-\d+\b",
    r"\bQE\d{2}\b",
    r"\bR[0-9]+\b",
    r"\bCR[12]\b",
    # Lowercase round labels such as r23/r29/r30/r32.  Two digits plus
    # non-alphanumeric boundaries keep r1/r2 request ids and build revisions
    # (and coordinate-like tokens) out of the guard.
    r"(?<![A-Za-z0-9])r(?:2[0-9]|3[0-9])(?![A-Za-z0-9])",
)
_SOURCE_TEST_FILENAME_REVIEW_PATTERNS = (
    r"(?<![A-Za-z0-9])R[0-9]+(?![A-Za-z0-9])",
    r"(?<![A-Za-z0-9])CR[12](?![A-Za-z0-9])",
    r"(?<![A-Za-z0-9])r(?:2[0-9]|3[0-9])(?![A-Za-z0-9])",
)


def test_no_review_round_labels_in_source_and_tests():
    self_path = Path(__file__).resolve()
    paths = [
        *sorted((REPO / "src").rglob("*.py")),
        *sorted((REPO / "tests").rglob("*.py")),
        *sorted(BUNDLE.glob("*.sh")),
        BUNDLE / "README.md",
        REPO / "tests" / "fakes" / "fakes.md",
    ]
    for path in paths:
        if path.resolve() == self_path:
            continue
        for pattern in _SOURCE_TEST_FILENAME_REVIEW_PATTERNS:
            assert not re.search(pattern, path.name), (
                f"{path.relative_to(REPO)}: review-round label in filename "
                f"matching {pattern!r}"
            )
        text = path.read_text(encoding="utf-8")
        for line_no, line in enumerate(text.splitlines(), 1):
            for pattern in _SOURCE_TEST_REVIEW_PATTERNS:
                assert not re.search(pattern, line), (
                    f"{path.relative_to(REPO)}:{line_no}: review-round "
                    f"label matching {pattern!r}: {line.strip()}"
                )


def test_ssh_targets_docs_describe_opaque_aliases_without_port_syntax():
    text = (REPO / "docs" / "configuration.md").read_text(encoding="utf-8")
    rows = [line for line in text.splitlines() if line.startswith("| `ssh_targets` |")]
    assert len(rows) == 1
    row = rows[0]
    assert "opaque SSH config aliases" in row
    assert "passed verbatim to `ssh -G`" in row
    assert "SSH config `Host` block" in row
    assert "`user@host:port` and `user@port` forms are not supported" in row
    assert "`user@host:port` / `user@port`" not in row
    assert "for a non-standard port" not in row


def test_rate_limiter_waiting_eviction_docs_match_implementation():
    expected = (
        "overflow evicts the oldest excess waiting principals first and "
        "retains the current newest principal"
    )
    docs = (
        REPO / "docs" / "slurm-managed-queues.md",
        REPO / "docs" / "architecture.md",
        REPO / "docs" / "operations.md",
        REPO / "docs" / "config-v2.md",
        REPO / "docs" / "troubleshooting.md",
        REPO / "README.md",
        REPO / "skills" / "computeMCP" / "SKILL.md",
    )
    for path in docs:
        text = _normalized_lower(path)
        assert expected in text, f"{path.relative_to(REPO)} omits eviction order"
        assert "drops the current or newer entries first" not in text, (
            f"{path.relative_to(REPO)} states the inverted eviction order"
        )
    managed = _normalized_lower(REPO / "docs" / "slurm-managed-queues.md")
    assert managed.count(expected) >= 2, (
        "slurm-managed-queues.md must document eviction order in prose and table"
    )


def test_isc_license_metadata_is_consistent():
    license_text = (REPO / "LICENSE").read_text(encoding="utf-8")
    assert license_text.startswith("ISC License\n")
    assert "Copyright (c) René Widera" in license_text
    assert (REPO / "LICENSES" / "ISC.txt").read_text(encoding="utf-8") == license_text

    reuse = tomllib.loads((REPO / "REUSE.toml").read_text(encoding="utf-8"))
    assert reuse["SPDX-PackageName"] == "computeMCP"
    assert reuse["SPDX-PackageSupplier"] == "René Widera <r.widera@hzdr.de>"
    annotations = reuse["annotations"]
    assert annotations
    annotated: list[str] = []
    for annotation in annotations:
        assert annotation["SPDX-License-Identifier"] == "ISC"
        assert annotation["SPDX-FileCopyrightText"]
        annotated.extend(annotation["path"])
    assert len(annotated) == len(set(annotated)), "duplicate REUSE.toml annotation paths"

    def is_annotated(rel: str) -> bool:
        for pattern in annotated:
            if rel == pattern:
                return True
            if pattern.endswith("/**") and rel.startswith(pattern[:-3] + "/"):
                return True
        return False

    roots = [
        REPO / ".github",
        REPO / "docs",
        REPO / "examples",
        REPO / "scripts",
        REPO / "skills",
        REPO / "src",
        REPO / "systemd",
        REPO / "tests",
    ]
    paths = [
        REPO / "pyproject.toml",
        REPO / "config.example.toml",
        *[p for root in roots for p in sorted(root.rglob("*")) if p.is_file()],
    ]
    suffixes = {".py", ".sh", ".toml", ".yml", ".yaml", ".service", ".json"}
    for path in paths:
        if path.is_symlink() or path == REPO / "REUSE.toml":
            continue
        if ".egg-info" in path.parts or "__pycache__" in path.parts:
            continue
        if path.suffix not in suffixes:
            continue
        rel = path.relative_to(REPO).as_posix()
        text = path.read_text(encoding="utf-8")
        if not text:
            continue
        identifiers = re.findall(
            "SPDX-License-Identifier" + r":\s*([A-Za-z0-9.+-]+)", text
        )
        if identifiers:
            assert all(identifier == "ISC" for identifier in identifiers), rel
        else:
            assert is_annotated(rel), f"{rel} lacks ISC SPDX metadata"


def test_documented_bash_receiver_treats_empty_stage_as_empty_argv(tmp_path):
    text = (REPO / "docs" / "provisioning.md").read_text()
    match = re.search(
        r"Minimal Bash receiver pattern:.*?```bash\n(.*?)```", text, re.DOTALL
    )
    assert match is not None, "docs/provisioning.md omits the Bash receiver example"
    snippet = match.group(1)

    (tmp_path / "batch.sh").write_text("#!/bin/sh\nexit 0\n")
    fakebin = tmp_path / "bin"
    fakebin.mkdir()
    record = tmp_path / "sbatch-argv.json"
    sbatch = fakebin / "sbatch"
    sbatch.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        f"open({str(record)!r}, 'w').write(json.dumps(sys.argv[1:]))\n"
    )
    sbatch.chmod(0o755)
    base_env = {
        **os.environ,
        "PATH": f"{fakebin}:{os.environ['PATH']}",
        "COMPUTEMCP_SRUN_ARGS": "",
    }

    def run_receiver(sbatch_args: str) -> list[str]:
        env = {**base_env, "COMPUTEMCP_SBATCH_ARGS": sbatch_args}
        subprocess.run(["bash", "-c", snippet], cwd=tmp_path, env=env, check=True)
        return json.loads(record.read_text())

    assert run_receiver("") == ["--parsable", "batch.sh"]
    assert run_receiver("--cpus-per-task=2\n--mem=4G") == [
        "--parsable",
        "--cpus-per-task=2",
        "--mem=4G",
        "batch.sh",
    ]


def _mux_operation_enumeration_runs(
    text: str, operations: frozenset[str]
) -> list[list[str]]:
    token = re.compile(
        r"`?\b("
        + "|".join(
            sorted((re.escape(op) for op in operations), key=len, reverse=True)
        )
        + r")\b`?"
    )
    separator = re.compile(
        r"(?:\s*[,|/]\s*(?:and\s+)?|\s+and\s+|\s*\n\s*(?:[-*+]\s+|\d+\.\s+)?)"
    )
    runs: list[list[str]] = []
    current: list[str] = []
    previous_end: int | None = None
    for match in token.finditer(text):
        if previous_end is not None and separator.fullmatch(
            text[previous_end : match.start()]
        ):
            current.append(match.group(1))
        else:
            if current:
                runs.append(current)
            current = [match.group(1)]
        previous_end = match.end()
    if current:
        runs.append(current)
    return [
        run
        for run in runs
        if len(set(run)) >= 4 and {"INSPECT", "TEST_ONLY"} <= set(run)
    ]


def test_docs_enumerating_mux_operations_match_implementation():
    """Every doc enumeration of mux typed operations must match mux.py.

    An enumeration is a contiguous run of at least four identifiers from
    ``compute_mcp.mux.TYPED_OPERATIONS`` containing ``INSPECT`` and
    ``TEST_ONLY``, separated only by list punctuation (commas, pipes, slashes,
    ``and`` or bullet newlines). Prose mentions and subsets such as data-only
    operation lists are not enumerations. Each run found in a candidate doc
    must contain every current typed operation, so adding a mux operation
    forces all docs to update. The covered docs below are expected to
    enumerate the list: if one loses its enumeration run the test fails instead
    of skipping it. Other candidate docs are asserted only when they do
    contain an enumeration, so moving the list does not cause spurious
    failures on docs that never enumerated it.
    """
    from compute_mcp.mux import TYPED_OPERATIONS

    covered = (
        REPO / "README.md",
        REPO / "docs" / "architecture.md",
        REPO / "docs" / "config-v2.md",
        REPO / "docs" / "slurm-managed-queues.md",
        BUNDLE / "README.md",
    )
    candidates = tuple(
        dict.fromkeys(
            (
                *covered,
                *sorted((REPO / "docs").glob("*.md")),
                REPO / "skills" / "computeMCP" / "SKILL.md",
                REPO / "examples" / "README.md",
            )
        )
    )
    for path in candidates:
        runs = _mux_operation_enumeration_runs(
            path.read_text(encoding="utf-8"), TYPED_OPERATIONS
        )
        if path in covered:
            assert runs, (
                f"{path.relative_to(REPO)} no longer enumerates the "
                "mux typed-operation list"
            )
        for run in runs:
            missing = TYPED_OPERATIONS - set(run)
            assert not missing, (
                f"{path.relative_to(REPO)} mux typed-operation enumeration "
                f"omits {sorted(missing)}: {', '.join(run)}"
            )
