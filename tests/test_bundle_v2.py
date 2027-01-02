# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Bundle v2 (queue-local environment deployment) unit tests.

Covers the additive manifest capability, DeploymentLayout paths and explicit
home_base resolution, settings-builder precedence/mismatch rejection, pin
write-back to the local queue environment, and direct/mux frozen-settings
reattach payloads.  All paths are synthetic/offline; no scheduler is called.
"""

from __future__ import annotations

import base64
import dataclasses
import json
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from compute_mcp import bundle as bundle_module
from compute_mcp.bundle import (
    BundleError,
    CapabilitySet,
    DeploymentLayout,
    deployment_manifest_payload,
    environment_container_key,
    environment_deployment_digest,
    environment_deployment_identity,
    environment_deployment_layout,
    environment_host_key_pin,
    environment_settings_for_plan,
    load_bundle_manifest,
    pin_environment_host_key,
    resolved_home_base,
    sanitize_environment_settings,
    validate_path_component,
)
from compute_mcp.config import (
    ConfigError,
    _layout_paths_overlap,
    container_login_user,
    load_config,
    parse_config,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    QueueProvisionEnv,
    build_setup_digest_for,
    build_setup_digest_from_hooks,
    resolve_effective_plan,
)


PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_ROUTE = "SHA256:" + "D" * 43


def _config_text(
    tmp_path: Path,
    *,
    host_key_check: str = "on",
    target_pin: bool = True,
    local_dev_pin: bool = True,
    clean: bool = True,
    dev_user: str = "developer",
    route_user: str = "site-login",
    login_hook: str = "touch {tmp}/login-hook",
    compute_hook: str = "touch {tmp}/compute-hook",
    q2_hook: str = "touch {tmp}/q2-login",
    home_base: str | None = None,
    dev_image: str | None = None,
    accept_new_env_pin: bool = False,
    q1_provision_env: bool = True,
    bench_derived: bool = False,
    bench_pin: bool = True,
    bench_root_mode: str | None = "clean",
    bench_extra_lines: str = "",
    bench_recipe_provenance: bool = False,
    container_build_location: str = "login",
) -> str:
    tmp = tmp_path
    clean_sif = tmp / "prepared" / "benchmark.sif"
    clean_sif.parent.mkdir(parents=True, exist_ok=True)
    clean_sif.write_bytes(b"immutable clean sif\n")
    import hashlib

    digest = "sha256:" + hashlib.sha256(clean_sif.read_bytes()).hexdigest()
    home_line = (
        f'home_base = "{home_base}"\n'
        if home_base is not None
        else 'home_base = "{}"\n'.format(tmp / "homes")
    )
    pin_line = f'host_key_sha256 = "{PIN_ROUTE}"\n' if target_pin else ""
    dev_pin = (
        f'host_key_sha256 = "{PIN_A}"\n'
        if local_dev_pin and not accept_new_env_pin
        else ""
    )
    dev_image_line = (
        f'image = "{dev_image}"\n' if dev_image is not None else ""
    )
    bench_artifacts = (
        ""
        if bench_derived
        else (
            f'clean-image = "{clean_sif}"\n'
            f'image-digest = "{digest}"\n'
        )
    )
    bench_pin_line = (
        f'host_key_sha256 = "{PIN_B}"\n' if bench_pin else ""
    )
    bench_root_line = (
        f'root_mode = "{bench_root_mode}"\n'
        if bench_root_mode is not None
        else ""
    )
    bench_recipe_block = (
        '[targets.site.environments.bench]\n'
        'image = "docker://ubuntu:24.04"\n'
        'build-location = "login"\n\n'
        if bench_recipe_provenance
        else ""
    )
    bench_block = (
        '[targets.site.queues.q1.environments.bench]\n'
        'architecture = "x86_64"\n'
        'container_user = "runner"\n'
        + bench_root_line
        + bench_artifacts
        + bench_pin_line
        + bench_extra_lines
        + 'nodes = 1\n'
        'gpus-per-node = 4\n'
        'walltime = "06:00:00"\n'
        if clean
        else ""
    )
    bench_access = ', "bench"' if clean else ""
    q1_hooks_block = (
        f'''[targets.site.queues.q1.provision-env]
login = ["{login_hook.format(tmp=tmp)}"]
compute = ["{compute_hook.format(tmp=tmp)}"]

'''
        if q1_provision_env
        else ""
    )
    text = f'''config-version = 2

[auth]
token_file = "{tmp / "tokens.toml"}"

[resource_pools.pool]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 16
max-total-cpus = 192
max-total-memory = "1200000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.site]
ssh_targets = ["site"]
user = "{route_user}"
container_user = "ubuntu"
client_key = "{tmp / "client_key"}"
route_host_key_sha256 = "{PIN_ROUTE}"
host_key_check = "{host_key_check}"
job_transport = "mux"
{home_line}root_mode = "fakeroot"
auto_connect = false
{pin_line}
[targets.site.bundle]
source = "computemcp-container"
provision-env = ["true"]

[targets.site.container]
runtime = "apptainer"
storage-root = "{tmp / "storage"}"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
build-location = "{container_build_location}"

[targets.site.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 2

[targets.site.slurm]
resource-pool = "pool"
default-queue = "q1"

[targets.site.slurm.inspect]
operations = ["partitions", "jobs"]
fields = ["node-shapes"]

[targets.site.slurm.sbatch]
ntasks-per-node = 1

[targets.site.slurm.sbatch.mapping]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"
exclusive = "exclusive"

[targets.site.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.site.slurm.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.site.environments.dev]
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
container_user = "{dev_user}"
build-location = "login"

{bench_recipe_block}[targets.site.queues.q1]
partition = "gpu-q1"
account = "project123"
qos = "normal"
default-environment = "dev"
default-time = "01:00:00"

[targets.site.queues.q1.limits]
nodes = 2
time = "12:00:00"
gpus-per-node = 4
cpus-per-node = 48
mem-per-node = "300000M"

[targets.site.queues.q1.node]
cpus = 48
gpus = 4
memory = "300000M"

{q1_hooks_block}[targets.site.queues.q1.environments.dev]
architecture = "x86_64"
{dev_image_line}{dev_pin}nodes = 1
gpus-per-node = 1
walltime = "02:00:00"

{bench_block}
[targets.site.queues.q2]
partition = "gpu-q2"
account = "project123"
qos = "normal"
default-environment = "dev"
default-time = "01:00:00"

[targets.site.queues.q2.limits]
nodes = 1
time = "04:00:00"
gpus-per-node = 8
cpus-per-node = 128
mem-per-node = "1024000M"

[targets.site.queues.q2.node]
cpus = 128
gpus = 8
memory = "1024000M"

[targets.site.queues.q2.provision-env]
login = ["{q2_hook.format(tmp=tmp)}"]
compute = ["true"]

[targets.site.queues.q2.environments.dev]
architecture = "x86_64"
build-location = "compute"
host_key_sha256 = "{PIN_A}"
gpus-per-node = 2
walltime = "01:00:00"

[clients.alpaka]
label = "Alpaka"

[clients.alpaka.access.site]
max-jobs = 2

[clients.alpaka.access.site.queues.q1]
environments = ["dev"{bench_access}]
max-jobs = 2

[clients.alpaka.access.site.queues.q2]
environments = ["dev"]
max-jobs = 1

[clients.restricted]
label = "Restricted"

[clients.restricted.access.site]
max-jobs = 1

[clients.restricted.access.site.queues.q1]
environments = ["dev"]
max-jobs = 1
'''
    return text


def _write_config(tmp_path: Path, **kwargs):
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "tokens.toml").write_text(
        '[tokens]\nalpaka = "token-alpaka"\nrestricted = "token-restricted"\n',
        encoding="utf-8",
    )
    path = tmp_path / "config.toml"
    path.write_text(_config_text(tmp_path, **kwargs), encoding="utf-8")
    return path


def _load(tmp_path: Path, **kwargs):
    path = _write_config(tmp_path, **kwargs)
    config = load_config(path, token_file=str(tmp_path / "tokens.toml"))
    return path, config, config.targets["site"]


def _plan(config, target_name="site", principal="alpaka", queue="q1", environment="dev"):
    return resolve_effective_plan(
        config.policy_snapshot,
        PlanInput(
            principal=principal,
            target=target_name,
            kind="private",
            queue=queue,
            environment=environment,
        ),
        mode="preview",
    )


def _validated_settings(settings, *, job_id="job-1", client="alpaka", kind="private"):
    storage_root = settings["COMPUTEMCP_STORAGE_ROOT"]
    base = {
        "COMPUTEMCP_SYSTEM": settings["COMPUTEMCP_SYSTEM"],
        "COMPUTEMCP_STORAGE_ROOT": storage_root,
        "COMPUTEMCP_STATE_DIR": f"{storage_root}/{settings['COMPUTEMCP_SYSTEM']}/state/jobs/{job_id}",
        "COMPUTEMCP_JOB_ID": job_id,
        "COMPUTEMCP_JOB_KIND": kind,
        "COMPUTEMCP_CLIENT_ID": client if kind == "private" else "",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
        "COMPUTEMCP_NODES": "1",
        "COMPUTEMCP_CPUS_PER_NODE": "12",
        "COMPUTEMCP_GPUS_PER_NODE": "1",
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": "75000",
        "COMPUTEMCP_SBATCH_ARGS": "",
        "COMPUTEMCP_SRUN_ARGS": "",
    }
    base.update(settings)
    path = f"{base['COMPUTEMCP_STATE_DIR']}/srun-{base['COMPUTEMCP_SYSTEM']}.settings"
    parsed = bundle_module._validate_managed_binding_fields(
        settings=base, settings_path=path, managed_job_id=job_id
    )
    return base, parsed


# -- manifest / capability --------------------------------------------------


def test_manifest_environment_support_required(monkeypatch):
    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.environment_support is True
    assert manifest.build_manifest_v2 is True
    assert manifest.bundle_revision == 8
    assert manifest.helper_protocol == 1
    assert manifest.min_helper_protocol == 1
    assert manifest.renderer_revision == "computemcp-slurm-renderer-v3"

    raw = json.loads(
        (
            Path(bundle_module.__file__).resolve().parent
            / "bundles"
            / "computemcp-slurm"
            / "bundle-manifest.json"
        ).read_text(encoding="utf-8")
    )
    names, data = bundle_module._read_bundle_files("computemcp-container")
    old_raw = dict(raw)
    old_raw.pop("environment_support")
    old_data = dict(data)
    old_data["bundle-manifest.json"] = json.dumps(old_raw).encode("utf-8")
    with pytest.raises(BundleError):
        bundle_module._parse_manifest("computemcp-container", names, old_data)
    bad = dict(raw)
    bad["environment_support"] = "yes"
    bad_data = dict(data)
    bad_data["bundle-manifest.json"] = json.dumps(bad).encode("utf-8")
    with pytest.raises(BundleError):
        bundle_module._parse_manifest("computemcp-container", names, bad_data)

    caps = CapabilitySet(
        target="site",
        operations=frozenset({"INSPECT"}),
        environment_support=manifest.environment_support,
    )
    assert caps.environment_support is True
    assert caps.to_dict()["environment_support"] is True
    old_caps = CapabilitySet(target="site")
    assert old_caps.environment_support is False
    assert old_caps.to_dict()["environment_support"] is False


def test_derived_clean_capability_in_manifest_and_helper_capabilities():
    manifest = load_bundle_manifest("computemcp-container")
    assert manifest.derived_clean_v1 is True
    assert CapabilitySet(derived_clean_v1=True).to_dict()["derived_clean_v1"] is True
    assert CapabilitySet().to_dict()["derived_clean_v1"] is False
    bundle_dir = (
        Path(bundle_module.__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
    )
    raw = json.loads(
        (bundle_dir / "bundle-manifest.json").read_text(encoding="utf-8")
    )
    assert raw["derived_clean_v1"] is True
    caps = subprocess.run(
        [sys.executable, str(bundle_dir / "computemcp-slurm-ops.py"), "--capabilities"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert caps.returncode == 0, caps.stderr
    payload = json.loads(caps.stdout)
    assert payload["derived_clean_v1"] is True


@pytest.mark.parametrize("caps_mode", ["missing", "none"])
def test_mux_missing_or_none_negotiated_capabilities_match_dispatch(caps_mode):
    import asyncio

    from compute_mcp.bundle import InspectRequest, SlurmOpsTransport

    manifest = load_bundle_manifest("computemcp-container")

    class _Mux:
        def __init__(self):
            self.negotiated_version = 3
            if caps_mode == "none":
                self.negotiated_capabilities = None
            self.calls = []

        def is_alive(self):
            return True

        async def typed_request(self, op, request_id, payload, **kwargs):
            self.calls.append((op, request_id))
            return json.dumps(
                {
                    "status": "ok",
                    "code": "ok",
                    "records": [{"partition": "gpu-long"}],
                    "observed_at": "2026-01-01T00:00:00Z",
                    "parser_version": "sinfo-delimited-v2",
                    "remote_cost": 1,
                }
            ).encode("utf-8")

    mux = _Mux()
    client = SlurmOpsTransport("site", mux=mux)
    caps = client.capabilities("site")
    assert caps.available is True
    assert caps.operations == frozenset(manifest.operations)
    assert caps.reason is None
    request_id = f"req-caps-{caps_mode}"
    result = asyncio.run(
        client.inspect("site", InspectRequest(request_id=request_id))
    )
    assert result.status == "ok", result
    assert mux.calls == [("INSPECT", request_id)]


# -- paths ----------------------------------------------------------------


def test_layout_paths_home_base_components_and_client_isolation(tmp_path):
    path, config, target = _load(tmp_path)
    layout_q1 = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka", kind="private"
    )
    layout_q2 = environment_deployment_layout(
        target, "q2", "dev", principal="alpaka", kind="private"
    )
    plan_q1 = _plan(config, queue="q1")
    assert layout_q1.generation == plan_q1.recipe_build_revision.split(":", 1)[1]
    storage = str(tmp_path / "storage")
    assert layout_q1.environment_dir == (
        f"{storage}/site/queues/q1/environments/dev"
    )
    assert layout_q1.image_dir == (
        f"{layout_q1.environment_dir}/images/{layout_q1.generation}"
    )
    assert layout_q1.sandbox_template == f"{layout_q1.image_dir}/sandbox"
    assert layout_q1.clean_image_target == f"{layout_q1.image_dir}/base.sif"
    assert layout_q1.manifest_path == f"{layout_q1.image_dir}/manifest.json"
    assert layout_q1.writable_root == (
        f"{layout_q1.environment_dir}/writable/{layout_q1.generation}"
    )
    assert layout_q1.private_sandbox == (
        f"{layout_q1.writable_root}/agents/alpaka/sandbox"
    )
    assert layout_q1.shared_sandbox == (
        f"{layout_q1.writable_root}/shared/sandbox"
    )
    assert layout_q1.home_base == (
        f"{tmp_path / 'homes'}/site/queues/q1/environments/dev"
    )
    assert layout_q1.private_home == (
        f"{layout_q1.home_base}/agents/alpaka"
    )
    assert layout_q1.shared_home == f"{layout_q1.home_base}/shared"

    # Same recipe name on a second queue is a separate deployment identity,
    # image directory and runtime container key.
    assert layout_q2.environment_dir != layout_q1.environment_dir
    assert layout_q2.image_dir != layout_q1.image_dir
    assert layout_q2.generation != layout_q1.generation
    assert environment_container_key(
        f"site/queues/q1/environments/dev"
    ) != environment_container_key(f"site/queues/q2/environments/dev")

    # Different clients never share writable roots or private homes.
    layout_b = environment_deployment_layout(
        target, "q1", "dev", principal="other", kind="private"
    )
    assert layout_b.private_sandbox != layout_q1.private_sandbox
    assert layout_b.private_home != layout_q1.private_home
    assert layout_b.shared_sandbox == layout_q1.shared_sandbox
    shared = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka", kind="shared"
    )
    assert shared.private_sandbox is None
    assert shared.private_home is None
    assert shared.shared_sandbox.endswith("/shared/sandbox")

    # Explicit home_base replaces the derived default once (no legacy dotted
    # environment suffix); absent home_base derives a non-overlapping sibling
    # of the storage root instead of nesting under the environment tree.
    no_home = dataclasses.replace(target, home_base=None)
    fallback = environment_deployment_layout(
        no_home, "q1", "dev", principal="alpaka", kind="private"
    )
    expected_fallback = (
        f"{layout_q1.storage_root}-homes/site/queues/q1/environments/dev"
    )
    assert fallback.home_base == expected_fallback
    assert fallback.home_base != f"{layout_q1.environment_dir}/home"
    assert resolved_home_base(no_home, "q1", "dev") == fallback.home_base
    explicit = dataclasses.replace(target, home_base="/scratch/explicit")
    explicit_layout = environment_deployment_layout(
        explicit, "q1", "dev", principal="alpaka", kind="private"
    )
    assert explicit_layout.home_base == (
        "/scratch/explicit/site/queues/q1/environments/dev"
    )

    for bad in ("", ".", "..", "a/b", "../x", "bad\nname", "/abs"):
        with pytest.raises((BundleError, ValueError)):
            validate_path_component(bad, "component")
    assert validate_path_component("gpu-v100.dev_1", "queue") == "gpu-v100.dev_1"
    with pytest.raises((BundleError, ValueError)):
        environment_deployment_layout(
            target, "../q", "dev", principal="alpaka"
        )
    with pytest.raises((BundleError, ValueError)):
        environment_deployment_layout(
            target, "q1", "dev", principal="a/b"
        )


# -- pin rotation / generation / frozen reattach payload -----------------


def test_same_recipe_pin_rotation_stale_generation_and_transport_payload(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    dev_plan = _plan(config, queue="q1")
    settings_old = environment_settings_for_plan(target, dev_plan)
    assert settings_old["COMPUTEMCP_ENVIRONMENT"] == "dev"
    layout_old = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    identity_old = environment_deployment_identity(
        target, "q1", "dev", principal="alpaka"
    )
    digest_old = environment_deployment_digest(
        target, "q1", "dev", principal="alpaka"
    )
    assert identity_old["host_key_sha256"] == PIN_A
    assert environment_host_key_pin(target, "q1", "dev") == PIN_A

    # Rotating the pin (through the queue-local write-back API) changes the
    # deployment identity/digest but not the recipe build generation or paths.
    # Use a fresh config with accept-new and no existing local pin so the API
    # can commit the first pin to the declaring queue-local table only.
    path2, config2, target2 = _load(
        tmp_path / "pin",
        host_key_check="accept-new",
        target_pin=False,
        local_dev_pin=False,
        accept_new_env_pin=True,
    )
    old_text = path2.read_text(encoding="utf-8")
    updated = pin_environment_host_key(
        config2, "site", "q1", "dev", PIN_B
    )
    new_text = path2.read_text(encoding="utf-8")
    assert "host_key_sha256" in new_text
    assert old_text != new_text
    # The pin was written into the queue-local environment table, never the
    # target recipe or target table.
    parsed_text = new_text
    dev_recipe = parsed_text.split("[targets.site.environments.dev]", 1)[1].split(
        "[", 1
    )[0]
    assert "host_key_sha256" not in dev_recipe
    target_section = parsed_text.split("[targets.site]", 1)[1].split("[", 1)[0]
    assert "host_key_sha256" not in target_section
    q1_dev = parsed_text.split("[targets.site.queues.q1.environments.dev]", 1)[1]
    q1_dev = q1_dev.split("\n[", 1)[0]
    assert f'host_key_sha256 = "{PIN_B}"' in q1_dev
    assert updated.config_version == 2
    old_plan2 = _plan(config2, queue="q1")
    new_plan2 = resolve_effective_plan(
        updated.policy_snapshot,
        PlanInput(
            principal="alpaka",
            target="site",
            kind="private",
            queue="q1",
            environment="dev",
        ),
        mode="preview",
    )
    old_digest2 = environment_deployment_digest(
        target2, "q1", "dev", principal="alpaka"
    )
    new_digest2 = environment_deployment_digest(
        updated.targets["site"], "q1", "dev", principal="alpaka"
    )
    assert old_digest2 != new_digest2
    assert old_plan2.recipe_build_revision == new_plan2.recipe_build_revision
    assert old_plan2.deployment_digest != new_plan2.deployment_digest
    assert (
        environment_deployment_layout(
            target2, "q1", "dev", principal="alpaka"
        ).generation
        == environment_deployment_layout(
            updated.targets["site"], "q1", "dev", principal="alpaka"
        ).generation
    )

    # Stale generation: changing the recipe changes the build revision and
    # generation, so old settings point at the old immutable paths while new
    # settings point at the new generation.  Old settings remain valid against
    # their original deployment manifest and fail closed against the new one.
    path3, config3, target3 = _load(
        tmp_path / "stale", dev_image="docker://ubuntu:24.04-v2"
    )
    new_plan3 = _plan(config3, queue="q1")
    settings_new = environment_settings_for_plan(target3, new_plan3)
    layout_new = environment_deployment_layout(
        target3, "q1", "dev", principal="alpaka"
    )
    assert new_plan3.recipe_build_revision != dev_plan.recipe_build_revision
    assert layout_new.generation != layout_old.generation
    assert settings_new["COMPUTEMCP_IMAGE_DIR"] != settings_old["COMPUTEMCP_IMAGE_DIR"]
    assert settings_new["COMPUTEMCP_WRITABLE_SANDBOX_DIR"] != (
        settings_old["COMPUTEMCP_WRITABLE_SANDBOX_DIR"]
    )
    old_settings_valid, _ = _validated_settings(settings_old)
    # Tampering the old settings to the new generation without updating its
    # writable path/identity is rejected (no fallback across generations).
    tampered = dict(old_settings_valid)
    tampered["COMPUTEMCP_IMAGE_DIR"] = settings_new["COMPUTEMCP_IMAGE_DIR"]
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=tampered,
            settings_path=f"{tampered['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="job-1",
        )
    # Manifest provenance differs per generation and matches the frozen
    # builder contract.
    manifest_old = deployment_manifest_payload(
        layout_old,
        recipe_build_revision=dev_plan.recipe_build_revision,
        root_mode="fakeroot",
        container_user="developer",
        runtime="apptainer",
        image="docker://ubuntu:24.04",
        gpus=["nvidia"],
        build_location="login",
        architecture="x86_64",
    )
    manifest_new = deployment_manifest_payload(
        layout_new,
        recipe_build_revision=new_plan3.recipe_build_revision,
        root_mode="fakeroot",
        container_user="developer",
        runtime="apptainer",
        image="docker://ubuntu:24.04-v2",
        gpus=["nvidia"],
        build_location="login",
        architecture="x86_64",
    )
    assert manifest_old["generation"] != manifest_new["generation"]
    assert manifest_old["recipe_build_revision"] != manifest_new["recipe_build_revision"]
    assert manifest_new["image"] == "docker://ubuntu:24.04-v2"

    # Direct and mux reconnect payloads carry the frozen original settings
    # unchanged; the transport never re-resolves a running job's deployment.
    import asyncio
    from types import SimpleNamespace

    from compute_mcp.bundle import LifecycleRequest, SlurmOpsTransport

    raw_settings = dict(old_settings_valid)
    state_dir = raw_settings["COMPUTEMCP_STATE_DIR"]
    settings_path = f"{state_dir}/srun-site.settings"
    plan_digest = "sha256:" + "a" * 64
    original_payload = {
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": raw_settings["COMPUTEMCP_DEPLOYMENT_ID"],
        "COMPUTEMCP_IMAGE_DIR": raw_settings["COMPUTEMCP_IMAGE_DIR"],
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": raw_settings[
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR"
        ],
    }

    class _DirectSession:
        negotiated_protocol = 3
        capabilities = frozenset({"INSPECT", "TEST_ONLY", "SUBMIT", "OBSERVE", "CANCEL", "ATTACH", "DETACH"})

        def __init__(self):
            self.requests = []

        async def request(self, op, payload, *, request_id, timeout=None):
            self.requests.append((op, dict(payload), request_id))
            return {
                "status": "ok",
                "code": "attached",
                "records": [{"managed_job_id": "job-1", "scheduler_id": "9001"}],
                "observed_at": "2026-01-01T00:00:00Z",
                "parser_version": "stub",
                "remote_cost": 1,
            }

    class _Mux:
        is_alive = lambda self: True

        def __init__(self):
            self.negotiated_version = 3
            self.negotiated_capabilities = frozenset(
                {"INSPECT", "TEST_ONLY", "SUBMIT", "OBSERVE", "CANCEL", "ATTACH", "DETACH"}
            )
            self.calls = []

        async def typed_request(self, op, request_id, payload, **kwargs):
            self.calls.append((op, request_id, payload))
            return json.dumps(
                {
                    "status": "ok",
                    "code": "attached",
                    "records": [{"managed_job_id": "job-1", "scheduler_id": "9001"}],
                    "observed_at": "2026-01-01T00:00:00Z",
                    "parser_version": "stub",
                    "remote_cost": 1,
                }
            ).encode("utf-8")

    async def _attach_both():
        session = _DirectSession()
        direct = SlurmOpsTransport("site", session=session)
        direct_result = await direct.attach_job(
            target,
            request_id="req-direct",
            managed_job_id="job-1",
            scheduler_id="9001",
            plan_digest=plan_digest,
            settings=raw_settings,
            settings_path=settings_path,
        )
        mux = _Mux()
        mux_client = SlurmOpsTransport("site", mux=mux)
        mux_result = await mux_client.attach_job(
            target,
            request_id="req-mux",
            managed_job_id="job-1",
            scheduler_id="9001",
            plan_digest=plan_digest,
            settings=raw_settings,
            settings_path=settings_path,
        )
        return session, direct_result, mux, mux_result

    session, direct_result, mux, mux_result = asyncio.run(_attach_both())
    assert direct_result.status == "ok"
    assert mux_result.status == "ok"
    assert session.requests[0][0] == "ATTACH"
    assert json.loads(mux.calls[0][2].decode("utf-8"))["op"] == "ATTACH"
    for payload in (
        session.requests[0][1],
        json.loads(mux.calls[0][2].decode("utf-8")),
    ):
        assert payload["settings"]["COMPUTEMCP_DEPLOYMENT_ID"] == (
            original_payload["COMPUTEMCP_DEPLOYMENT_ID"]
        )
        assert payload["settings"]["COMPUTEMCP_IMAGE_DIR"] == (
            original_payload["COMPUTEMCP_IMAGE_DIR"]
        )
        assert payload["settings"]["COMPUTEMCP_WRITABLE_SANDBOX_DIR"] == (
            original_payload["COMPUTEMCP_WRITABLE_SANDBOX_DIR"]
        )
        assert payload["settings"] == raw_settings
        assert payload["settings_path"] == settings_path


# -- settings builder / preview sanitizer --------------------------------


def test_login_compute_hooks_settings_paths_preview_and_side_effects(tmp_path):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    settings = environment_settings_for_plan(target, plan)
    # The full hook line includes touch; builder preserves the configured line.
    assert "login-hook" in settings["COMPUTEMCP_PROVISION_ENV"]
    assert "compute-hook" in settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"]
    assert settings["COMPUTEMCP_PROVISION_ENV"] != settings[
        "COMPUTEMCP_COMPUTE_PROVISION_ENV"
    ]
    # Pure builder: no layout dirs, hooks, pin or build side effects.
    assert not (tmp_path / "storage").exists()
    assert not (tmp_path / "homes").exists()
    assert not (tmp_path / "login-hook").exists()
    assert not (tmp_path / "compute-hook").exists()
    # Distinct queue environments have distinct paths/hooks.
    plan_q2 = _plan(config, queue="q2")
    settings_q2 = environment_settings_for_plan(target, plan_q2)
    assert settings_q2["COMPUTEMCP_ENVIRONMENT_DIR"] != settings[
        "COMPUTEMCP_ENVIRONMENT_DIR"
    ]
    assert "q2-login" in settings_q2["COMPUTEMCP_PROVISION_ENV"]
    assert settings_q2["COMPUTEMCP_BUILD_LOCATION"] == "compute"
    assert settings_q2["COMPUTEMCP_PROVISION_ENV"] != settings[
        "COMPUTEMCP_PROVISION_ENV"
    ]

    sanitized = sanitize_environment_settings(settings)
    for key in (
        "COMPUTEMCP_ENVIRONMENT_DIR",
        "COMPUTEMCP_IMAGE_DIR",
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR",
        "COMPUTEMCP_SANDBOX_DIR",
        "COMPUTEMCP_HOME_BASE",
        "COMPUTEMCP_CLEAN_IMAGE",
        "COMPUTEMCP_PROVISION_ENV",
        "COMPUTEMCP_COMPUTE_PROVISION_ENV",
    ):
        assert sanitized[key] == "", key
    assert sanitized["COMPUTEMCP_ENVIRONMENT"] == "dev"
    assert sanitized["COMPUTEMCP_DEPLOYMENT_ID"] == settings[
        "COMPUTEMCP_DEPLOYMENT_ID"
    ]
    assert sanitized["COMPUTEMCP_SSH_USER"] == "developer"
    assert sanitized["COMPUTEMCP_ROOT_MODE"] == "fakeroot"

    # Bundle transport validation accepts the v2 settings and rejects unknown
    # keys, partial identities, cross-client writable roots and bad modes.
    base, _ = _validated_settings(settings)
    # Persisted managed settings keep both hook keys unchanged so the gateway
    # shareable-profile fingerprint can compare login and compute hooks.
    assert base["COMPUTEMCP_PROVISION_ENV"] == (
        settings["COMPUTEMCP_PROVISION_ENV"]
    )
    assert base["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == (
        settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"]
    )
    assert "login-hook" in base["COMPUTEMCP_PROVISION_ENV"]
    assert "compute-hook" in base["COMPUTEMCP_COMPUTE_PROVISION_ENV"]
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings={**base, "COMPUTEMCP_UNKNOWN": "x"},
            settings_path=f"{base['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="job-1",
        )
    partial = dict(base)
    partial.pop("COMPUTEMCP_QUEUE")
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=partial,
            settings_path=f"{base['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="job-1",
        )
    cross = dict(base)
    cross["COMPUTEMCP_WRITABLE_SANDBOX_DIR"] = base[
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR"
    ].replace("/agents/alpaka/", "/agents/other/")
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=cross,
            settings_path=f"{cross['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="job-1",
        )


def test_environment_settings_falls_back_to_bundle_provision_env_per_stage(tmp_path):
    path, config, target = _load(tmp_path, q1_provision_env=False)
    plan = _plan(config, queue="q1")
    settings = environment_settings_for_plan(target, plan)
    profile = config.policy_snapshot.targets["site"].queues["q1"]
    assert profile.provision_env == QueueProvisionEnv()
    assert settings["COMPUTEMCP_PROVISION_ENV"] == "true"
    assert settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"] == "true"
    assert settings["COMPUTEMCP_BUILD_SETUP_DIGEST"] == build_setup_digest_for(
        profile,
        build_location="login",
        bundle_provision_env=("true",),
    )
    assert build_setup_digest_for(
        profile,
        build_location="compute",
        bundle_provision_env=("true",),
    ) == build_setup_digest_from_hooks("compute", ("true",))
    # Explicit queue stage hooks still override the target-level fallback.
    explicit_path, explicit_config, explicit_target = _load(
        tmp_path / "explicit", q1_provision_env=True
    )
    explicit_plan = _plan(explicit_config, queue="q1")
    explicit_settings = environment_settings_for_plan(explicit_target, explicit_plan)
    assert "login-hook" in explicit_settings["COMPUTEMCP_PROVISION_ENV"]
    assert "compute-hook" in explicit_settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"]


# -- account precedence / reload mismatch --------------------------------


def test_two_container_accounts_route_unchanged_and_mismatch_rejected(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    assert target.user == "site-login"
    dev_plan = _plan(config, queue="q1", environment="dev")
    clean_plan = _plan(config, queue="q1", environment="bench")
    dev_settings = environment_settings_for_plan(target, dev_plan)
    clean_settings = environment_settings_for_plan(target, clean_plan)
    assert dev_settings["COMPUTEMCP_SSH_USER"] == "developer"
    assert clean_settings["COMPUTEMCP_SSH_USER"] == "runner"
    assert dev_settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot"
    assert clean_settings["COMPUTEMCP_ROOT_MODE"] == "clean"
    # The route login account never changes and is not carried in the container
    # deployment settings.
    assert target.user == "site-login"
    assert "site-login" not in "\\n".join(dev_settings.values())
    assert container_login_user(target) == "ubuntu"
    # Different accounts get separate deployment directories even on one route.
    assert dev_settings["COMPUTEMCP_ENVIRONMENT_DIR"] != clean_settings[
        "COMPUTEMCP_ENVIRONMENT_DIR"
    ]
    assert dev_settings["COMPUTEMCP_HOME_BASE"] != clean_settings[
        "COMPUTEMCP_HOME_BASE"
    ]
    _validated_settings(dev_settings)
    _validated_settings(clean_settings, job_id="job-2")

    # A plan whose root_mode/user/clean artifact disagrees with the configured
    # environment is rejected instead of being downgraded/switched.
    base_plan = dev_plan
    bad_user = dataclasses.replace(base_plan, container_user="runner")
    with pytest.raises((BundleError, ValueError)):
        environment_settings_for_plan(target, bad_user)
    bad_root = dataclasses.replace(clean_plan, root_mode="fakeroot")
    with pytest.raises((BundleError, ValueError)):
        environment_settings_for_plan(target, bad_root)
    bad_digest = dataclasses.replace(
        clean_plan, image_digest="sha256:" + "0" * 64
    )
    with pytest.raises((BundleError, ValueError)):
        environment_settings_for_plan(target, bad_digest)
    # Invalid/root accounts are rejected by config and layout/settings paths.
    with pytest.raises(ConfigError):
        container_login_user(target, type("E", (), {"container_user": "root"})())
    with pytest.raises(ConfigError):
        container_login_user(target, type("E", (), {"container_user": "Bad User"})())
    # A fakeroot deployment settings with clean artifacts is rejected; a clean
    # deployment settings without digest is rejected.
    forged = dict(_validated_settings(dev_settings)[0])
    forged["COMPUTEMCP_CLEAN_IMAGE"] = "/scratch/clean.sif"
    forged["COMPUTEMCP_IMAGE_DIGEST"] = "sha256:" + "f" * 64
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=forged,
            settings_path=f"{forged['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="job-1",
        )
    forged_clean = dict(_validated_settings(clean_settings, job_id="job-2")[0])
    forged_clean["COMPUTEMCP_IMAGE_DIGEST"] = ""
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=forged_clean,
            settings_path=f"{forged_clean['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="job-2",
        )


# -- Build manifest v2 / running job original generation --------------------


def test_manifest_v2_fields_and_mutable_tag_no_false_verification(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    settings = environment_settings_for_plan(target, plan)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    payload = deployment_manifest_payload(
        layout,
        recipe_build_revision=plan.recipe_build_revision,
        root_mode=settings["COMPUTEMCP_ROOT_MODE"],
        container_user=settings["COMPUTEMCP_SSH_USER"],
        runtime=settings["COMPUTEMCP_CONTAINER_RUNTIME"],
        image=settings["COMPUTEMCP_IMAGE"],
        gpus=settings["COMPUTEMCP_GPU_VENDORS"],
        build_location=settings["COMPUTEMCP_BUILD_LOCATION"],
        architecture=settings["COMPUTEMCP_ARCHITECTURE"],
        build_setup_digest=settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=settings["COMPUTEMCP_BUILD_HELPER_REVISION"],
        build_revision=settings["COMPUTEMCP_BUILD_REVISION"],
    )
    assert payload["format_version"] == 2
    assert payload["build_manifest_version"] == 2
    assert payload["build_setup_digest"] == settings[
        "COMPUTEMCP_BUILD_SETUP_DIGEST"
    ]
    assert payload["build_helper_revision"] == settings[
        "COMPUTEMCP_BUILD_HELPER_REVISION"
    ]
    assert payload["build_revision"] == "0"
    assert payload["source_identity"]["kind"] == "mutable-tag"
    assert payload["source_identity"]["verified"] is False
    assert payload["source_identity_verified"] is False
    # A mutable tag can never be published as digest-verified.
    with pytest.raises(BundleError, match="mutable OCI tag"):
        deployment_manifest_payload(
            layout,
            recipe_build_revision=plan.recipe_build_revision,
            root_mode="fakeroot",
            container_user="developer",
            runtime="apptainer",
            image="docker://ubuntu:24.04",
            gpus=["nvidia"],
            build_location="login",
            architecture="x86_64",
            build_setup_digest=settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
            build_helper_revision=settings[
                "COMPUTEMCP_BUILD_HELPER_REVISION"
            ],
            build_revision="0",
            source_identity={
                "kind": "mutable-tag",
                "ref": "docker://ubuntu:24.04",
                "digest": None,
                "verified": True,
            },
        )
    # A digest-pinned OCI reference is verified.
    pinned = deployment_manifest_payload(
        layout,
        recipe_build_revision=plan.recipe_build_revision,
        root_mode="fakeroot",
        container_user="developer",
        runtime="apptainer",
        image="docker://ubuntu:24.04@sha256:" + "b" * 64,
        gpus=["nvidia"],
        build_location="login",
        architecture="x86_64",
        build_setup_digest=settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=settings["COMPUTEMCP_BUILD_HELPER_REVISION"],
        build_revision="pinned",
    )
    assert pinned["source_identity"]["kind"] == "oci-digest"
    assert pinned["source_identity"]["verified"] is True
    assert pinned["source_identity_verified"] is True


def test_running_job_resolves_original_generation_after_rebuild(tmp_path):
    path, config, target = _load(tmp_path)
    old_plan = _plan(config, queue="q1")
    old_settings = environment_settings_for_plan(target, old_plan)
    old_layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    Path(old_layout.image_dir).mkdir(parents=True, exist_ok=True)
    Path(old_layout.sandbox_template).mkdir(parents=True, exist_ok=True)
    old_payload = deployment_manifest_payload(
        old_layout,
        recipe_build_revision=old_settings["COMPUTEMCP_RECIPE_BUILD_REVISION"],
        root_mode=old_settings["COMPUTEMCP_ROOT_MODE"],
        container_user=old_settings["COMPUTEMCP_SSH_USER"],
        runtime=old_settings["COMPUTEMCP_CONTAINER_RUNTIME"],
        image=old_settings["COMPUTEMCP_IMAGE"],
        gpus=old_settings["COMPUTEMCP_GPU_VENDORS"],
        build_location=old_settings["COMPUTEMCP_BUILD_LOCATION"],
        architecture=old_settings["COMPUTEMCP_ARCHITECTURE"],
        build_setup_digest=old_settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=old_settings[
            "COMPUTEMCP_BUILD_HELPER_REVISION"
        ],
        build_revision=old_settings["COMPUTEMCP_BUILD_REVISION"],
    )
    Path(old_layout.manifest_path).write_text(
        json.dumps(old_payload, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    old_manifest = Path(old_layout.manifest_path).read_bytes()

    # Rebuild with an edited login module setup line: new generation, while the
    # old generation and its manifest anchor the running job's frozen settings.
    _write_config(
        tmp_path,
        login_hook="touch {tmp}/login-hook-rebuilt",
    )
    config2 = load_config(path, token_file=str(tmp_path / "tokens.toml"))
    target2 = config2.targets["site"]
    new_plan = _plan(config2, queue="q1")
    new_settings = environment_settings_for_plan(target2, new_plan)
    new_layout = environment_deployment_layout(
        target2, "q1", "dev", principal="alpaka"
    )
    assert new_settings["COMPUTEMCP_BUILD_SETUP_DIGEST"] != (
        old_settings["COMPUTEMCP_BUILD_SETUP_DIGEST"]
    )
    assert new_plan.recipe_build_revision != old_plan.recipe_build_revision
    assert new_layout.generation != old_layout.generation
    assert old_settings["COMPUTEMCP_IMAGE_DIR"] == old_layout.image_dir
    assert Path(old_layout.manifest_path).read_bytes() == old_manifest
    # A running job's frozen settings still validate against its own manifest;
    # the new generation has separate paths.
    old_wire, _ = _validated_settings(old_settings, job_id="job-old")
    assert old_wire["COMPUTEMCP_IMAGE_DIR"] == old_layout.image_dir
    assert new_settings["COMPUTEMCP_IMAGE_DIR"] != old_layout.image_dir


def test_environment_layout_rejects_removed_compute_node_build_location_alias(
    tmp_path,
):
    _path, _config, target = _load(tmp_path)
    for recipe in (
        {"build_location": "compute-node"},
        {"build-location": "compute-node"},
    ):
        with pytest.raises(
            bundle_module.DeploymentLayoutError, match="build_location"
        ):
            environment_deployment_layout(
                target, "q1", "dev", recipe=recipe
            )

def test_bundle_script_filter_rejects_sbatch_pbs_and_bsub_directives():
    for script in (
        b"#!/bin/bash\n#SBATCH --wrap=evil\n",
        b"#!/bin/bash\n  #sbatch --export=ALL\n",
        b"#!/bin/bash\n#PBS -l nodes=1\n",
        b"#!/bin/bash\n#pbs -N name\n",
        b"#!/bin/bash\n  #BSUB -n 2\n",
        b"#!/bin/bash\n\t#bsub -q queue\n",
    ):
        with pytest.raises(bundle_module._RequestRejected) as rejected:
            bundle_module._script_bytes_from_value(
                script, strict_base64_str=False
            )
        assert rejected.value.code == "prohibited_script_directive"
    clean = b"#!/bin/bash\necho scheduler directives are absent\n"
    assert (
        bundle_module._script_bytes_from_value(clean, strict_base64_str=False)
        == clean
    )


def test_bundle_layout_rejects_state_and_deploy_overlap_with_homes(tmp_path):
    path, config, target = _load(tmp_path)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    env_home = layout.home_base

    # home_base resolves inside the target state tree.
    state_root = tmp_path / "state-root"
    container = dataclasses.replace(
        target.container, storage_root=str(state_root)
    )
    overlapping_home = dataclasses.replace(
        target,
        container=container,
        home_base=str(state_root / "site" / "state"),
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="overlaps the state"
    ):
        environment_deployment_layout(
            overlapping_home, "q1", "dev", principal="alpaka"
        )

    # storage-root places the state tree inside the resolved home_base.
    container = dataclasses.replace(
        target.container, storage_root=env_home
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="overlaps the state"
    ):
        environment_deployment_layout(
            dataclasses.replace(target, container=container),
            "q1",
            "dev",
            principal="alpaka",
        )

    # container host-home overlaps the state tree.
    container = dataclasses.replace(
        target.container,
        host_home=f"{layout.storage_root}/site/state/agent",
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="host-home"
    ):
        environment_deployment_layout(
            dataclasses.replace(target, container=container),
            "q1",
            "dev",
            principal="alpaka",
        )

    # Explicit deploy-dir overlaps the resolved home_base.
    bundle_cfg = dataclasses.replace(
        target.bundle, deploy_dir=env_home + "/deploy"
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="overlaps the deploy"
    ):
        environment_deployment_layout(
            dataclasses.replace(target, bundle=bundle_cfg),
            "q1",
            "dev",
            principal="alpaka",
        )

    # deploy-dir must not equal, contain or sit inside the state tree.
    state_path = f"{layout.storage_root}/site/state"
    for bad_deploy in (
        state_path,
        state_path + "/bundle",
        f"{layout.storage_root}/site",
    ):
        bundle_cfg = dataclasses.replace(
            target.bundle, deploy_dir=bad_deploy
        )
        with pytest.raises(
            bundle_module.DeploymentLayoutError,
            match="overlaps the state path",
        ):
            environment_deployment_layout(
                dataclasses.replace(target, bundle=bundle_cfg),
                "q1",
                "dev",
                principal="alpaka",
            )

    # Runtime layout validation also rejects a programmatically injected
    # non-canonical deploy-dir traversal instead of comparing it as text.
    bad_bundle = dataclasses.replace(target.bundle)
    object.__setattr__(
        bad_bundle, "deploy_dir", state_path + "/../deploy"
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="deploy_dir"
    ):
        environment_deployment_layout(
            dataclasses.replace(target, bundle=bad_bundle),
            "q1",
            "dev",
            principal="alpaka",
        )

    # Managed settings with an overlapping home_base fail closed too.
    plan = _plan(config, queue="q1")
    settings = environment_settings_for_plan(
        target, plan, principal="alpaka", kind="private"
    )
    bad = dict(settings)
    bad["COMPUTEMCP_HOME_BASE"] = (
        settings["COMPUTEMCP_STORAGE_ROOT"] + "/site/state"
    )
    with pytest.raises(bundle_module._RequestRejected) as rejected:
        _validated_settings(bad)
    assert rejected.value.code == "invalid_settings"


def test_bundle_layout_rejects_homes_overlapping_storage_and_environment(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    storage = target.container.storage_root
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    # Resolved home_base under storage-root (outside state/deploy) is rejected.
    bad_home = dataclasses.replace(
        target, home_base=f"{storage}/site"
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="storage-root"
    ):
        environment_deployment_layout(
            bad_home, "q1", "dev", principal="alpaka"
        )
    # Resolved home_base nested in the environment tree is rejected.
    env_home_base = dataclasses.replace(
        target, home_base=layout.environment_dir
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="environment"
    ):
        environment_deployment_layout(
            env_home_base, "q1", "dev", principal="alpaka"
        )
    # container.host_home under storage-root is rejected too.
    bad_host = dataclasses.replace(
        target.container, host_home=f"{storage}/host-home"
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="storage-root"
    ):
        environment_deployment_layout(
            dataclasses.replace(target, container=bad_host),
            "q1",
            "dev",
            principal="alpaka",
        )
    # Managed settings reject the same overlaps and the optional host-home.
    base_settings = environment_settings_for_plan(
        target, _plan(config, queue="q1"), principal="alpaka", kind="private"
    )
    for bad_value in (
        f"{storage}/home",
        layout.environment_dir,
        f"{storage}/site/queues/q1/environments/dev/home",
    ):
        forged = dict(base_settings)
        forged["COMPUTEMCP_HOME_BASE"] = bad_value
        with pytest.raises(bundle_module._RequestRejected) as rejected:
            _validated_settings(forged)
        assert rejected.value.code == "invalid_settings"
    forged_host = dict(base_settings)
    forged_host["COMPUTEMCP_HOST_HOME"] = f"{storage}/host-home"
    with pytest.raises(bundle_module._RequestRejected):
        _validated_settings(forged_host)


def test_bundle_settings_reject_explicit_state_dir_overlaps(tmp_path):
    _path, config, target = _load(tmp_path)
    storage = target.container.storage_root
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    settings = environment_settings_for_plan(
        target, _plan(config, queue="q1"), principal="alpaka", kind="private"
    )
    base, _parsed = _validated_settings(settings)
    bad_states = (
        storage,
        f"{storage}/bundle",
        layout.environment_dir,
        layout.image_dir,
        layout.writable_root,
        settings["COMPUTEMCP_HOME_BASE"] + "/state",
    )
    for bad_state in bad_states:
        forged = dict(base)
        forged["COMPUTEMCP_STATE_DIR"] = bad_state
        with pytest.raises(bundle_module._RequestRejected) as rejected:
            bundle_module._validate_v2_settings_dict(forged)
        assert rejected.value.code == "invalid_settings"
    # A custom state directory disjoint from every protected tree stays valid.
    valid = dict(base)
    valid["COMPUTEMCP_STATE_DIR"] = "/scratch/operator/custom-state/job-1"
    bundle_module._validate_v2_settings_dict(valid)


def test_shipped_slurm_gpu_apptainer_example_layout_is_start_safe(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\nalpaka = "token-alpaka"\n', encoding="utf-8"
    )
    config = load_config(
        repo / "examples" / "slurm-gpu-apptainer.toml",
        token_file=str(tokens),
    )
    target = config.targets["myTargetHost"]
    plan = _plan(config, target_name="myTargetHost", queue="gpu", environment="development")
    layout = environment_deployment_layout(
        target, "gpu", "development", principal="alpaka"
    )
    for home in (target.home_base, target.container.host_home):
        assert home
        for protected in (
            layout.storage_root,
            layout.environment_dir,
            layout.image_dir,
            layout.writable_root,
            f"{layout.storage_root}/myTargetHost/state",
        ):
            assert not _layout_paths_overlap(home, protected)
    settings = environment_settings_for_plan(
        target, plan, principal="alpaka", kind="private"
    )
    _validated_settings(settings)
    assert settings["COMPUTEMCP_HOME_BASE"] == layout.home_base


def test_constraints_from_plan_keeps_node_shape_for_partial_multi_node():
    from types import SimpleNamespace

    from compute_mcp.bundle import SlurmOpsTransport

    plan = SimpleNamespace(
        association=SimpleNamespace(
            account="proj",
            qos="normal",
            use_site_account=False,
            use_site_qos=False,
        ),
        partition="gpu-long",
        walltime_minutes=10,
        resources=SimpleNamespace(nodes=2, gpus=2),
        node_shape=SimpleNamespace(gpus=4, cpus=48, memory_mib=300000),
    )
    constraints = SlurmOpsTransport._constraints_from_plan(plan)
    assert (
        constraints.nodes,
        constraints.gpus_per_node,
        constraints.cpus_per_node,
        constraints.mem_mib_per_node,
    ) == (2, 1, 48, 300000)


async def test_test_plan_rejects_malformed_plan_without_raising(monkeypatch):
    from types import SimpleNamespace

    from compute_mcp import slurm_policy
    from compute_mcp.bundle import SlurmOpsTransport

    client = SlurmOpsTransport("site")
    candidate = SimpleNamespace(
        sbatch_argv=("--parsable",),
        sbatch_script=b"#!/bin/sh\n",
        renderer_revision="renderer-1",
        plan_digest=None,
    )
    plan = SimpleNamespace(plan_digest="sha256:" + "a" * 64, rendered=candidate)

    def _raise_plan_invalid(*args, **kwargs):
        raise slurm_policy.PlanInvalid("rendered plan is invalid")

    monkeypatch.setattr(slurm_policy, "render_plan", _raise_plan_invalid)
    result = await client.test_plan("site", plan, request_id="bad-render")
    assert result.status == "rejected"
    assert result.code == "invalid_rendered_plan"

    digest = "sha256:" + "a" * 64
    malformed = SimpleNamespace(
        association=SimpleNamespace(
            account="proj",
            qos="normal",
            use_site_account=False,
            use_site_qos=False,
        ),
        partition="gpu-long",
        walltime_minutes=10,
        plan_digest=digest,
        rendered=SimpleNamespace(
            sbatch_argv=("--test-only",),
            sbatch_script=b"#!/bin/sh\n",
            renderer_revision="renderer-1",
            plan_digest=digest,
        ),
    )
    result = await client.test_plan("site", malformed, request_id="bad-plan")
    assert result.status == "rejected"
    assert result.code == "invalid_constraints"


def test_dispatch_direct_closed_connection_maps_route_not_connected(tmp_path):
    import asyncio
    from types import SimpleNamespace

    from compute_mcp.bundle import SlurmOpsTransport

    class ClosedConn:
        closed = True

        def is_closed(self):
            return True

    calls = []

    async def fake_runner(*args, **kwargs):
        calls.append(True)
        raise AssertionError("closed connection must not start a helper")

    target = SimpleNamespace(name="site")
    client = SlurmOpsTransport(
        target,
        connection=ClosedConn(),
        helper_runner=fake_runner,
        deploy_dir="/scratch/agent/bundle",
    )

    async def _run():
        return await client._dispatch_direct(
            target,
            "INSPECT",
            "closed-direct",
            b"{}",
            timeout=1.0,
        )

    result = asyncio.run(_run())
    assert result.status == "unavailable"
    assert result.code == "route_not_connected"
    assert calls == []


def test_dispatch_mux_closed_raw_multiplexer_maps_route_not_connected():
    import asyncio
    from types import SimpleNamespace

    from compute_mcp.bundle import SlurmOpsTransport
    from compute_mcp.mux import ConnectionClosed

    class ClosedRawMux:
        closed = True
        negotiated_version = 3
        negotiated_capabilities = frozenset({"INSPECT"})

        def __init__(self):
            self.calls = []

        async def typed_request(self, *args, **kwargs):
            self.calls.append(True)
            raise ConnectionClosed("closed")

    target = SimpleNamespace(name="site")
    mux = ClosedRawMux()
    client = SlurmOpsTransport(target, mux=mux)

    async def _run():
        return await client._dispatch_mux(
            target,
            mux,
            "INSPECT",
            "closed-mux",
            b"{}",
            timeout=1.0,
            bucket="inspect",
        )

    result = asyncio.run(_run())
    assert result.status == "unavailable"
    assert result.code == "route_not_connected"
    assert mux.calls == []


def test_session_mapping_response_enforces_max_response_bytes():
    import asyncio

    from types import SimpleNamespace

    from compute_mcp.bundle import SlurmOpsTransport

    class MappingSession:
        negotiated_protocol = 3
        capabilities = frozenset({"INSPECT"})

        def __init__(self, responses):
            self.responses = list(responses)

        async def request(self, op, payload, *, request_id, timeout=None):
            return self.responses.pop(0)

    base = {
        "status": "ok",
        "code": "ok",
        "records": [{"blob": ""}],
        "observed_at": None,
        "parser_version": "p",
        "remote_cost": 1,
    }
    padded = {
        **base,
        "records": [{"blob": "x" * 193}],
    }
    assert len(
        json.dumps(
            padded,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    ) == 300

    session = MappingSession([padded, base])
    target = SimpleNamespace(name="site")
    client = SlurmOpsTransport(
        target,
        session=session,
        max_response_bytes=256,
    )

    async def _run():
        oversized = await client._dispatch_session(
            session,
            "INSPECT",
            "mapping-oversized",
            {},
            b"{}",
            timeout=1.0,
            bucket="inspect",
        )
        valid = await client._dispatch_session(
            session,
            "INSPECT",
            "mapping-valid",
            {},
            b"{}",
            timeout=1.0,
            bucket="inspect",
        )
        return oversized, valid

    oversized, valid = asyncio.run(_run())
    assert oversized.status == "truncated"
    assert oversized.code == "output_truncated"
    assert valid.status == "ok"
    assert valid.code == "ok"
    assert valid.records == ({"blob": ""},)


# -- derived clean root mode ------------------------------------------------


def _manifest_for(settings, plan, layout, *, sif_digest=None, derived_source=None):
    extra = {}
    if settings.get("COMPUTEMCP_CLEAN_SOURCE") == "derived":
        extra = {
            "clean_source": "derived",
            "derived_source_revision": settings[
                "COMPUTEMCP_DERIVED_SOURCE_REVISION"
            ],
            "derived_source": derived_source
            or {
                "kind": "shared-sandbox",
                "generation": settings[
                    "COMPUTEMCP_DERIVED_SOURCE_REVISION"
                ].split(":", 1)[1],
                "stamp": "a" * 32,
            },
            "sif_digest": sif_digest or ("sha256:" + "b" * 64),
        }
    return deployment_manifest_payload(
        layout,
        recipe_build_revision=settings["COMPUTEMCP_RECIPE_BUILD_REVISION"],
        root_mode=settings["COMPUTEMCP_ROOT_MODE"],
        container_user=settings["COMPUTEMCP_SSH_USER"],
        runtime=settings["COMPUTEMCP_CONTAINER_RUNTIME"],
        image=settings["COMPUTEMCP_IMAGE"],
        gpus=settings["COMPUTEMCP_GPU_VENDORS"],
        build_location=settings["COMPUTEMCP_BUILD_LOCATION"],
        architecture=settings["COMPUTEMCP_ARCHITECTURE"],
        clean_image=settings["COMPUTEMCP_CLEAN_IMAGE"],
        image_digest=settings["COMPUTEMCP_IMAGE_DIGEST"],
        build_manifest_version=2,
        build_setup_digest=settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=settings["COMPUTEMCP_BUILD_HELPER_REVISION"],
        build_revision=settings["COMPUTEMCP_BUILD_REVISION"],
        **extra,
    )


def test_derived_clean_settings_layout_identity_and_manifest(tmp_path):
    op_path, op_config, op_target = _load(tmp_path / "operator")
    op_plan = _plan(op_config, queue="q1", environment="bench")
    op_settings = environment_settings_for_plan(op_target, op_plan)
    assert op_settings["COMPUTEMCP_CLEAN_SOURCE"] == "operator"
    assert op_settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"] == ""
    assert op_settings["COMPUTEMCP_CLEAN_IMAGE"] != ""
    assert op_settings["COMPUTEMCP_IMAGE_DIGEST"].startswith("sha256:")
    op_layout = environment_deployment_layout(
        op_target, "q1", "bench", principal="alpaka"
    )
    assert op_layout.source_image_dir is None
    assert op_layout.source_shared_sandbox is None
    assert op_layout.source_stamp is None
    op_identity = environment_deployment_identity(op_target, "q1", "bench")
    for key in (
        "clean_source",
        "derived_source_revision",
        "source_image_dir",
        "source_shared_sandbox",
        "source_stamp",
    ):
        assert key not in op_identity, key
    op_manifest = _manifest_for(op_settings, op_plan, op_layout)
    for key in (
        "clean_source",
        "derived_source_revision",
        "derived_source",
        "sif_digest",
    ):
        assert key not in op_manifest, key
    assert op_manifest["source_identity"]["kind"] == "clean-sif"

    der_path, der_config, der_target = _load(
        tmp_path / "derived", bench_derived=True, bench_pin=False
    )
    der_plan = _plan(der_config, queue="q1", environment="bench")
    der_settings = environment_settings_for_plan(der_target, der_plan)
    assert der_settings["COMPUTEMCP_CLEAN_SOURCE"] == "derived"
    revision = der_settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"]
    assert revision == der_plan.derived_source_revision
    assert revision.startswith("sha256:")
    assert der_settings["COMPUTEMCP_CLEAN_IMAGE"] == ""
    assert der_settings["COMPUTEMCP_IMAGE_DIGEST"] == ""
    der_layout = environment_deployment_layout(
        der_target, "q1", "bench", principal="alpaka"
    )
    source_gen = revision.split(":", 1)[1]
    assert der_layout.source_image_dir == (
        f"{der_layout.environment_dir}/images/{source_gen}"
    )
    assert der_layout.source_shared_sandbox == (
        f"{der_layout.environment_dir}/writable/{source_gen}/shared/sandbox"
    )
    assert der_layout.source_stamp == (
        der_layout.source_shared_sandbox + ".stamp"
    )
    der_identity = environment_deployment_identity(der_target, "q1", "bench")
    assert der_identity["clean_source"] == "derived"
    assert der_identity["derived_source_revision"] == revision
    assert der_identity["source_image_dir"] == der_layout.source_image_dir
    assert der_identity["source_shared_sandbox"] == (
        der_layout.source_shared_sandbox
    )
    assert der_identity["source_stamp"] == der_layout.source_stamp
    payload = _manifest_for(der_settings, der_plan, der_layout)
    assert payload["clean_source"] == "derived"
    assert payload["derived_source_revision"] == revision
    assert payload["derived_source"] == {
        "kind": "shared-sandbox",
        "generation": source_gen,
        "stamp": "a" * 32,
    }
    assert payload["sif_digest"] == "sha256:" + "b" * 64
    assert payload["source_identity"] == {
        "kind": "derived-sandbox",
        "ref": revision,
        "digest": None,
        "verified": False,
    }
    assert payload["source_identity_verified"] is False

    # Template fallback records kind=template and stamp=template.
    template_payload = _manifest_for(
        der_settings,
        der_plan,
        der_layout,
        derived_source={
            "kind": "template",
            "generation": source_gen,
            "stamp": "template",
        },
    )
    assert template_payload["derived_source"]["kind"] == "template"
    assert template_payload["derived_source"]["stamp"] == "template"

    # Invalid derived manifest payloads fail closed.
    for bad in (
        {"sif_digest": "sha256:short"},
        {
            "derived_source": {
                "kind": "shared-sandbox",
                "generation": source_gen,
                "stamp": "bad",
            }
        },
        {
            "derived_source": {
                "kind": "template",
                "generation": source_gen,
                "stamp": "a" * 32,
            }
        },
        {
            "derived_source": {
                "kind": "other",
                "generation": source_gen,
                "stamp": "template",
            }
        },
    ):
        with pytest.raises((BundleError, ValueError)):
            _manifest_for(der_settings, der_plan, der_layout, **bad)


def test_clean_settings_validation_sanitize_and_legacy_inference(tmp_path):
    op_path, op_config, op_target = _load(tmp_path / "operator")
    op_plan = _plan(op_config, queue="q1", environment="bench")
    op_settings = environment_settings_for_plan(op_target, op_plan)
    der_path, der_config, der_target = _load(
        tmp_path / "derived", bench_derived=True, bench_pin=False
    )
    der_plan = _plan(der_config, queue="q1", environment="bench")
    der_settings = environment_settings_for_plan(der_target, der_plan)

    # Derived settings validate; legacy operator settings without
    # CLEAN_SOURCE/DERIVED_SOURCE_REVISION still infer operator.
    _, _ = _validated_settings(der_settings, job_id="derived")
    legacy = dict(_validated_settings(op_settings, job_id="legacy")[0])
    legacy.pop("COMPUTEMCP_CLEAN_SOURCE", None)
    legacy.pop("COMPUTEMCP_DERIVED_SOURCE_REVISION", None)
    parsed = bundle_module._validate_managed_binding_fields(
        settings=legacy,
        settings_path=f"{legacy['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
        managed_job_id="legacy",
    )
    assert parsed is not None

    # Mixed/wrong clean source settings and malformed derived fields fail.
    base_derived = dict(_validated_settings(der_settings, job_id="derived")[0])
    for key, value in (
        ("COMPUTEMCP_CLEAN_IMAGE", "/scratch/clean.sif"),
        ("COMPUTEMCP_IMAGE_DIGEST", "sha256:" + "f" * 64),
        ("COMPUTEMCP_DERIVED_SOURCE_REVISION", "sha256:bad"),
        ("COMPUTEMCP_CLEAN_SOURCE", "other"),
        ("COMPUTEMCP_CLEAN_SOURCE", "operator"),
    ):
        bad = dict(base_derived)
        bad[key] = value
        if key == "COMPUTEMCP_CLEAN_SOURCE" and value == "operator":
            bad["COMPUTEMCP_CLEAN_IMAGE"] = "/scratch/clean.sif"
            bad["COMPUTEMCP_IMAGE_DIGEST"] = "sha256:" + "f" * 64
        with pytest.raises(bundle_module._RequestRejected):
            bundle_module._validate_managed_binding_fields(
                settings=bad,
                settings_path=f"{bad['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
                managed_job_id="derived",
            )
    base_fakeroot = dict(
        _validated_settings(
            environment_settings_for_plan(op_target, _plan(op_config, queue="q1")),
            job_id="dev",
        )[0]
    )
    base_fakeroot["COMPUTEMCP_CLEAN_SOURCE"] = "derived"
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=base_fakeroot,
            settings_path=f"{base_fakeroot['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="dev",
        )

    # Sanitize blanks protected paths and CLEAN_IMAGE only; operator digest
    # stays visible (preview contract), while CLEAN_SOURCE is preserved.
    op_sanitized = sanitize_environment_settings(op_settings)
    assert op_sanitized["COMPUTEMCP_CLEAN_IMAGE"] == ""
    assert op_sanitized["COMPUTEMCP_IMAGE_DIGEST"] == op_settings[
        "COMPUTEMCP_IMAGE_DIGEST"
    ]
    assert op_sanitized["COMPUTEMCP_CLEAN_SOURCE"] == "operator"
    assert op_sanitized["COMPUTEMCP_DERIVED_SOURCE_REVISION"] == ""
    der_sanitized = sanitize_environment_settings(der_settings)
    assert der_sanitized["COMPUTEMCP_CLEAN_IMAGE"] == ""
    assert der_sanitized["COMPUTEMCP_IMAGE_DIGEST"] == ""
    assert der_sanitized["COMPUTEMCP_CLEAN_SOURCE"] == "derived"
    assert der_sanitized["COMPUTEMCP_DERIVED_SOURCE_REVISION"] == (
        der_settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"]
    )


@pytest.mark.parametrize("bench_root_mode", [None, "fakeroot"])
def test_request_clean_derived_settings_layout_and_identity(
    tmp_path, bench_root_mode
):
    _path, config, target = _load(
        tmp_path,
        bench_derived=True,
        bench_pin=False,
        bench_root_mode=bench_root_mode,
    )
    env = config.policy_snapshot.targets["site"].queues["q1"].environments[
        "bench"
    ]
    assert env.root_mode == bench_root_mode
    assert env.clean_image is None and env.image_digest is None
    assert env.host_key_sha256 is None
    plans = {}
    settings_by_mode = {}
    for mode in ("preview", "submit"):
        plan = resolve_effective_plan(
            config.policy_snapshot,
            PlanInput(
                principal="alpaka",
                target="site",
                kind="private",
                queue="q1",
                environment="bench",
                root_mode="clean",
            ),
            mode=mode,
        )
        plans[mode] = plan
        settings_by_mode[mode] = environment_settings_for_plan(
            target, plan, principal="alpaka", kind="private"
        )
    preview, submit = plans["preview"], plans["submit"]
    assert preview.plan_digest == submit.plan_digest
    assert preview.recipe_build_revision == submit.recipe_build_revision
    assert preview.deployment_digest == submit.deployment_digest
    assert preview.root_mode == "clean"
    assert preview.clean_source == "derived"
    assert preview.clean_image is None and preview.image_digest is None
    assert preview.derived_source_revision is not None
    assert settings_by_mode["preview"] == settings_by_mode["submit"]
    settings = settings_by_mode["preview"]
    assert settings["COMPUTEMCP_ROOT_MODE"] == "clean"
    assert settings["COMPUTEMCP_CLEAN_SOURCE"] == "derived"
    assert settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"] == (
        preview.derived_source_revision
    )
    assert settings["COMPUTEMCP_CLEAN_IMAGE"] == ""
    assert settings["COMPUTEMCP_IMAGE_DIGEST"] == ""
    assert settings["COMPUTEMCP_IMAGE"] == ""
    assert settings["COMPUTEMCP_BUILD_LOCATION"] == "login"
    assert (
        settings["COMPUTEMCP_RECIPE_BUILD_REVISION"]
        == preview.recipe_build_revision
    )

    layout = environment_deployment_layout(
        target,
        "q1",
        "bench",
        principal="alpaka",
        requested_root_mode="clean",
    )
    source_gen = preview.derived_source_revision.split(":", 1)[1]
    assert layout.generation == preview.recipe_build_revision.split(":", 1)[1]
    assert layout.source_image_dir == (
        f"{layout.environment_dir}/images/{source_gen}"
    )
    assert layout.source_shared_sandbox == (
        f"{layout.environment_dir}/writable/{source_gen}/shared/sandbox"
    )
    assert layout.source_stamp == layout.source_shared_sandbox + ".stamp"
    identity = environment_deployment_identity(
        target, "q1", "bench", requested_root_mode="clean"
    )
    assert identity["root_mode"] == "clean"
    assert identity["clean_source"] == "derived"
    assert identity["derived_source_revision"] == preview.derived_source_revision
    assert identity["source_image_dir"] == layout.source_image_dir
    payload = _manifest_for(settings, preview, layout)
    assert payload["clean_source"] == "derived"
    assert payload["derived_source_revision"] == preview.derived_source_revision
    assert payload["source_identity"]["kind"] == "derived-sandbox"


def test_plan_and_settings_determinism_preview_start_derived_and_operator(tmp_path):
    for name, kwargs in (
        ("derived", {"bench_derived": True, "bench_pin": False}),
        ("operator", {}),
    ):
        path, config, target = _load(tmp_path / name, **kwargs)
        settings_by_mode = {}
        plans = {}
        for mode in ("preview", "submit"):
            plan = resolve_effective_plan(
                config.policy_snapshot,
                PlanInput(
                    principal="alpaka",
                    target="site",
                    kind="private",
                    queue="q1",
                    environment="bench",
                ),
                mode=mode,
            )
            plans[mode] = plan
            settings_by_mode[mode] = environment_settings_for_plan(
                target, plan, principal="alpaka", kind="private"
            )
        assert plans["preview"].plan_digest == plans["submit"].plan_digest
        assert plans["preview"].recipe_build_revision == (
            plans["submit"].recipe_build_revision
        )
        assert settings_by_mode["preview"] == settings_by_mode["submit"]
        assert all(
            isinstance(value, str)
            for value in settings_by_mode["preview"].values()
        )
        if name == "derived":
            assert plans["preview"].clean_source == "derived"
            assert plans["preview"].derived_source_revision is not None
        else:
            assert plans["preview"].clean_source == "operator"
            assert plans["preview"].derived_source_revision is None
        # Settings depend only on config/policy, never on filesystem state.
        layout = environment_deployment_layout(
            target, "q1", "bench", principal="alpaka"
        )
        Path(layout.environment_dir).mkdir(parents=True, exist_ok=True)
        Path(layout.image_dir).mkdir(parents=True, exist_ok=True)
        (Path(layout.image_dir) / "manifest.json").write_text(
            "{}", encoding="utf-8"
        )
        after_settings = environment_settings_for_plan(
            target, plans["preview"], principal="alpaka", kind="private"
        )
        assert after_settings == settings_by_mode["preview"]
        assert not (tmp_path / name / "homes").exists()


@pytest.mark.parametrize(
    ("bench_derived", "bench_pin", "bench_root_mode", "expected_source"),
    [
        (True, False, None, "derived"),
        (False, True, "clean", None),
    ],
)
def test_request_clean_bundle_identity_matches_policy_with_compute_container(
    tmp_path, bench_derived, bench_pin, bench_root_mode, expected_source
):
    from compute_mcp.slurm_policy import deployment_identity_for

    _path, config, target = _load(
        tmp_path / (expected_source or "operator"),
        bench_derived=bench_derived,
        bench_pin=bench_pin,
        bench_root_mode=bench_root_mode,
        container_build_location="compute",
    )
    profile = config.policy_snapshot.targets["site"].queues["q1"]
    env = profile.environments["bench"]
    assert env.build_location == "compute"
    assert env.defaults_origin["build_location"] == "container"
    bundle_identity = environment_deployment_identity(
        target, "q1", "bench", requested_root_mode="clean"
    )
    policy_identity = deployment_identity_for(
        target, profile, env, root_mode="clean"
    )
    assert bundle_identity["root_mode"] == "clean"
    assert policy_identity["root_mode"] == "clean"
    if expected_source == "derived":
        assert bundle_identity["clean_source"] == "derived"
        assert policy_identity["clean_source"] == "derived"
    else:
        assert "clean_source" not in bundle_identity
        assert "clean_source" not in policy_identity
    assert bundle_identity["build_location"] == "login"
    assert policy_identity["build_location"] == "login"
    common_keys = sorted(set(bundle_identity) & set(policy_identity))
    for key in common_keys:
        assert bundle_identity[key] == policy_identity[key], key


@pytest.mark.parametrize("bench_root_mode", [None, "fakeroot"])
def test_request_clean_bundle_refuses_conflicting_provenance_pin_and_runtime(
    tmp_path, bench_root_mode
):
    label = bench_root_mode or "unset"
    for name, kwargs, message in (
        (
            "explicit-image",
            {"bench_extra_lines": 'image = "docker://example.invalid/clean:1"\n'},
            "conflicts with an explicit image setting",
        ),
        (
            "explicit-build-location",
            {"bench_extra_lines": 'build-location = "compute"\n'},
            "clean root_mode conflicts with an explicit build-location setting",
        ),
        (
            "recipe-provenance",
            {"bench_recipe_provenance": True},
            "conflicts with an explicit image setting",
        ),
    ):
        _path, _config, target = _load(
            tmp_path / label / name,
            bench_derived=True,
            bench_pin=False,
            bench_root_mode=bench_root_mode,
            **kwargs,
        )
        with pytest.raises(
            bundle_module.DeploymentLayoutError, match=message
        ):
            environment_deployment_identity(
                target, "q1", "bench", requested_root_mode="clean"
            )

    _path, _config, pinned_target = _load(
        tmp_path / label / "host-pin",
        bench_derived=True,
        bench_pin=True,
        bench_root_mode=bench_root_mode,
    )
    with pytest.raises(
        bundle_module.DeploymentLayoutError, match="host_key_sha256 pin"
    ):
        environment_deployment_identity(
            pinned_target, "q1", "bench", requested_root_mode="clean"
        )

    _path, _config, docker_target = _load(
        tmp_path / label / "non-apptainer",
        bench_derived=True,
        bench_pin=False,
        bench_root_mode=bench_root_mode,
    )
    docker_container = dataclasses.replace(
        docker_target.container, runtime="docker"
    )
    docker_target = dataclasses.replace(
        docker_target, container=docker_container
    )
    with pytest.raises(bundle_module.DeploymentLayoutError, match="apptainer"):
        environment_deployment_identity(
            docker_target, "q1", "bench", requested_root_mode="clean"
        )
