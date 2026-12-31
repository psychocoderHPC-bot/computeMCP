# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline end-to-end checks for wizard-generated live-matrix targets.

The real wizard renderers generate a config, the real loader validates it, and
the resulting target is driven through the real Slurm helper against FakeSlurm
or through the real Docker provisioner against the hermetic Docker stub.
"""

from __future__ import annotations

import os
import sys
import tomllib
from pathlib import Path

import pytest

_TESTS = Path(__file__).resolve().parent
_INTEGRATION = _TESTS / "integration"
for _path in (_TESTS, _INTEGRATION):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

import i1_helpers as H  # noqa: E402
from compute_mcp import jobs  # noqa: E402
from compute_mcp.allocation import compute_plan, render_args  # noqa: E402
from compute_mcp.bundle import SlurmOpsTransport  # noqa: E402
from compute_mcp.config import load_config  # noqa: E402
from compute_mcp.gateway import Gateway, build_provision_env  # noqa: E402
from compute_mcp.setup import Wizard, run_bootstrap  # noqa: E402
from test_provision_shell import (  # noqa: E402
    PROVISION,
    _Stubs,
    _base_env,
    _cleanup,
    _free_port,
    _published_port,
    _run_provision,
)

ROSI_QUEUE = "gpu-v100-int"
ROSI_ENV = "ubuntu2604"
ROSI_POOL = "rosi-wizard-pool"
ROSI_HOOKS = (
    "source /etc/profile.d/lmod.sh",
    "module load apptainer/1.5.0",
)


def _wizard(values):
    it = iter(values)

    def _input(prompt=""):
        try:
            return next(it)
        except StopIteration as exc:
            raise AssertionError(
                f"wizard asked more questions than provided: {prompt}"
            ) from exc

    return Wizard(input_fn=_input, print_fn=lambda *a, **k: None, terminal=True)


def _rosi_answers(
    *,
    storage_root: Path,
    key_path: Path,
    qos: str = "",
):
    return [
        "rosi_wiz",
        "tunnel",
        "ex_rosi",
        "widera",
        str(key_path),
        "accept-new",
        "n",
        "n",
        "client",
        "y",
        "apptainer",
        str(storage_root),
        "docker://ubuntu:26.04",
        "nvidia",
        "y",
        ",".join(ROSI_HOOKS),
        "y",
        "direct",
        "y",
        "64",
        "4",
        "380000M",
        "gpu-proportional",
        "full",
        "1",
        ROSI_QUEUE,
        "00:30:00",
        "default",
        "none",
        ROSI_QUEUE,
        ROSI_QUEUE,
        "default",
        qos,
        ROSI_ENV,
        "docker://ubuntu:26.04",
        "00:30:00",
        "00:10:00",
        ROSI_POOL,
    ]


def _managed_bundle_with_hooks(root: Path) -> Path:
    bundle_dir = H.make_managed_bundle_with_stub(root)
    stub = bundle_dir / "computemcp-provision.sh"
    content = stub.read_text(encoding="utf-8")
    needle = "    printf 'export COMPUTEMCP_STATE_DIR=%q\n' \"$STATE\"\n"
    assert needle in content
    addition = (
        "    printf 'export COMPUTEMCP_PROVISION_ENV=%q\n' "
        "\"${COMPUTEMCP_PROVISION_ENV:-}\"\n"
        "    printf 'export COMPUTEMCP_COMPUTE_PROVISION_ENV=%q\n' "
        "\"${COMPUTEMCP_COMPUTE_PROVISION_ENV:-}\"\n"
    )
    stub.write_text(content.replace(needle, needle + addition), encoding="utf-8")
    stub.chmod(0o755)
    return bundle_dir


def _docker_answers(
    *,
    name: str,
    storage_root: Path,
    key_path: Path,
    marker: Path,
):
    return [
        name,
        "tunnel",
        "ex_fwk388",
        "widera",
        str(key_path),
        "accept-new",
        "n",
        "n",
        "client",
        "y",
        "docker",
        str(storage_root),
        "rocm/dev-ubuntu-24.04:7.2",
        "amd",
        "y",
        f'export PATH="$PATH:/snap/bin",touch {marker}',
        "n",
        "n",
    ]


@pytest.fixture
def stubs(tmp_path):
    import test_provision_shell as shell

    stubs_ = _Stubs(tmp_path)
    shell._stubs_instance = stubs_
    return stubs_


async def test_wizard_rosi_slurm_config_previews_and_submits_via_fake_slurm(
    tmp_path, fake_slurm_env
):
    root = tmp_path / "rosi"
    root.mkdir()
    storage = root / "storage"
    key_path = root / "rosi_key"
    config_path = root / "config.toml"
    access = {
        "rosi_wiz": {
            "max-jobs": 2,
            "queues": {
                ROSI_QUEUE: {
                    "environments": [ROSI_ENV],
                    "max-jobs": 2,
                    "associations": True,
                }
            },
        }
    }
    answers = [
        "127.0.0.1",
        "2222",
        "n",
        "y",
        *_rosi_answers(
            storage_root=storage, key_path=key_path, qos=""
        ),
        "n",
    ]
    assert run_bootstrap(
        config_path,
        wizard=_wizard(answers),
        client_access=access,
    ) == 0

    target_text = (root / "systems" / "rosi_wiz.toml").read_text()
    raw_target = tomllib.loads(target_text)["targets"]["rosi_wiz"]
    assert raw_target["slurm"]["sbatch"]["mapping"] == {
        "nodes": "nodes",
        "gpus-per-node": "gres",
        "cpus-per-node": "cpus-per-task",
        "memory-per-node": "mem",
        "exclusive": "exclusive",
    }
    assert raw_target["slurm"]["srun"]["mapping"] == {
        "nodes": "nodes",
        "cpus-per-node": "cpus-per-task",
    }
    assert "operations" not in raw_target["slurm"]["inspect"]
    assert (
        '# operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]'
        in target_text
    )
    assert 'omit "nodes" from an explicit list to opt out of node inspection' in target_text
    assert raw_target["slurm"]["inspect"]["fields"] == [
        "partition-limits",
        "node-shapes",
        "gpu-types",
        "own-associations",
    ]
    assert raw_target["bundle"]["provision-env"] == list(ROSI_HOOKS)
    assert raw_target["queues"][ROSI_QUEUE]["use-site-qos"] is True
    assert "qos" not in raw_target["queues"][ROSI_QUEUE]
    assert "provision-env" not in raw_target["queues"][ROSI_QUEUE]

    cfg = load_config(config_path)
    target = cfg.targets["rosi_wiz"]
    policy_target = cfg.policy_snapshot.targets["rosi_wiz"]
    assert policy_target.inspect is not None
    assert policy_target.inspect.operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose", "nodes"}
    )
    assert policy_target.inspect.fields == frozenset(
        {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
    )
    assert policy_target.queues[ROSI_QUEUE].provision_env.login == ()
    assert policy_target.queues[ROSI_QUEUE].provision_env.compute == ()

    token = (root / "operator.token").read_text(encoding="utf-8").strip()
    assert token
    headers = {"Authorization": f"Bearer {token}"}

    fake_slurm = fake_slurm_env
    fake_slurm.add_partition(
        ROSI_QUEUE,
        nodes=[
            {
                "name": "gv001",
                "cpus": 64,
                "gpus": 4,
                "memory_mib": 380000,
                "gpu_type": "v100",
                "features": ["gpu"],
            }
        ],
        max_time_minutes=600,
        gpu_type="v100",
        features=("gpu",),
    )
    fake_slurm.add_account_qos_pair("default", "qos_default")

    bundle_dir = _managed_bundle_with_hooks(root)
    tools_dir = H.make_clean_tools(root / "tools", fake_slurm)
    runner = H.LocalHelperRunner(cwd=bundle_dir)
    transport = SlurmOpsTransport(
        target,
        helper_runner=runner,
        deploy_dir=str(bundle_dir),
        tools_dir=str(tools_dir),
        timeout=30.0,
    )
    gw = Gateway(
        cfg,
        state_root=root / "state",
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
    )

    async def opener(target_cfg, route, factor=None, generation=0):
        return H.ManagedTunnel(
            mux=None, route=route, deploy_dir=str(bundle_dir)
        )

    gw.route_opener = opener
    try:
        await gw.open_target("rosi_wiz")
        async with H.running_client(gw) as client:
            preview = await client.post(
                "/v1/targets/rosi_wiz/preview",
                headers=headers,
                json={"queue": ROSI_QUEUE, "environment": ROSI_ENV},
            )
            assert preview.status == 200, await preview.text()
            preview_body = await preview.json()
            preview_argv = list(preview_body["rendered"]["sbatch_argv"])
            joined = " ".join(preview_argv)
            for expected in (
                "--account=default",
                f"--partition={ROSI_QUEUE}",
                "--ntasks-per-node=1",
                "--nodes=1",
                "--gres=gpu:1",
                "--cpus-per-task=16",
                "--mem=95000M",
                "--parsable",
            ):
                assert expected in preview_argv, (expected, preview_argv)
            assert "--gpus-per-node=1" not in joined
            assert "--comment" not in joined
            assert "--qos" not in joined
            assert preview_body["queue"] == ROSI_QUEUE
            assert preview_body["environment"] == ROSI_ENV
            assert preview_body["resources"]["gpus"] == 1

            submit = await client.post(
                "/v1/targets/rosi_wiz/sbatch",
                headers=headers,
                json={
                    "queue": ROSI_QUEUE,
                    "environment": ROSI_ENV,
                    "request_id": "wizard-fake-submit",
                },
            )
            assert submit.status == 200, await submit.text()
            body = await submit.json()
            job_id = body["job_id"]
            record = gw.job_store.load_record(job_id)
            assert record.slurm_job_id
            assert record.charged is True
            assert record.state == jobs.PENDING
            assert record.queue == ROSI_QUEUE
            assert record.environment == ROSI_ENV
            canonical_job_name = jobs.managed_job_name(job_id)
            assert record.rendered_sbatch_argv[0] or record.rendered_sbatch_argv
            for expected in (
                "--account=default",
                f"--partition={ROSI_QUEUE}",
                "--gres=gpu:1",
                f"--job-name={canonical_job_name}",
                "--parsable",
            ):
                assert expected in record.rendered_sbatch_argv, (
                    expected,
                    record.rendered_sbatch_argv,
                )
            assert not any(
                arg == "--gpus-per-node=1" or arg.startswith("--gpus-per-node=")
                for arg in record.rendered_sbatch_argv
            )
            assert not any(
                arg.startswith("--comment") for arg in record.rendered_sbatch_argv
            )
            assert not any(
                arg.startswith("--qos") for arg in record.rendered_sbatch_argv
            )
            joined_hooks = "\n".join(ROSI_HOOKS)
            assert record.settings["COMPUTEMCP_PROVISION_ENV"] == joined_hooks
            assert (
                record.settings["COMPUTEMCP_COMPUTE_PROVISION_ENV"]
                == joined_hooks
            )

        real_sbatch = [
            rec
            for rec in fake_slurm.records("sbatch")
            if rec.test_only is False
        ]
        assert len(real_sbatch) == 1
        sbatch_argv = list(real_sbatch[0].argv)
        for expected in (
            "--account=default",
            f"--partition={ROSI_QUEUE}",
            "--gres=gpu:1",
            f"--job-name={canonical_job_name}",
            "--parsable",
        ):
            assert expected in sbatch_argv, (expected, sbatch_argv)
        assert not any(
            arg.startswith("--comment") for arg in sbatch_argv
        )
        assert not any(
            arg.startswith("--gpus-per-node") for arg in sbatch_argv
        )
        state = fake_slurm.read_state()
        queued = list(state["jobs"].values())
        assert len(queued) == 1
        assert queued[0]["name"] == canonical_job_name
        assert queued[0].get("comment") in (None, "")
        assert "prepare" in H.provision_actions(root / "provision.log")
    finally:
        await gw.stop()


def test_wizard_fwk388_docker_config_provisions_via_fake_docker(
    tmp_path, stubs
):
    asyncssh = pytest.importorskip("asyncssh")
    root = tmp_path / "fwk388"
    root.mkdir()
    storage = root / "storage"
    marker = root / "provision-hook.marker"
    key_path = root / "container_fwk388"
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key_path = root / "container_fwk388"
    client_key_path.write_text(
        client_key.export_private_key().decode("ascii"), encoding="ascii"
    )
    client_key_path.chmod(0o600)
    client_key_path.with_name(client_key_path.name + ".pub").write_text(
        client_key.export_public_key().decode("ascii"), encoding="ascii"
    )
    config_path = root / "config.toml"
    answers = [
        "127.0.0.1",
        "2231",
        "n",
        "y",
        *_docker_answers(
            name="fwk388_wiz",
            storage_root=storage,
            key_path=key_path,
            marker=marker,
        ),
        "n",
    ]
    assert run_bootstrap(config_path, wizard=_wizard(answers)) == 0
    cfg = load_config(config_path)
    target = cfg.targets["fwk388_wiz"]
    raw_target = tomllib.loads(
        (root / "systems" / "fwk388_wiz.toml").read_text()
    )["targets"]["fwk388_wiz"]
    assert raw_target["container"]["runtime"] == "docker"
    assert raw_target["container"]["image"] == "rocm/dev-ubuntu-24.04:7.2"
    assert raw_target["container"]["gpus"] == ["amd"]
    assert "slurm" not in raw_target
    assert "queues" not in raw_target
    assert raw_target["bundle"]["provision-env"] == [
        'export PATH="$PATH:/snap/bin"',
        f"touch {marker}",
    ]

    plan = compute_plan(target, None)
    sbatch, srun = render_args(target, plan)
    provision_env = build_provision_env(target, plan, sbatch, srun)
    container_port = _free_port()
    workdir = root / "docker"
    workdir.mkdir()
    environ = _base_env(
        target.name, Path(target.container.storage_root), container_port
    )
    environ.update(provision_env)
    environ.update(
        {
            "DOCKER_STUB_LOG": str(root / "docker.log"),
            "DOCKER_STUB_STATE": str(root / "dockerstate"),
            "DOCKER_STUB_DOCKERFILE_LOG": str(root / "Dockerfile.log"),
            "DOCKER_STUB_PUBLISHED_PORT": str(
                _published_port(container_port)
            ),
            "PATH": stubs.direct.shell_path,
        }
    )
    environ.pop("COMPUTEMCP_CONTAINER_NAME", None)
    try:
        result = _run_provision(environ, workdir, "provision")
        assert result.returncode == 0, (
            result.returncode,
            result.stdout,
            result.stderr,
        )
        assert marker.exists()
        assert provision_env["COMPUTEMCP_PROVISION_ENV"] == (
            'export PATH="$PATH:/snap/bin"\n'
            f"touch {marker}"
        )
        assert provision_env["COMPUTEMCP_IMAGE"] == (
            "rocm/dev-ubuntu-24.04:7.2"
        )
        assert provision_env["COMPUTEMCP_CONTAINER_RUNTIME"] == "docker"
        assert provision_env["COMPUTEMCP_GPU_VENDORS"] == "amd"
        dockerfile = (root / "Dockerfile.log").read_text(encoding="utf-8")
        assert "ARG BASE_IMAGE=rocm/dev-ubuntu-24.04:7.2" in dockerfile
        assert "docker://" not in dockerfile
        calls = (root / "docker.log").read_text(encoding="utf-8").splitlines()
        create_lines = [
            line for line in calls if line.startswith("docker create")
        ]
        assert create_lines, calls
        create = create_lines[0]
        container_name = f"computemcp-{os.getuid()}-{target.name}"
        assert f"--name {container_name}" in create, create
        assert "docker build" in "\n".join(calls)
        assert any(
            "rocm/dev-ubuntu-24.04:7.2" in line
            for line in calls
            if line.startswith("docker build")
        )
        assert any(line.startswith("docker start") for line in calls)
    finally:
        _cleanup()
