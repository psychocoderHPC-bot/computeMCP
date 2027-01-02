# SPDX-FileCopyrightText: René Widera
# SPDX-License-Identifier: ISC
"""Static contract conformance and lightweight runtime behaviour checks."""

from __future__ import annotations

import dataclasses

import pytest

from compute_mcp.bundle import CapabilitySet, SlurmOpsTransport
from compute_mcp.config import ConfigError, ContainerConfig, TransportConfig
from compute_mcp.contracts import (
    ContainerRuntimeCapabilities,
    JobTransport,
    MuxTransportContract,
    RecordIdentityScheduler,
    RemoteExecutor,
    SchedulerContract,
    SchedulerObservationData,
    SshAliasConfig,
    TokenLookupScheduler,
    TransportCapabilityFlags,
    container_runtime_capabilities,
)
# gateway exposes no public export for its private scheduler adapter; this
# test-only import proves structural conformance without editing gateway.py.
from compute_mcp.gateway import _GatewayScheduler as GatewayScheduler  # pyright: ignore[reportPrivateUsage]
from compute_mcp.jobs import SchedulerObservation
from compute_mcp.mux import Multiplexer
from compute_mcp.ssh_backend import SSHBackend


# ---------------------------------------------------------------------------
# Static conformance proofs.  These functions must type-check under Pyright
# strict; they are never executed against real network services.
# ---------------------------------------------------------------------------


def _assert_gateway_scheduler(value: GatewayScheduler) -> SchedulerContract:
    return value


def _assert_gateway_token_lookup(value: GatewayScheduler) -> TokenLookupScheduler:
    return value


def _assert_gateway_record_identity(
    value: GatewayScheduler,
) -> RecordIdentityScheduler:
    return value


def _assert_slurm_ops_transport(value: SlurmOpsTransport) -> JobTransport:
    return value


def _assert_mux_multiplexer(value: Multiplexer) -> MuxTransportContract:
    return value


def _assert_ssh_backend(value: SSHBackend) -> RemoteExecutor:
    return value


def test_static_conformance_helpers_are_present() -> None:
    assert callable(_assert_gateway_scheduler)
    assert callable(_assert_gateway_token_lookup)
    assert callable(_assert_gateway_record_identity)
    assert callable(_assert_slurm_ops_transport)
    assert callable(_assert_mux_multiplexer)
    assert callable(_assert_ssh_backend)


# ---------------------------------------------------------------------------
# Runtime checks that do not touch the network
# ---------------------------------------------------------------------------


def test_container_runtime_capabilities_match_config_and_shell() -> None:
    apptainer = ContainerConfig(runtime="apptainer")
    docker = ContainerConfig(runtime="docker")
    app_caps = container_runtime_capabilities(apptainer.runtime)
    docker_caps = container_runtime_capabilities(docker.runtime)

    assert set(app_caps) == set(ContainerRuntimeCapabilities.__required_keys__)
    assert set(docker_caps) == set(ContainerRuntimeCapabilities.__required_keys__)

    assert app_caps["runtime"] == "apptainer"
    assert app_caps["root_modes"] == ("fakeroot", "clean")
    assert app_caps["root_mode_flag"] == "--fakeroot"
    assert app_caps["build_locations"] == ("login", "compute")
    assert app_caps["nvidia_gpu_args"] == ("--nv",)
    assert app_caps["amd_gpu_args"] == ("--rocm",)
    assert app_caps["intel_gpu_args"] == ("--bind", "/dev/dri")
    assert app_caps["cpu_limit_flag"] is None
    assert app_caps["memory_limit_flag"] is None
    assert not app_caps["requires_concrete_container_port"]
    assert app_caps["port_publish_flag"] is None

    assert docker_caps["runtime"] == "docker"
    assert docker_caps["root_modes"] == ("fakeroot",)
    assert docker_caps["root_mode_flag"] is None
    assert docker_caps["build_locations"] == ("login", "compute")
    assert docker_caps["nvidia_gpu_args"] == ("--gpus", "all")
    assert docker_caps["amd_gpu_args"] == (
        "--device",
        "/dev/kfd",
        "--security-opt",
        "seccomp=unconfined",
    )
    assert docker_caps["intel_gpu_args"] == ("--device", "/dev/dri:/dev/dri")
    assert docker_caps["cpu_limit_flag"] == "--cpus"
    assert docker_caps["memory_limit_flag"] == "--memory"
    assert docker_caps["requires_concrete_container_port"]
    assert docker_caps["port_publish_flag"] == "--publish"

    with pytest.raises(ConfigError):
        ContainerConfig(runtime="apptainer", cpus=1)
    with pytest.raises(ConfigError):
        ContainerConfig(runtime="apptainer", memory_mib=512)
    limited_docker = ContainerConfig(runtime="docker", cpus=2, memory_mib=1024)
    assert limited_docker.cpus == 2
    assert limited_docker.memory_mib == 1024

    podman_caps = container_runtime_capabilities("podman")
    assert podman_caps["runtime"] == "podman"
    assert podman_caps["root_modes"] == ("fakeroot",)
    assert podman_caps["build_locations"] == ("login", "compute")
    assert podman_caps["nvidia_gpu_args"][:2] == ("--device", "nvidia.com/gpu=all")
    assert podman_caps["amd_gpu_args"] == podman_caps["intel_gpu_args"] == ()
    assert podman_caps["requires_concrete_container_port"]

    with pytest.raises(ValueError):
        container_runtime_capabilities("containerd")


def test_transport_capability_flags_match_capability_set() -> None:
    caps = CapabilitySet(
        target="target-a",
        operations=frozenset({"INSPECT"}),
        environment_support=True,
        job_name_binding_v1=True,
        stdout_stderr_separated=True,
        test_only_estimate=True,
        build_manifest_v2=True,
        headless_jobs_v1=True,
        target_workspace_v1=True,
        job_artifacts_v1=True,
        data_source_create_v1=True,
        placement_overrides_v1=True,
        test_only_placement_verify_v1=True,
        derived_clean_v1=True,
    )
    flags: TransportCapabilityFlags = {
        "environment_support": caps.environment_support,
        "job_name_binding_v1": caps.job_name_binding_v1,
        "stdout_stderr_separated": caps.stdout_stderr_separated,
        "test_only_estimate": caps.test_only_estimate,
        "build_manifest_v2": caps.build_manifest_v2,
        "headless_jobs_v1": caps.headless_jobs_v1,
        "target_workspace_v1": caps.target_workspace_v1,
        "job_artifacts_v1": caps.job_artifacts_v1,
        "data_source_create_v1": caps.data_source_create_v1,
        "placement_overrides_v1": caps.placement_overrides_v1,
        "test_only_placement_verify_v1": caps.test_only_placement_verify_v1,
        "derived_clean_v1": caps.derived_clean_v1,
    }
    assert set(flags) == set(TransportCapabilityFlags.__required_keys__)
    assert all(value is True for value in flags.values())
    payload = caps.to_dict()
    for key in TransportCapabilityFlags.__required_keys__:
        assert payload[key] is True


def test_scheduler_protocol_surface_and_observation_keys() -> None:
    for method_name in ("submit", "query", "cancel", "find_by_token"):
        member: object = getattr(GatewayScheduler, method_name, None)
        assert callable(member)
    assert GatewayScheduler.accepts_record_identity is True

    observation_keys = set(SchedulerObservationData.__required_keys__)
    assert observation_keys == {"state", "status", "code"}
    dataclass_fields = {
        field.name for field in dataclasses.fields(SchedulerObservation)
    }
    assert observation_keys == dataclass_fields


def test_ssh_alias_config_keys_and_proxy_jump_location() -> None:
    expected_keys = {
        "alias",
        "hostname",
        "user",
        "port",
        "identityfiles",
        "pubkey",
        "jumps",
        "agent_path",
        "identities_only",
    }
    assert set(SshAliasConfig.__required_keys__) == expected_keys
    assert "proxy_jump" not in SshAliasConfig.__required_keys__
    transport = TransportConfig(ssh_targets=("route",), proxy_jump="jump")
    assert transport.proxy_jump == "jump"
