# SPDX-FileCopyrightText: René Widera
# SPDX-License-Identifier: ISC
"""Static contracts for interchangeable computeMCP backends.

The Protocols in this module describe the existing runtime implementations
without changing them.  Conformance is proved statically in
``tests/test_contracts.py`` by assigning each concrete implementation to its
Protocol type.  The Protocols are also marked ``runtime_checkable`` so tests
and callers can use cheap smoke checks, but ``isinstance`` is not the
conformance proof: it cannot check signatures, async-ness or return types.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, Literal, Protocol, TypedDict, runtime_checkable

if TYPE_CHECKING:
    import asyncssh

    from .bundle import (
        CapabilitySet,
        InspectRequest,
        LifecycleRequest,
        RemoteResult,
        TestOnlyRequest,
    )
    from .config import TargetConfig
    from .jobs import JobRecord, SchedulerObservation


# ---------------------------------------------------------------------------
# Scheduler boundary
# ---------------------------------------------------------------------------


class SchedulerObservationData(TypedDict):
    """Normalized mapping shape of ``jobs.SchedulerObservation``.

    ``jobs.normalize_scheduler_observation`` accepts this mapping (as well as
    the dataclass itself and legacy string/None values) and reads exactly the
    keys ``state``, ``status`` and ``code``.
    """

    state: str | None
    status: str
    code: str


@runtime_checkable  # smoke checks only; conformance is proved statically below
class SchedulerContract(Protocol):
    """Async scheduler surface implemented by ``gateway._GatewayScheduler``.

    Unlike the legacy synchronous declarations in ``jobs.Scheduler``, the
    gateway adapter exposes coroutine methods and ``JobManager._call`` awaits
    them.  ``submit`` returns a numeric scheduler id or ``"<id>;<cluster>"``
    (the existing adapter is typed as ``Any``, which is compatible with the
    narrower protocol return).
    """

    async def submit(self, record: JobRecord) -> str: ...

    async def query(
        self, record: JobRecord
    ) -> SchedulerObservation | SchedulerObservationData | str | None: ...

    async def cancel(self, record: JobRecord) -> None: ...


@runtime_checkable  # smoke checks only; conformance is proved statically below
class TokenLookupScheduler(SchedulerContract, Protocol):
    """Optional scheduler capability used via ``getattr`` by ``JobManager``.

    ``JobManager._find_by_token_async`` detects ``find_by_token`` dynamically,
    so schedulers without it remain valid ``SchedulerContract`` instances.
    """

    async def find_by_token(self, token: str) -> str | None: ...


@runtime_checkable  # smoke checks only; conformance is proved statically below
class RecordIdentityScheduler(SchedulerContract, Protocol):
    """Optional capability flag for schedulers that resolve durable records.

    ``gateway._GatewayScheduler`` sets this flag to document that managed
    dispatch resolves records by their exact durable identity rather than by
    scanning numeric scheduler ids.  It is a capability marker, so it is kept
    out of the core ``SchedulerContract``.
    """

    @property
    def accepts_record_identity(self) -> bool: ...


# ---------------------------------------------------------------------------
# Job transport boundary
# ---------------------------------------------------------------------------


class TransportCapabilityFlags(TypedDict):
    """Advertised helper capability flags from ``bundle.CapabilitySet``.

    Names mirror the boolean flags serialized by ``CapabilitySet.to_dict``.
    Capability differences are data, not different method sets: a transport
    advertises the operations it supports and rejects the rest with an
    explicit capability/protocol error.
    """

    environment_support: bool
    job_name_binding_v1: bool
    stdout_stderr_separated: bool
    test_only_estimate: bool
    build_manifest_v2: bool
    headless_jobs_v1: bool
    target_workspace_v1: bool
    job_artifacts_v1: bool
    data_source_create_v1: bool
    placement_overrides_v1: bool
    test_only_placement_verify_v1: bool
    derived_clean_v1: bool


@runtime_checkable  # smoke checks only; conformance is proved statically below
class JobTransport(Protocol):
    """Public Slurm helper transport surface used by the gateway.

    ``SlurmOpsTransport`` and its inherited ``TransportClient`` present this
    API over all three dispatch modes (injected session, v3 mux, or direct
    helper execution).  Operations that a target's helper does not advertise
    are represented through ``CapabilitySet``/``TransportCapabilityFlags`` and
    return an explicit unsupported response rather than being absent from the
    object interface.
    """

    def capabilities(self, target: TargetConfig | str | None = None) -> CapabilitySet: ...

    async def deployed_capabilities(
        self, target: TargetConfig | str | None = None
    ) -> CapabilitySet: ...

    async def inspect(
        self,
        target: TargetConfig | str | None,
        request: InspectRequest,
        *,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def test_only(
        self,
        target: TargetConfig | str | None,
        request: TestOnlyRequest,
        *,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def lifecycle(
        self,
        target: TargetConfig | str | None,
        request: LifecycleRequest,
        *,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def cancel_operation(self, request_id: str) -> bool: ...

    async def test_plan(
        self,
        target: TargetConfig | str | None,
        plan: object,
        *,
        request_id: str,
        rendered: object | None = None,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def submit_plan(
        self,
        target: TargetConfig | str | None,
        plan: object,
        *,
        managed_job_id: str,
        request_id: str,
        rendered: object | None = None,
        settings: Mapping[str, str] | None = None,
        settings_path: str | None = None,
        timeout_s: int | None = None,
        cluster: str | None = None,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def attach_job(
        self,
        target: TargetConfig | str | None,
        *,
        request_id: str,
        managed_job_id: str,
        scheduler_id: str,
        plan_digest: str,
        settings: Mapping[str, str] | None,
        settings_path: str | None,
        timeout_s: int | None = None,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def detach_job(
        self,
        target: TargetConfig | str | None,
        *,
        request_id: str,
        managed_job_id: str,
        plan_digest: str | None = None,
        scheduler_id: str | None = None,
        settings: Mapping[str, str] | None,
        settings_path: str | None,
        timeout_s: int | None = None,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def observe_job(
        self,
        target: TargetConfig | str | None,
        *,
        request_id: str,
        managed_job_id: str | None = None,
        scheduler_id: str | None = None,
        plan_digest: str | None = None,
        partition: str | None = None,
        cluster: str | None = None,
        site_user: str | None = None,
        accounting_lookback_seconds: int | None = None,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def observe_binding(
        self,
        target: TargetConfig | str | None,
        *,
        request_id: str,
        managed_job_id: str,
        plan_digest: str | None = None,
        partition: str | None = None,
        cluster: str | None = None,
        site_user: str | None = None,
        accounting_lookback_seconds: int | None = None,
        timeout: float | None = None,
    ) -> RemoteResult: ...

    async def cancel_job(
        self,
        target: TargetConfig | str | None,
        *,
        request_id: str,
        managed_job_id: str | None = None,
        scheduler_id: str | None = None,
        plan_digest: str | None = None,
        partition: str | None = None,
        cluster: str | None = None,
        site_user: str | None = None,
        timeout: float | None = None,
    ) -> RemoteResult: ...


@runtime_checkable  # smoke checks only; conformance is proved statically below
class MuxTransportContract(Protocol):
    """Mux-only multiplexer requirements used by ``TransportClient``.

    This is deliberately separate from ``JobTransport`` so session/direct
    transports are not forced to expose mux negotiation or stream hooks.
    ``TransportClient`` unwraps a wrapper with a ``mux`` attribute before using
    these members; ``mux.Multiplexer`` is the concrete implementation.
    """

    @property
    def negotiated_version(self) -> int | None: ...

    @property
    def negotiated_capabilities(self) -> frozenset[str]: ...

    @property
    def closed(self) -> bool: ...

    async def typed_request(
        self,
        operation: str,
        request_id: str,
        payload: bytes,
        *,
        timeout: float | None = None,
        max_response_bytes: int = 262144,
        on_stream: Callable[[object | None], None] | None = None,
    ) -> bytes: ...


# ---------------------------------------------------------------------------
# Container runtime capabilities
# ---------------------------------------------------------------------------

ContainerRuntimeName = Literal["apptainer", "docker", "podman"]
ContainerRootMode = Literal["fakeroot", "clean"]
ContainerBuildLocation = Literal["login", "compute"]
GpuVendor = Literal["nvidia", "amd", "intel"]


class ContainerRuntimeCapabilities(TypedDict):
    """Static capability and CLI-flag differences of the container runtimes.

    Derived from ``config.ContainerConfig`` validation and the shipped
    ``computemcp-container.sh`` (including GPU device handling and published
    port rules).  GPU runtime libraries and tool binaries (NVIDIA, AMD ROCm,
    Intel oneAPI) are taken from the image or mounted workspace/data paths;
    only device exposure flags are part of the runtime contract.
    ``build_locations`` applies to fakeroot builds; clean root mode is forced
    to a login build in both the config-v2 layout helpers and the shell.
    """

    runtime: ContainerRuntimeName
    root_modes: tuple[ContainerRootMode, ...]
    root_mode_flag: str | None
    build_locations: tuple[ContainerBuildLocation, ...]
    nvidia_gpu_args: tuple[str, ...]
    amd_gpu_args: tuple[str, ...]
    intel_gpu_args: tuple[str, ...]
    cpu_limit_flag: str | None
    memory_limit_flag: str | None
    requires_concrete_container_port: bool
    port_publish_flag: str | None


def container_runtime_capabilities(runtime: str) -> ContainerRuntimeCapabilities:
    """Return runtime capability flags for a validated container runtime name."""
    if runtime == "apptainer":
        result: ContainerRuntimeCapabilities = {
            "runtime": "apptainer",
            "root_modes": ("fakeroot", "clean"),
            "root_mode_flag": "--fakeroot",
            "build_locations": ("login", "compute"),
            "nvidia_gpu_args": ("--nv",),
            "amd_gpu_args": ("--rocm",),
            "intel_gpu_args": ("--bind", "/dev/dri"),
            "cpu_limit_flag": None,
            "memory_limit_flag": None,
            "requires_concrete_container_port": False,
            "port_publish_flag": None,
        }
        return result
    if runtime == "docker":
        result = {
            "runtime": "docker",
            "root_modes": ("fakeroot",),
            "root_mode_flag": None,
            "build_locations": ("login", "compute"),
            "nvidia_gpu_args": ("--gpus", "all"),
            "amd_gpu_args": (
                "--device",
                "/dev/kfd",
                "--security-opt",
                "seccomp=unconfined",
            ),
            "intel_gpu_args": ("--device", "/dev/dri:/dev/dri"),
            "cpu_limit_flag": "--cpus",
            "memory_limit_flag": "--memory",
            "requires_concrete_container_port": True,
            "port_publish_flag": "--publish",
        }
        return result
    if runtime == "podman":
        result = {
            "runtime": "podman",
            "root_modes": ("fakeroot",),
            "root_mode_flag": None,
            "build_locations": ("login", "compute"),
            "nvidia_gpu_args": (
                "--device",
                "nvidia.com/gpu=all",
                "--security-opt",
                "label=disable",
                "--env",
                "NVIDIA_VISIBLE_DEVICES=void",
            ),
            "amd_gpu_args": (),
            "intel_gpu_args": (),
            "cpu_limit_flag": "--cpus",
            "memory_limit_flag": "--memory",
            "requires_concrete_container_port": True,
            "port_publish_flag": "--publish",
        }
        return result
    raise ValueError(f"unsupported container runtime: {runtime!r}")


# ---------------------------------------------------------------------------
# SSH alias resolution and remote executor
# ---------------------------------------------------------------------------


class SshAliasConfig(TypedDict):
    """Exact dictionary shape returned by ``tunnel._resolve_route``.

    ``_resolve_route`` emits these keys.  ``proxy_jump`` is an input on
    ``config.TransportConfig`` consumed by ``_apply_configured_proxy_jump``,
    not a key in the resolver result.
    """

    alias: str
    hostname: str
    user: str | None
    port: int
    identityfiles: tuple[str, ...]
    pubkey: bool
    jumps: tuple[SshAliasConfig, ...]
    agent_path: str | None
    identities_only: bool


@runtime_checkable  # smoke checks only; conformance is proved statically below
class RemoteExecutor(Protocol):
    """Narrow SSH executor surface implemented by ``SSHBackend``.

    This deliberately covers only the command, PTY-session and SFTP helpers
    whose signatures line up directly with ``SSHBackend``.  ``SSHBackend`` also
    exposes connection pooling, generation fencing, routing and lifecycle
    methods used elsewhere by the gateway; those remain outside this narrow
    contract rather than forcing a broad interface or editing the backend.
    """

    async def run(
        self,
        conn: asyncssh.SSHClientConnection,
        command: str,
        cwd: str | None = None,
        timeout: float | None = None,
        env: dict[str, str] | None = None,
        stdin: bytes | str | None = None,
    ) -> asyncssh.SSHCompletedProcess: ...

    async def create_session(
        self,
        conn: asyncssh.SSHClientConnection,
        cwd: str | None,
        columns: int,
        rows: int,
        term: str = "xterm-256color",
    ) -> asyncssh.SSHClientProcess[bytes]: ...

    def sftp_client(
        self,
        conn: asyncssh.SSHClientConnection,
        max_sessions: int = 8,
    ) -> AbstractAsyncContextManager[asyncssh.SFTPClient | None]: ...
