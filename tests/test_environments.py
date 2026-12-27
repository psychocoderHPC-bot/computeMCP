# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Several container environments behind the SSH login of one target.

The gateway runs against an in-process SSH login host and one SSH server per
container, so logins, channels and forwards are real.  Only the provisioning
command is played by the host: it starts and stops the containers.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from unittest.mock import AsyncMock

import asyncssh
import pytest

from compute_mcp import gateway as gateway_module
from compute_mcp.config import (
    ConfigError,
    append_client,
    append_token_hash,
    load_config,
    parse_config,
    pin_host_key,
)
from compute_mcp.gateway import Gateway, InteractiveAuthRequired, TargetSuspended
from compute_mcp.ssh_backend import SSHError
from compute_mcp.tunnel import TunnelError

TIMEOUT = 15.0
FACTOR = "123456"


# -- configuration ---------------------------------------------------------
CONFIG = """
config-version = 2

[targets.host]
user = "me"
ssh_targets = ["host"]
client_key = "{key}"
host_key_check = "off"
node_info = ["64 cores"]
connect_command = ["docker", "start", "default"]

[targets.host.container]
runtime = "docker"
storage-root = "/srv/computemcp"
image = "ubuntu:24.04"
gpus = ["nvidia"]
host-home = "/srv/home"

[targets.host.bundle]
source = "computemcp-container"

[targets.host.environments.a]

[targets.host.environments.b]
image = "rocm"
gpus = ["amd"]
idle_stop = 60

[clients.one]
token = "one"
access = {{ "host.a" = {{ max-jobs = 2 }} }}

[clients.all]
token = "all"
access = {{ "host.b" = {{ max-jobs = 1 }} }}
"""


@pytest.fixture
def config_file(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text(CONFIG.format(key=tmp_path / "key"))
    return path


def test_environments_inherit_the_target_but_own_their_container(config_file):
    targets = load_config(config_file).targets
    assert list(targets) == ["host", "host.a", "host.b"]
    default, a, b = targets.values()
    assert [t.login for t in (default, a, b)] == ["host"] * 3
    assert [t.environment_of for t in (default, a, b)] == [None, "host", "host"]
    assert a.transport == b.transport == default.transport
    assert a.node_info == default.node_info
    assert (a.container.image, a.container.gpus) == ("ubuntu:24.04", ("nvidia",))
    assert (b.container.image, b.container.gpus) == ("rocm", ("amd",))
    # Sharing the home or the default container's command would join them again.
    assert default.container.host_home == "/srv/home"
    assert a.container.host_home is None
    assert default.connect_command and not a.connect_command
    assert (a.idle_stop, b.idle_stop) == (0, 60)


def test_container_limits_are_inherited_and_overridden(config_file):
    from compute_mcp.gateway import _container_env_fields

    def limits(target):
        fields = _container_env_fields(target)
        return (
            fields["COMPUTEMCP_CONTAINER_CPUS"],
            fields["COMPUTEMCP_CONTAINER_MEMORY_MIB"],
        )

    text = config_file.read_text()
    assert {limits(t) for t in load_config(config_file).targets.values()} == {("", "")}
    config_file.write_text(
        text.replace(
            "[targets.host.container]\n",
            '[targets.host.container]\ncpus = 16\nmemory = "64G"\n',
        ).replace("idle_stop = 60\n", 'idle_stop = 60\ncpus = 0\nmemory = "0"\n')
    )
    default, a, b = load_config(config_file).targets.values()
    assert limits(default) == limits(a) == ("16", "65536")
    assert limits(b) == ("0", "0")


def test_container_sizes_are_emitted_only_when_set(config_file):
    from compute_mcp.gateway import _container_env_fields

    text = config_file.read_text()
    config_file.write_text(
        text.replace(
            "[targets.host.environments.a]\n",
            '[targets.host.environments.a]\nshm-size = "4G"\n'
            'memory = "1G"\nmemory-swap = "1G"\n',
        )
    )
    shm, swap = (
        f"COMPUTEMCP_CONTAINER_{size}_MIB" for size in ("SHM_SIZE", "MEMORY_SWAP")
    )
    default, a, b = map(
        _container_env_fields, load_config(config_file).targets.values()
    )
    assert (a[shm], a[swap]) == ("4096", "1024")
    assert not {shm, swap} & (set(default) | set(b))


@pytest.mark.parametrize(
    "line", ["cpus = -1", "cpus = true", 'cpus = "4"', 'memory = "64"', "memory = -1"]
)
def test_invalid_container_limits_are_a_load_error(config_file, line):
    text = config_file.read_text()
    config_file.write_text(text.replace("idle_stop = 60\n", f"idle_stop = 60\n{line}\n"))
    with pytest.raises(ConfigError, match=line.split(" ")[0]):
        load_config(config_file)


def test_access_to_environments_is_explicit(config_file):
    clients = load_config(config_file).clients
    assert clients["one"].may_access("host.a")
    assert not clients["one"].may_access("host")
    assert not clients["one"].may_access("host.b")
    assert clients["one"].job_limit("host.a") == 2
    assert clients["all"].may_access("host.b")
    assert not clients["all"].may_access("host.a")
    append_token_hash(config_file.with_name("tokens.toml"), "two", "two")
    append_client(config_file, "two", access={"host.b": {"max-jobs": 3}})
    assert load_config(config_file).clients["two"].job_limit("host.b") == 3
    append_token_hash(config_file.with_name("tokens.toml"), "three", "three")
    with pytest.raises(ConfigError, match="unknown target"):
        append_client(config_file, "three", access={"host.c": {"max-jobs": 1}})


def test_target_without_environments_is_unchanged(config_file):
    text = config_file.read_text()
    start, end = text.index("[targets.host.environments.a]"), text.index("[clients.one]")
    config_file.write_text(
        text[:start]
        + text[end:]
        .replace('access = { "host.a"', 'access = { "host"')
        .replace('access = { "host.b"', 'access = { "host"')
    )
    (target,) = load_config(config_file).targets.values()
    assert target.login is None and target.environment_of is None


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (("[clients.one]", '[targets."host.a"]\nuser = "x"\n[clients.one]'), "unique name"),
        (('image = "rocm"', 'user = "other"'), "unknown key"),
        (("idle_stop = 60", "idle_stop = -1"), "must not be negative"),
        (('[targets.host.bundle]\nsource = "computemcp-container"', ""), "require"),
    ],
)
def test_invalid_environments_are_rejected(config_file, change, message):
    text = config_file.read_text()
    assert change[0] in text
    config_file.write_text(text.replace(*change))
    with pytest.raises(ConfigError, match=message):
        load_config(config_file)


@pytest.mark.parametrize("split", [False, True])
def test_environment_saves_its_own_first_host_key(config_file, split):
    """accept-new is inherited; each container's key lands in its own table."""
    text = config_file.read_text().replace(
        'host_key_check = "off"', 'host_key_check = "accept-new"'
    )
    if split:
        # The environment is declared in one file, its target in another.
        text = text.replace("[targets.host.environments.a]\n", "")
        extra = config_file.with_name("a.toml")
        extra.write_text("[targets.host.environments.a]\n")
        text = f'include = ["{extra.name}"]\n' + text
    config_file.write_text(text)
    config = load_config(config_file)
    pin = "SHA256:" + "A" * 43
    pinned = pin_host_key(config, config.targets["host.a"], pin)
    assert pinned.targets["host.a"].host_key_sha256 == pin
    reloaded = load_config(config_file)
    assert reloaded.targets == pinned.targets
    assert reloaded.raw == pinned.raw
    assert reloaded.targets["host"].needs_host_key
    assert reloaded.targets["host.b"].needs_host_key


def test_environment_split_over_files_cannot_save_a_host_key(config_file):
    text = config_file.read_text().replace(
        'host_key_check = "off"', 'host_key_check = "accept-new"'
    )
    extra = config_file.with_name("b.toml")
    extra.write_text("[targets.host.environments.b]\nauto_connect = false\n")
    config_file.write_text(f'include = ["{extra.name}"]\n' + text)
    config = load_config(config_file)
    before = config_file.read_bytes(), extra.read_bytes()
    with pytest.raises(ConfigError, match="exactly one file"):
        pin_host_key(config, config.targets["host.b"], "SHA256:" + "A" * 43)
    assert (config_file.read_bytes(), extra.read_bytes()) == before


def test_environments_get_separate_home_bases():
    raw = {
        "config-version": 2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "client_key": "key",
                "home_base": "/srv-homes/",
                "container": {"runtime": "docker", "storage-root": "/srv"},
                "bundle": {"source": "computemcp-container"},
                "environments": {"a": {}},
            }
        },
        "clients": {
            "all": {
                "token": "all",
                "access": {"host.a": {"max-jobs": 1}},
            }
        },
    }
    targets = parse_config(raw).targets
    assert targets["host"].home_base == "/srv-homes"
    assert targets["host.a"].home_base == "/srv-homes/host.a"


# -- the machine -----------------------------------------------------------
class _Container(asyncssh.SSHServer):
    def __init__(self, connections):
        self.connections = connections

    def connection_made(self, conn):
        self.connections.add(conn)

    def begin_auth(self, username):
        return False


class _LoginHost(asyncssh.SSHServer):
    def __init__(self, machine):
        self.machine = machine

    def connection_made(self, conn):
        self.machine.connections.append(conn)

    def begin_auth(self, username):
        return self.machine.factor is not None

    def password_auth_supported(self):
        return True

    def validate_password(self, username, password):
        self.machine.factors.append(password)
        return password == self.machine.factor

    def connection_requested(self, *_):
        return True


class Machine:
    """A host with one SSH login and the containers provisioned on it."""

    def __init__(self, key):
        self.key = key
        self.connections = []
        self.containers = {}
        self.factor = None
        self.factors = []
        self.broken = set()

    async def start(self):
        self.login = await asyncssh.listen(
            "127.0.0.1",
            0,
            server_host_keys=[self.key],
            server_factory=lambda: _LoginHost(self),
            process_factory=self._host_command,
        )

    async def stop(self):
        for name in list(self.containers):
            self.crash(name)
        self.login.close()
        for conn in self.connections:
            conn.abort()

    @property
    def open_logins(self):
        return sum(not conn.is_closed() for conn in self.connections)

    def crash(self, name):
        server, clients, connections = self.containers.pop(name)
        server.close()
        for connection in list(connections):
            if not connection.is_closed():
                connection.abort()

    async def _host_command(self, process):
        command = process.command
        name = re.search(r"COMPUTEMCP_SYSTEM='?([^';]+)", command)
        # The command may be wrapped, e.g. in ``timeout ... bash -c '...'``.
        verb = re.search(r"computemcp-provision\.sh (provision|submit|stop)\b", command)
        verb = verb[1] if verb else None
        if verb in ("provision", "submit"):
            if name[1] in self.broken:
                process.exit(1)
                return
            if name[1] not in self.containers:
                await self._start_container(name[1])
            port = self.containers[name[1]][0].get_port()
            process.stdout.write(f"ENDPOINT 127.0.0.1:{port}\n")
        elif verb == "stop" and name[1] in self.containers:
            self.crash(name[1])
        process.exit(0)

    async def _start_container(self, name):
        clients = set()
        connections = set()

        async def run(process):
            clients.add(process)
            if process.command == "wait":
                await asyncio.sleep(60)
            process.stdout.write(name)
            process.exit(0)

        server = await asyncssh.listen(
            "127.0.0.1",
            0,
            server_host_keys=[self.key],
            server_factory=lambda: _Container(connections),
            process_factory=run,
        )
        self.containers[name] = (server, clients, connections)


@pytest.fixture
async def machine(tmp_path, monkeypatch):
    key = asyncssh.generate_private_key("ssh-ed25519")
    key.write_private_key(str(tmp_path / "key"))
    key.write_public_key(str(tmp_path / "key.pub"))
    machine = Machine(key)
    await machine.start()

    async def resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "me",
            "port": machine.login.get_port(),
            "identityfiles": (),
            "jumps": (),
        }

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", resolve)
    monkeypatch.setattr(gateway_module, "RECOVERY_POLL_SECONDS", 0.05)
    yield machine
    await machine.stop()


@pytest.fixture
async def make_gateway(machine, config_file, tmp_path):
    gateways = []

    async def make(target_keys="", **replacements):
        text = config_file.read_text()
        text = text.replace(
            "[targets.host]\n",
            "[targets.host]\nconnect_backoff_initial = 0.05\n"
            f'route_host_key_sha256 = "{machine.key.get_fingerprint()}"\n{target_keys}',
        )
        for old, new in replacements.items():
            text = text.replace(old, new)
        config_file.write_text(text)
        gateway = Gateway(load_config(config_file), state_root=tmp_path / "state")
        gateways.append(gateway)
        await gateway.start()
        return gateway

    yield make
    for gateway in gateways:
        await asyncio.wait_for(gateway.stop(), TIMEOUT)


async def run(gateway, name, command="name"):
    _target, conn = await gateway._connection_provider(name)
    result = await gateway.backend.run(conn, command, timeout=TIMEOUT)
    return result.stdout if isinstance(result.stdout, str) else result.stdout.decode()


async def until(condition):
    async with asyncio.timeout(TIMEOUT):
        while not condition():
            await asyncio.sleep(0.02)


# -- one login, several containers ----------------------------------------
async def test_environments_run_in_their_own_container_over_one_login(
    machine, make_gateway
):
    gateway = await make_gateway()
    names = ["host", "host.a", "host.b"]
    # Connecting at the same time must not race for the login either.
    assert await asyncio.gather(*(run(gateway, name) for name in names)) == names
    assert set(machine.containers) == set(names)
    assert len(machine.connections) == 1


async def test_login_closes_with_the_last_environment(machine, make_gateway):
    gateway = await make_gateway()
    for name in ("host", "host.a"):
        await gateway.connect_target(name)
    await gateway.stop_target("host")
    assert set(machine.containers) == {"host.a"}
    assert machine.open_logins == 1
    assert await run(gateway, "host.a") == "host.a"
    await gateway.stop_target("host.a")
    assert not machine.containers
    await until(lambda: machine.open_logins == 0)
    assert len(machine.connections) == 1


async def test_suspended_environment_stays_down_when_a_sibling_recovers(
    machine, make_gateway
):
    gateway = await make_gateway()
    for name in ("host.a", "host.b"):
        await gateway.connect_target(name)
    await gateway.set_target_enabled("host.a", False)
    assert machine.open_logins == 1
    assert await run(gateway, "host.b") == "host.b"
    machine.connections[0].abort()
    await until(lambda: len(machine.connections) == 2)
    await until(lambda: gateway.runtimes["host.b"].state == "connected")
    assert await run(gateway, "host.b") == "host.b"
    with pytest.raises(TargetSuspended):
        await run(gateway, "host.a")
    assert gateway.runtimes["host.a"].state == "disconnected"


async def test_suspending_the_last_user_closes_the_login(machine, make_gateway):
    gateway = await make_gateway()
    await gateway.connect_target("host.a")
    await gateway.set_target_enabled("host.a", False)
    await until(lambda: machine.open_logins == 0)
    # The container belongs to the machine; only stopping the target removes it.
    assert set(machine.containers) == {"host.a"}
    await gateway.set_target_enabled("host.a", True)
    assert len(machine.connections) == 1
    assert await run(gateway, "host.a") == "host.a"


async def test_connect_command_does_not_reach_a_suspended_target(
    machine, make_gateway, monkeypatch
):
    gateway = await make_gateway()
    dialing, resume = asyncio.Event(), asyncio.Event()

    async def refused(*args):
        dialing.set()
        await resume.wait()
        raise SSHError("refused")

    command = AsyncMock()
    monkeypatch.setattr(gateway.backend, "connection", refused)
    monkeypatch.setattr(gateway.tunnels, "run_connect_command", command)
    pending = asyncio.create_task(run(gateway, "host"))
    await asyncio.wait_for(dialing.wait(), TIMEOUT)
    await gateway.set_target_enabled("host", False)
    resume.set()
    with pytest.raises(TargetSuspended):
        await pending
    command.assert_not_called()


async def test_stopping_or_refreshing_one_keeps_commands_of_another(
    machine, make_gateway
):
    gateway = await make_gateway()
    await run(gateway, "host.a")
    running = asyncio.create_task(run(gateway, "host.a", "wait"))
    await until(lambda: len(machine.containers["host.a"][1]) == 2)
    await gateway.connect_target("host.b")
    await gateway.refresh_target("host.b")
    await gateway.stop_target("host.b")
    assert not running.done()
    assert await run(gateway, "host.a") == "host.a"
    running.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await running


async def test_failed_environment_does_not_affect_another(machine, make_gateway):
    gateway = await make_gateway()
    await gateway.connect_target("host.a")
    machine.broken.add("host.b")
    with pytest.raises(TunnelError):
        await gateway.connect_target("host.b")
    assert await run(gateway, "host.a") == "host.a"
    await gateway.stop_target("host.a")
    await until(lambda: machine.open_logins == 0)


async def test_lost_login_is_renewed_once_for_all(machine, make_gateway):
    gateway = await make_gateway()
    names = ["host.a", "host.b"]
    for name in names:
        await gateway.connect_target(name)
    machine.connections[0].abort()
    await until(lambda: len(machine.connections) == 2)
    await until(
        lambda: all(gateway.runtimes[n].state == "connected" for n in names)
    )
    assert [await run(gateway, name) for name in names] == names
    assert len(machine.connections) == 2


async def test_second_factor_is_needed_once(machine, make_gateway):
    machine.factor = FACTOR
    gateway = await make_gateway("interactive_auth = true\n")
    with pytest.raises(InteractiveAuthRequired):
        await gateway.ensure_connected("host.a")
    await gateway.connect_target("host.a", factor=FACTOR)
    assert await run(gateway, "host.b") == "host.b"
    assert machine.factors == [FACTOR]

    # Losing the login needs one new factor, which brings back both.
    machine.connections[0].abort()
    await until(lambda: all(gateway.runtimes[n].restore for n in ("host.a", "host.b")))
    with pytest.raises(InteractiveAuthRequired):
        await gateway.ensure_connected("host.b")
    await gateway.connect_target("host.b", factor=FACTOR)
    await until(lambda: gateway.runtimes["host.a"].state == "connected")
    assert machine.factors == [FACTOR] * 2


async def test_shutdown_stops_all_containers_over_one_login(machine, make_gateway):
    gateway = await make_gateway()
    # Left over from an earlier run; shutdown stops it as well.
    await machine._start_container("host.b")
    await gateway.connect_target("host")
    await gateway.stop()
    assert not machine.containers
    assert len(machine.connections) == 1
    await until(lambda: machine.open_logins == 0)


async def test_status_names_the_machine_of_an_environment(machine, make_gateway):
    gateway = await make_gateway()
    assert gateway.public_status("host.a")["environment_of"] == "host"
    assert gateway.public_status("host.a")["container_limits"] == {
        "cpus": None,
        "memory_mib": None,
    }
    assert gateway.public_status("host")["environment_of"] is None


# -- nothing stays open unnoticed -----------------------------------------
async def test_crashed_container_is_picked_up_again(machine, make_gateway):
    gateway = await make_gateway()
    await run(gateway, "host.a")
    port = machine.containers["host.a"][0].get_port()
    machine.crash("host.a")
    await until(lambda: not gateway.backend.has_connection("host.a"))
    await gateway._check_environment("host.a")
    assert gateway.runtimes["host.a"].silent_since is not None
    await gateway._check_environment("host.a")
    assert machine.containers["host.a"][0].get_port() != port
    assert gateway.runtimes["host.a"].silent_since is None
    assert await run(gateway, "host.a") == "host.a"
    assert len(machine.connections) == 1


async def test_container_that_stays_down_is_released(
    machine, make_gateway, monkeypatch
):
    gateway = await make_gateway()
    await gateway.connect_target("host.a")
    machine.crash("host.a")
    machine.broken.add("host.a")
    for _ in range(3):
        await gateway._check_environment("host.a")
    # Within the grace period the login stays open for the restart.
    assert machine.open_logins == 1
    monkeypatch.setattr(gateway_module, "CRASH_GRACE_SECONDS", 0.0)
    await gateway._check_environment("host.a")
    runtime = gateway.runtimes["host.a"]
    assert runtime.state == "disconnected"
    assert "did not answer" in runtime.last_error
    await until(lambda: machine.open_logins == 0)


async def test_unused_environment_is_stopped(machine, make_gateway):
    gateway = await make_gateway()
    for name in ("host.a", "host.b"):
        await run(gateway, name)
        gateway.runtimes[name].last_used -= 61
    with gateway._using("host.b"):
        await gateway._check_environment("host.b")
    assert set(machine.containers) == {"host.a", "host.b"}
    gateway.runtimes["host.b"].last_used -= 61
    # Only host.b sets idle_stop.
    for name in ("host.a", "host.b"):
        await gateway._check_environment(name)
    assert set(machine.containers) == {"host.a"}
    assert await run(gateway, "host.b") == "host.b"


async def test_idle_stop_ignores_naturally_closed_sessions(machine, make_gateway):
    gateway = await make_gateway()
    assert await run(gateway, "host.b") == "host.b"
    target = gateway.config.targets["host.b"]
    session = await gateway.sessions.create("all", target, None, 80, 24)
    await until(lambda: session.closed)
    assert session.id in gateway.sessions._sessions
    assert gateway.sessions.count_for_target("host.b") == 0

    runtime = gateway.runtimes["host.b"]
    runtime.last_used -= 61
    await gateway._check_environment("host.b")
    assert "host.b" not in machine.containers
    assert runtime.state == "disconnected"


async def test_target_idle_stop_watches_environments_not_default(
    machine, make_gateway
):
    gateway = await make_gateway(
        "idle_stop = 45\n", **{"idle_stop = 60\n": ""}
    )
    # The declaring target keeps its default container out of the idle policy;
    # environments inherit the target-level value.
    assert gateway.config.targets["host"].idle_stop == 0
    assert gateway.config.targets["host.a"].idle_stop == 45
    assert gateway.config.targets["host.b"].idle_stop == 45
    assert gateway._watched_environment_names() == ["host.a", "host.b"]

    for name in ("host", "host.a"):
        await run(gateway, name)
        gateway.runtimes[name].last_used -= 46
    await gateway._check_environment("host")
    for name in gateway._watched_environment_names():
        await gateway._check_environment(name)
    assert "host" in machine.containers
    assert "host.a" not in machine.containers
    assert await run(gateway, "host") == "host"


# -- Slurm -----------------------------------------------------------------
async def test_slurm_environments_share_one_route(config_file, tmp_path):
    config_file.write_text(
        config_file.read_text()
        .replace('runtime = "docker"', 'runtime = "apptainer"')
        .replace("[targets.host.bundle]", "[targets.host.slurm]\n"
                 "[targets.host.slurm.sbatch]\n"
                 "ntasks-per-node = 1\n"
                 "[targets.host.slurm.srun]\n"
                 "ntasks-per-node = 1\n[targets.host.bundle]")
    )
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        load_config(config_file)


async def test_container_only_reload_does_not_start_never_connected_environments(
    machine, make_gateway, config_file
):
    gateway = await make_gateway()
    text = config_file.read_text()
    config_file.write_text(
        text.replace("[targets.host.container]\n", "[targets.host.container]\ncpus = 1\n")
    )
    report = await gateway.reload()
    assert "host" in report["changed"]
    for name in ("host.a", "host.b"):
        assert name in report["unchanged"]
        assert gateway.runtimes[name].needs_refresh is False
        assert gateway.runtimes[name].recoverable is False
        assert gateway.runtimes[name].applied_target.container.cpus == 1
    # The 0.05 s recovery watcher must not auto-provision inherited envs.
    await asyncio.sleep(0.4)
    assert "host.a" not in machine.containers
    assert "host.b" not in machine.containers


async def test_idle_stop_stays_stopped_across_reload_and_recovery(
    machine, make_gateway, config_file
):
    gateway = await make_gateway()
    assert await run(gateway, "host.b") == "host.b"
    assert "host.b" in machine.containers
    text = config_file.read_text()
    config_file.write_text(
        text.replace("[targets.host.container]\n", "[targets.host.container]\ncpus = 1\n")
    )
    report = await gateway.reload()
    assert "host.b" in report["changed"]
    runtime = gateway.runtimes["host.b"]
    assert runtime.state == "connected"
    assert runtime.needs_refresh is False
    assert runtime.applied_target.container.cpus == 1
    runtime.last_used -= 61
    await gateway._check_environment("host.b")
    assert "host.b" not in machine.containers
    assert runtime.state == "disconnected"
    assert runtime.needs_refresh is False
    assert runtime.recoverable is False
    # Multiple watcher ticks and several backoff windows must not restart it.
    await asyncio.sleep(0.5)
    assert "host.b" not in machine.containers
    assert runtime.state == "disconnected"
    assert runtime.recovery_task is None
    # An explicit command still restarts the idle-stopped environment.
    assert await run(gateway, "host.b") == "host.b"
    assert "host.b" in machine.containers
