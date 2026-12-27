# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Targets whose SSH agent supplies every client identity.

The agents, the login hosts and the containers are real local processes and
servers; the login host only plays the provisioning helper.
"""

import dataclasses
import os
import re
import socket
import subprocess
import tomllib
from contextlib import asynccontextmanager
from pathlib import Path

import asyncssh
import pytest

from compute_mcp.config import ConfigError, SSHConfig, parse_config
from compute_mcp.gateway import Gateway
from compute_mcp.ssh_backend import SSHBackend, SSHError, make_factor_prompter
from compute_mcp.tunnel import TunnelError, TunnelManager

LOCALHOST = "127.0.0.1"
TIMEOUT = 5
PIN = "SHA256:" + "A" * 43
CONFIG = """
config-version = 2

[targets.builder]
ssh_targets = ["worker@builder.example.org"]
agent_path = "/run/user/1000/computeMCP-vault/builder.sock"
route_host_key_sha256 = "SHA256:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA"
host_key_check = "accept-new"

[targets.builder.container]
runtime = "docker"
storage-root = "/srv/computemcp"
image = "docker.io/library/ubuntu:24.04"

[targets.builder.bundle]
source = "computemcp-container"

[targets.builder.environments.test]

[clients.alpaka]
token = "secret"
access = { builder = { max-jobs = 1 }, "builder.test" = { max-jobs = 1 } }
"""


def _config(**target):
    raw = tomllib.loads(CONFIG)
    raw["targets"]["builder"].update(target)
    # Parallel test processes must not compete for the default loopback ports.
    with socket.create_server((LOCALHOST, 0)) as free:
        port = min(free.getsockname()[1], 65000)
    raw["ssh"] = {"internal_port_min": port, "internal_port_max": port + 100}
    return parse_config(raw)


def _public(key):
    return key.export_public_key().decode().strip()


# -- configuration ---------------------------------------------------------
def test_bundle_needs_only_an_agent():
    targets = _config().targets
    assert targets["builder"].agent_only
    assert targets["builder.test"].agent_only
    assert targets["builder"].client_key_sha256 is None


def test_environments_inherit_the_selected_key():
    targets = _config(client_key_sha256=PIN).targets
    assert targets["builder"].client_key_sha256 == PIN
    assert targets["builder.test"].client_key_sha256 == PIN


@pytest.mark.parametrize("key", ["client_key", "client_public_key"])
def test_a_key_file_keeps_its_own_container_identity(key):
    assert not _config(**{key: "/keys/container"}).targets["builder"].agent_only


@pytest.mark.parametrize(
    "target",
    [
        {"agent_path": "none"},
        {"agent_path": "none", "client_key_sha256": PIN},
        {"client_key": "/keys/container", "client_key_sha256": PIN},
        {"client_public_key": "/keys/container.pub", "client_key_sha256": PIN},
        {"client_key_sha256": ""},
        {"client_key_sha256": 42},
        {"client_key_sha256": "A" * 43},
        {"client_key_sha256": PIN[:-1]},
        {"client_key_sha256": PIN + "="},
    ],
)
def test_unusable_key_selection_is_a_load_error(target):
    with pytest.raises(ConfigError, match="agent_path|client_key_sha256"):
        _config(**target)


# -- agents and servers ----------------------------------------------------
class Agent:
    """An isolated ssh-agent."""

    def __init__(self, directory):
        directory.mkdir()
        self.directory = directory
        self.path = str(directory / "agent.sock")
        started = subprocess.run(
            ["ssh-agent", "-s", "-a", self.path],
            capture_output=True, text=True, check=True, timeout=TIMEOUT,
        )
        self.pid = re.search(r"SSH_AGENT_PID=(\d+)", started.stdout)[1]

    def command(self, *argv):
        subprocess.run(
            argv,
            env={**os.environ, "SSH_AUTH_SOCK": self.path, "SSH_AGENT_PID": self.pid},
            capture_output=True, check=True, timeout=TIMEOUT,
        )

    def add(self, key):
        private = self.directory / "key"
        private.write_bytes(key.export_private_key())
        private.chmod(0o600)
        self.command("ssh-add", str(private))
        private.unlink()
        return key

    def new_key(self):
        return self.add(asyncssh.generate_private_key("ssh-ed25519"))

    def remove(self, key):
        public = self.directory / "key.pub"
        public.write_bytes(key.export_public_key())
        self.command("ssh-add", "-d", str(public))


@pytest.fixture
def start_agent(tmp_path):
    agents = []

    def start(name):
        agents.append(Agent(tmp_path / name))
        return agents[-1]

    yield start
    for agent in agents:
        agent.command("ssh-agent", "-k")


@pytest.fixture
def vault(start_agent):
    """The agent of the target; it is not the ambient one."""
    return start_agent("vault")


@pytest.fixture
def decoy(start_agent, tmp_path, monkeypatch):
    """A key in the ambient agent, in ~/.ssh and in the SSH alias."""
    ambient = start_agent("ambient")
    key = ambient.new_key()
    ssh_dir = tmp_path / "home" / ".ssh"
    ssh_dir.mkdir(parents=True)
    private = ssh_dir / "id_ed25519"
    private.write_bytes(key.export_private_key())
    private.chmod(0o600)
    (ssh_dir / "id_ed25519.pub").write_bytes(key.export_public_key())
    (ssh_dir / "config").write_text(f"IdentityFile {private}\nIdentityAgent {ambient.path}\n")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("SSH_AUTH_SOCK", ambient.path)
    key.alias = f"identityfile {private}\nidentityagent {ambient.path}\nidentitiesonly yes\n"
    return key


class Host:
    """An SSH server that records the keys it is offered and the commands it runs."""

    def __init__(self, *accepted, otp=None, otp_alone=False, endpoint=None):
        self.accepted = {key.public_data for key in accepted}
        self.otp = otp
        self.otp_alone = otp_alone
        self.endpoint = endpoint
        self.host_key = asyncssh.generate_private_key("ssh-ed25519")
        self.pin = self.host_key.get_fingerprint()
        self.offered = []
        self.commands = []
        self.connections = []

    async def __aenter__(self):
        self.listener = await asyncssh.listen(
            LOCALHOST, 0, server_host_keys=[self.host_key],
            server_factory=lambda: _Server(self), process_factory=self._run,
        )
        self.port = self.listener.get_port()
        return self

    async def __aexit__(self, *_):
        self.listener.close()
        for conn in self.connections:
            conn.abort()

    async def _run(self, process):
        self.commands.append(process.command)
        if self.endpoint:
            process.stdout.write(f"ENDPOINT {LOCALHOST}:{self.endpoint.port}\n")
        process.exit(0)


class _Server(asyncssh.SSHServer):
    """Publickey login; ``otp`` must follow the key, or suffices ``otp_alone``."""

    def __init__(self, host):
        self.host = host
        self.key_done = False

    def connection_made(self, conn):
        self.host.connections.append(conn)
        if self.host.otp is None or self.host.otp_alone:
            return
        succeed = conn.send_userauth_success

        async def next_factor():
            if self.key_done:
                await succeed()
            else:
                self.key_done = True
                conn.send_userauth_failure(True)

        conn.send_userauth_success = next_factor

    def begin_auth(self, username):
        return True

    def public_key_auth_supported(self):
        return not self.key_done

    def validate_public_key(self, username, key):
        self.host.offered.append(key.public_data)
        return key.public_data in self.host.accepted

    def kbdint_auth_supported(self):
        return self.key_done or self.host.otp_alone

    def get_kbdint_challenge(self, username, lang, submethods):
        return "", "", "", [("Code: ", False)]

    def validate_kbdint_response(self, username, responses):
        return list(responses) == [self.host.otp]

    def connection_requested(self, dest_host, *_):
        return dest_host == LOCALHOST


@pytest.fixture
def route(monkeypatch, tmp_path):
    """Resolve SSH aliases to local hosts and skip the bundle upload."""
    aliases = {}

    async def ssh_g(alias, ssh, **_):
        host, extra = aliases[alias]
        return f"hostname {LOCALHOST}\nport {host.port}\nuser worker\n{extra}"

    async def deployed(connection, target, **_):
        return str(tmp_path)

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", ssh_g)
    monkeypatch.setattr("compute_mcp.bundle.ensure_deployed", deployed)

    def add(alias, host, extra=""):
        aliases[alias] = (host, extra)

    return add


@asynccontextmanager
async def running_gateway(tmp_path, login, container, agent, **target):
    config = _config(
        agent_path=agent.path,
        route_host_key_sha256=login.pin,
        host_key_check="on",
        host_key_sha256=container.pin,
        ssh_targets=["login"],
        environments={"test": {"host_key_sha256": container.pin}},
        **target,
    )
    gateway = Gateway(config, state_root=tmp_path / "state")
    try:
        yield gateway
    finally:
        await gateway.stop()


# -- login, provisioning and container ---------------------------------------
@pytest.mark.parametrize("connect_mode", ["shared", "dedicated"])
@pytest.mark.parametrize("selected", [False, True])
async def test_the_accepted_key_is_provisioned_and_dialed(
    vault, decoy, route, tmp_path, selected, connect_mode
):
    """The login rejects the first key, so only the second one enters the container."""
    first, second = vault.new_key(), vault.new_key()
    async with Host(first, second, decoy) as container, Host(second, endpoint=container) as login:
        route("login", login, decoy.alias)
        selection = {"client_key_sha256": second.get_fingerprint()} if selected else {}
        async with running_gateway(
            tmp_path, login, container, vault,
            connect_mode=connect_mode,
            connect_command=["recover"], connect_command_mode="always", **selection,
        ) as gateway:
            _, conn = await gateway._open_container_conn("builder")
            assert not conn.is_closed()
            conn.close()
            provision, recover = login.commands[:2]
        assert login.offered[0] == (second if selected else first).public_data
        assert set(container.offered) == {second.public_data}
        assert "computemcp-provision.sh" in provision and recover.endswith("recover")
        for command in (provision, recover):
            assert _public(second) in command
            assert _public(first) not in command
        assert decoy.public_data not in login.offered


async def test_environments_share_the_accepted_key_of_one_login(vault, route, tmp_path):
    vault.new_key()
    accepted = vault.new_key()
    async with Host(accepted) as container, Host(accepted, endpoint=container) as login:
        route("login", login)
        async with running_gateway(tmp_path, login, container, vault) as gateway:
            for name in ("builder", "builder.test"):
                await gateway._open_container_conn(name)
            provisions = [c for c in login.commands if "computemcp-provision.sh" in c]
        assert len(login.connections) == 1
        assert len(provisions) == 2
        assert all(_public(accepted) in command for command in provisions)
        assert set(container.offered) == {accepted.public_data}


async def test_a_new_login_key_replaces_the_container_key(vault, route, tmp_path):
    old, new = vault.new_key(), vault.new_key()
    async with Host(old, new) as container, Host(old, endpoint=container) as login:
        route("login", login)
        async with running_gateway(tmp_path, login, container, vault) as gateway:
            await gateway._open_container_conn("builder")
            await gateway.stop_target("builder")
            login.accepted = {new.public_data}
            login.commands.clear()
            container.offered.clear()
            await gateway._open_container_conn("builder")
            assert _public(new) in login.commands[0]
            assert set(container.offered) == {new.public_data}


# -- nothing else authenticates ------------------------------------------------
async def test_no_other_identity_takes_part(vault, decoy, route):
    """Both hops would accept the ambient key, the default file and the alias key."""
    key = vault.new_key()
    async with Host(decoy) as host:
        route("login", host, decoy.alias)
        target = _config(
            agent_path=vault.path, route_host_key_sha256=host.pin,
            host_key_check="on", host_key_sha256=host.pin,
        ).targets["builder"]
        with pytest.raises(TunnelError, match="Permission denied"):
            await TunnelManager(SSHConfig()).open_route_connection(target, "login")
        with pytest.raises(SSHError, match="Permission denied"):
            await SSHBackend()._dial(target, LOCALHOST, host.port)
        assert set(host.offered) == {key.public_data}


async def test_a_selected_key_has_no_fallback(vault, decoy, route):
    selected, accepted = vault.new_key(), vault.new_key()
    async with Host(accepted, decoy) as host:
        route("login", host, decoy.alias)
        target = _config(
            agent_path=vault.path, client_key_sha256=selected.get_fingerprint(),
            route_host_key_sha256=host.pin, host_key_check="on", host_key_sha256=host.pin,
        ).targets["builder"]
        manager, backend = TunnelManager(SSHConfig()), SSHBackend()
        with pytest.raises(TunnelError, match="Permission denied"):
            await manager.open_route_connection(target, "login")
        with pytest.raises(SSHError, match="Permission denied"):
            await backend._dial(target, LOCALHOST, host.port)
        assert set(host.offered) == {selected.public_data}

        vault.remove(selected)
        with pytest.raises(TunnelError, match="client_key_sha256"):
            await manager.open_route_connection(target, "login")
        with pytest.raises(SSHError, match="client_key_sha256"):
            await backend._dial(target, LOCALHOST, host.port)
        assert set(host.offered) == {selected.public_data}


async def test_changing_the_selected_key_never_reuses_a_connection(vault):
    accepted, other = vault.new_key(), vault.new_key()
    async with Host(accepted) as host:
        target = _config(
            agent_path=vault.path, client_key_sha256=accepted.get_fingerprint(),
            host_key_check="on", host_key_sha256=host.pin,
        ).targets["builder"]
        changed = dataclasses.replace(target, client_key_sha256=other.get_fingerprint())
        backend = SSHBackend()
        conn = await backend.connection(target, LOCALHOST, host.port)
        job = await backend.job_connection(target, "job", LOCALHOST, host.port)
        with pytest.raises(SSHError, match="Permission denied"):
            await backend.connection(changed, LOCALHOST, host.port)
        with pytest.raises(SSHError, match="Permission denied"):
            await backend.job_connection(changed, "job", LOCALHOST, host.port)
        assert conn.is_closed() and job.is_closed()
    for signature in (Gateway._target_connection_signature, Gateway._target_route_signature):
        assert signature(target) != signature(changed)


async def test_every_hop_uses_the_agent_of_the_target(vault, decoy, route):
    key = vault.new_key()
    async with Host(key, decoy) as jump, Host(key, decoy) as login:
        route("jump", jump, decoy.alias)
        route("login", login, f"{decoy.alias}proxyjump jump\n")
        target = _config(
            agent_path=vault.path, client_key_sha256=key.get_fingerprint(),
            route_host_key_sha256=login.pin,
        ).targets["builder"]
        Path("~/.ssh/known_hosts").expanduser().write_text(
            f"[{LOCALHOST}]:{jump.port} {_public(jump.host_key)}\n"
        )
        (await TunnelManager(SSHConfig()).open_route_connection(target, "login")).close()
        assert set(jump.offered) == set(login.offered) == {key.public_data}


async def test_an_alias_that_disables_public_keys_is_refused(vault, route):
    key = vault.new_key()
    async with Host(key) as host:
        route("login", host, "pubkeyauthentication false\n")
        target = _config(agent_path=vault.path).targets["builder"]
        with pytest.raises(TunnelError, match="PubkeyAuthentication no"):
            await TunnelManager(SSHConfig()).open_route_connection(target, "login")
        assert not host.connections


@pytest.mark.parametrize("option", ["ProxyJump", "ProxyCommand"])
async def test_the_ssh_config_adds_no_jump_host(vault, decoy, route, tmp_path, option):
    """AsyncSSH reads ssh_config again; its jump login would use the default identities."""
    key = vault.new_key()
    marker = tmp_path / "proxy-command-ran"
    async with Host(decoy) as jump, Host(key) as host:
        route("login", host)
        proxy = {
            "ProxyJump": f"worker@localhost:{jump.port}",
            "ProxyCommand": f"touch {marker}",
        }[option]
        with Path("~/.ssh/config").expanduser().open("a") as config:
            config.write(f"Host {LOCALHOST}\n{option} {proxy}\n")
        Path("~/.ssh/known_hosts").expanduser().write_text(
            f"[localhost]:{jump.port} {_public(jump.host_key)}\n"
        )
        target = _config(
            agent_path=vault.path, client_key_sha256=key.get_fingerprint(),
            route_host_key_sha256=host.pin, host_key_check="on", host_key_sha256=host.pin,
        ).targets["builder"]
        (await TunnelManager(SSHConfig()).open_route_connection(target, "login")).close()
        (await SSHBackend()._dial(target, LOCALHOST, host.port)).close()
        assert not jump.connections
        assert not marker.exists()


# -- second factor -------------------------------------------------------------
async def test_a_second_factor_follows_the_accepted_key(vault, route):
    vault.new_key()
    accepted = vault.new_key()
    async with Host(accepted, otp="123456") as host:
        route("login", host)
        target = _config(
            agent_path=vault.path, route_host_key_sha256=host.pin, interactive_auth=True,
        ).targets["builder"]
        manager = TunnelManager(SSHConfig())
        with pytest.raises(TunnelError):
            await manager.open_route_connection(
                target, "login", prompter=make_factor_prompter("000000")
            )
        conn = await manager.open_route_connection(target, "login", factor="123456")
        assert conn.get_extra_info("agent_public_key").public_data == accepted.public_data
        conn.close()


async def test_a_login_without_an_agent_key_is_refused(vault, route):
    """The code alone opens the login, but there is no accepted key to provision."""
    vault.new_key()
    async with Host(otp="123456", otp_alone=True) as host:
        route("login", host)
        target = _config(
            agent_path=vault.path, route_host_key_sha256=host.pin, interactive_auth=True,
        ).targets["builder"]
        with pytest.raises(TunnelError, match="without an agent key"):
            await TunnelManager(SSHConfig()).open_route_connection(
                target, "login", prompter=make_factor_prompter("123456")
            )
