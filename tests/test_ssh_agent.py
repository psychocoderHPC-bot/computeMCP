# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Exercise agent signing over real local SSH connections, without private files."""

import asyncio
import errno
import os
import re
import shutil
import socket
import subprocess
from contextlib import asynccontextmanager

import asyncssh
import pytest
from compute_mcp.bundle import BundleError, public_key_for
from compute_mcp.config import BundleConfig, ConfigError, SSHConfig, TargetConfig, TransportConfig
from compute_mcp.ssh_auth import AgentError, agent_socket, authentication_keys
from compute_mcp.ssh_backend import SSHBackend, SSHError, connect_ssh, dial_route
from compute_mcp.tunnel import _dial_hop, _resolve_route

LOCALHOST = "127.0.0.1"
TEST_PORT = 22
TIMEOUT = 5


@pytest.fixture
def agent(tmp_path, monkeypatch):
    """Start an isolated agent; never alter the operator's agent."""
    if not shutil.which("ssh-agent") or not shutil.which("ssh-add"):
        pytest.skip("OpenSSH ssh-agent and ssh-add are required")
    path = str(tmp_path / "agent.sock")
    result = subprocess.run(
        ["ssh-agent", "-s", "-a", path],
        capture_output=True,
        text=True,
        check=True,
        timeout=TIMEOUT,
    )
    pid = re.search(r"SSH_AGENT_PID=(\d+)", result.stdout).group(1)
    env = {**os.environ, "SSH_AUTH_SOCK": path, "SSH_AGENT_PID": pid}
    monkeypatch.setenv("SSH_AUTH_SOCK", path)

    def command(*args):
        return subprocess.run(
            ["ssh-add", *args],
            env=env,
            capture_output=True,
            check=True,
            timeout=TIMEOUT,
        )

    def add(name):
        key = asyncssh.generate_private_key("ssh-ed25519")
        private = tmp_path / name
        private.write_bytes(key.export_private_key())
        private.chmod(0o600)
        public = tmp_path / (name + ".pub")
        public.write_bytes(key.export_public_key())
        command(str(private))
        private.unlink()
        return key, public

    try:
        yield path, add, command
    finally:
        subprocess.run(["ssh-agent", "-k"], env=env, capture_output=True, timeout=TIMEOUT)


@asynccontextmanager
async def login_server(key):
    """Accept one client key and provide a real server host key."""

    class Server(asyncssh.SSHServer):
        def begin_auth(self, username):
            return True

        def public_key_auth_supported(self):
            return True

        def validate_public_key(self, username, offered):
            return offered.public_data == key.public_data

        def connection_requested(self, dest_host, dest_port, orig_host, orig_port):
            return dest_host == LOCALHOST

    host_key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST,
        0,
        server_factory=Server,
        server_host_keys=[host_key],
    ) as listener:
        yield listener.get_port(), host_key


async def route_connection(port, **kwargs):
    """Dial an isolated test server using the production route primitive."""
    return await dial_route(
        name="test",
        host=LOCALHOST,
        port=port,
        username="tester",
        client_keys=kwargs.pop("client_keys", None),
        passphrase=None,
        prompter=None,
        host_key_sha256=kwargs.pop("host_key_sha256", None),
        known_hosts=kwargs.pop("known_hosts", None),
        agent_path=kwargs.pop("agent_path", "SSH_AUTH_SOCK"),
        host_key_algorithms=(),
        connect_timeout=TIMEOUT,
        **kwargs,
    )


@pytest.mark.parametrize("hop", ["route", "container"])
async def test_agent_only_connection_without_private_file(agent, hop):
    _, add, _ = agent
    key, public = add("container")
    async with login_server(key) as (port, host_key):
        pin = host_key.get_fingerprint()
        if hop == "route":
            conn = await route_connection(
                port,
                client_keys=[str(public)],
                identities_only=True,
                host_key_sha256=pin,
            )
        else:
            target = TargetConfig(
                name="test",
                user="tester",
                client_public_key=str(public),
                agent_path="SSH_AUTH_SOCK",
                host_key_sha256=pin,
                transport=TransportConfig(kind="direct", remote_host=LOCALHOST, remote_port=port),
            )
            conn = await SSHBackend()._dial(target, LOCALHOST, port)
        async with conn:
            assert not conn.is_closed()


@asynccontextmanager
async def offer_recording_server(key):
    """Accept one client key and record every public key a client offers."""
    offered = []

    class Server(asyncssh.SSHServer):
        def begin_auth(self, username):
            return True

        def public_key_auth_supported(self):
            return True

        def validate_public_key(self, username, candidate):
            offered.append(candidate.public_data)
            return candidate.public_data == key.public_data

    host_key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=Server, server_host_keys=[host_key],
    ) as listener:
        yield listener.get_port(), host_key.get_fingerprint(), offered


def _key_file(tmp_path, name):
    key = asyncssh.generate_private_key("ssh-ed25519")
    private = tmp_path / name
    private.write_bytes(key.export_private_key())
    private.chmod(0o600)
    (tmp_path / (name + ".pub")).write_bytes(key.export_public_key())
    return key, str(private)


def _container(port, pin, **overrides):
    return TargetConfig(
        name="test",
        user="tester",
        host_key_sha256=pin,
        transport=TransportConfig(kind="direct", remote_host=LOCALHOST, remote_port=port),
        **overrides,
    )


async def test_container_key_dial_never_offers_the_ambient_agent(agent, tmp_path):
    """Legacy mode: SSH_AUTH_SOCK holds other keys; only client_key reaches the sshd."""
    _, add, _ = agent
    add("unrelated")
    key, private = _key_file(tmp_path, "container")
    async with offer_recording_server(key) as (port, pin, offered):
        conn = await SSHBackend()._dial(_container(port, pin, client_key=private), LOCALHOST, port)
        async with conn:
            assert not conn.is_closed()
    assert offered and set(offered) == {key.public_data}


async def test_opted_in_agent_supplies_only_the_container_key(agent, tmp_path):
    """agent_path + client_key: the agent may sign for that key, but offers no other."""
    _, add, command = agent
    add("unrelated")
    key, private = _key_file(tmp_path, "container")
    command(private)
    async with offer_recording_server(key) as (port, pin, offered):
        target = _container(port, pin, client_key=private, agent_path="SSH_AUTH_SOCK")
        conn = await SSHBackend()._dial(target, LOCALHOST, port)
        async with conn:
            assert not conn.is_closed()
    assert offered and set(offered) == {key.public_data}


@pytest.mark.parametrize("agent_path", [None, "none"])
async def test_legacy_and_disabled_agent_ignore_public_selector(
    agent, tmp_path, agent_path
):
    """client_key + client_public_key dials with only the private key."""
    _, add, _ = agent
    add("unrelated")
    key, private = _key_file(tmp_path, "container")
    async with offer_recording_server(key) as (port, pin, offered):
        target = _container(
            port,
            pin,
            client_key=private,
            client_public_key=private + ".pub",
            agent_path=agent_path,
        )
        conn = await SSHBackend()._dial(target, LOCALHOST, port)
        async with conn:
            assert not conn.is_closed()
    assert offered and set(offered) == {key.public_data}


async def test_active_agent_with_public_selector_offers_only_matching_identity(agent):
    """identities_only still restricts an active agent to the public selector."""
    _, add, _ = agent
    key, public = add("container")
    add("unrelated")
    async with offer_recording_server(key) as (port, pin, offered):
        target = _container(
            port,
            pin,
            client_public_key=str(public),
            agent_path="SSH_AUTH_SOCK",
        )
        conn = await SSHBackend()._dial(target, LOCALHOST, port)
        async with conn:
            assert not conn.is_closed()
    assert offered and set(offered) == {key.public_data}


async def test_container_dial_without_key_follows_agent_opt_in(agent, monkeypatch):
    """No client_key: the agent is used only with agent_path, and never forwarded."""
    _, add, _ = agent
    loaded, _ = add("loaded")
    seen = []

    async def capture(*args, **kwargs):
        seen.append(kwargs)
        return kwargs

    monkeypatch.setattr(asyncssh, "connect", capture)
    backend = SSHBackend()
    await backend._dial(_container(TEST_PORT, "SHA256:" + "a" * 43), LOCALHOST, TEST_PORT)
    await backend._dial(
        _container(TEST_PORT, "SHA256:" + "a" * 43, agent_path="SSH_AUTH_SOCK"),
        LOCALHOST,
        TEST_PORT,
    )
    legacy, opted_in = seen
    assert legacy["client_keys"] is None
    assert [key.public_data for key in opted_in["client_keys"]] == [loaded.public_data]
    for options in seen:
        assert options["agent_path"] is None
        assert options["agent_forwarding"] is False


@pytest.mark.parametrize("agent_path", [None, "SSH_AUTH_SOCK"])
async def test_target_tilde_client_key_is_expanded(agent, tmp_path, monkeypatch, agent_path):
    """Legacy and agent paths both expand ~/ in client_key before AsyncSSH."""
    _, _, command = agent
    key, private = _key_file(tmp_path, "container")
    command(private)
    monkeypatch.setenv("HOME", str(tmp_path))
    async with login_server(key) as (port, host_key):
        target = _container(
            port,
            host_key.get_fingerprint(),
            client_key="~/container",
            agent_path=agent_path,
        )
        conn = await SSHBackend()._dial(target, LOCALHOST, port)
        async with conn:
            assert not conn.is_closed()


async def test_container_dial_without_key_ignores_default_identity_files(
    tmp_path, monkeypatch
):
    """Legacy container dials keep client_keys=None and never offer ~/.ssh keys."""
    key, private = _key_file(tmp_path, "container")
    ssh_dir = tmp_path / "home" / ".ssh"
    ssh_dir.mkdir(parents=True)
    shutil.copyfile(private, ssh_dir / "id_ed25519")
    shutil.copyfile(private + ".pub", ssh_dir / "id_ed25519.pub")
    (ssh_dir / "id_ed25519").chmod(0o600)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("SSH_AUTH_SOCK", raising=False)
    async with offer_recording_server(key) as (port, pin, offered):
        with pytest.raises(SSHError, match="Permission denied"):
            await SSHBackend()._dial(_container(port, pin), LOCALHOST, port)
    assert offered == []


async def test_legacy_route_target_without_identity_files_uses_ambient_agent(
    agent, monkeypatch
):
    """A legacy target with no identity files keeps AsyncSSH ambient auth."""
    from compute_mcp.tunnel import TunnelManager

    _, add, _ = agent
    key, _ = add("ambient")
    async with login_server(key) as (port, host_key):
        async def fake_ssh_g(alias, ssh):
            return "\n".join(
                [
                    f"hostname {LOCALHOST}",
                    "user tester",
                    f"port {port}",
                ]
            )

        monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
        target = TargetConfig(
            name="test",
            user="tester",
            route_host_key_sha256=host_key.get_fingerprint(),
            transport=TransportConfig(kind="tunnel", ssh_targets=("login",)),
        )
        manager = TunnelManager(SSHConfig())
        conn = await manager.open_route_connection(
            target, "login", connection_timeout=TIMEOUT
        )
        async with conn:
            assert not conn.is_closed()


async def test_legacy_route_with_identities_only_excludes_ambient_agent(
    agent, tmp_path, monkeypatch
):
    """Legacy route with IdentitiesOnly yes offers only the configured identity."""
    from compute_mcp.tunnel import TunnelManager

    _, add, _ = agent
    ambient_key, _ = add("ambient")
    key, private = _key_file(tmp_path, "container")
    async with offer_recording_server(key) as (port, pin, offered):
        async def fake_ssh_g(alias, ssh):
            return "\n".join(
                [
                    f"hostname {LOCALHOST}",
                    "user tester",
                    f"port {port}",
                    f"identityfile {private}",
                    "identitiesonly yes",
                ]
            )

        monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
        target = TargetConfig(
            name="test",
            user="tester",
            route_host_key_sha256=pin,
            transport=TransportConfig(kind="tunnel", ssh_targets=("login",)),
        )
        manager = TunnelManager(SSHConfig())
        conn = await manager.open_route_connection(
            target, "login", connection_timeout=TIMEOUT
        )
        async with conn:
            assert not conn.is_closed()
    assert offered and set(offered) == {key.public_data}
    assert ambient_key.public_data not in offered


def _add_encrypted_identity(agent_path, tmp_path, passphrase):
    """Create a passphrase-protected key, add it to the isolated agent."""
    if not shutil.which("ssh-keygen"):
        pytest.skip("ssh-keygen is required")
    key_path = tmp_path / "encrypted"
    subprocess.run(
        ["ssh-keygen", "-q", "-t", "ed25519", "-N", passphrase, "-f", str(key_path)],
        check=True,
        timeout=TIMEOUT,
    )
    askpass = tmp_path / "askpass.sh"
    askpass.write_text("#!/bin/sh\nprintf '%s\\n' \"$TEST_ASKPASS\"\n", encoding="utf-8")
    askpass.chmod(0o755)
    env = {
        **os.environ,
        "SSH_AUTH_SOCK": agent_path,
        "SSH_ASKPASS": str(askpass),
        "SSH_ASKPASS_REQUIRE": "force",
        "DISPLAY": ":0",
        "TEST_ASKPASS": passphrase,
    }
    subprocess.run(
        ["ssh-add", str(key_path)],
        env=env,
        check=True,
        timeout=TIMEOUT,
        start_new_session=True,
    )
    return key_path, asyncssh.read_public_key(str(key_path.with_suffix(".pub")))


async def test_agent_unlocks_encrypted_identity_without_using_factor_as_passphrase(
    agent, tmp_path
):
    """An encrypted key in the agent is not decrypted with the --2fa value.

    The route key keeps its own passphrase and stays encrypted on disk.  The
    per-request factor is the interactive second factor, not that passphrase;
    the agent supplies the signature.  This is the passphrase + 2FA case.
    """
    agent_path, _, _ = agent
    key_path, key = _add_encrypted_identity(agent_path, tmp_path, "KEYPASS")
    async with login_server(key) as (port, host_key):
        conn = await dial_route(
            name="test",
            host=LOCALHOST,
            port=port,
            username="tester",
            client_keys=[str(key_path)],
            passphrase="OTP",
            prompter=None,
            host_key_sha256=host_key.get_fingerprint(),
            known_hosts=None,
            agent_path="SSH_AUTH_SOCK",
            host_key_algorithms=(),
            connect_timeout=TIMEOUT,
        )
        async with conn:
            assert not conn.is_closed()


@pytest.mark.parametrize("identity_files", [[], "public"])
async def test_legacy_identities_only_disables_ambient_agent(tmp_path, identity_files):
    """Legacy mode without local identities must not enable the ambient agent."""
    if identity_files == "public":
        _, private = _key_file(tmp_path, "container")
        identity_files = [private + ".pub"]
    async with authentication_keys(
        identity_files, agent_path=None, identities_only=True
    ) as keys:
        assert keys is None


async def test_legacy_identities_only_does_not_offer_ambient_agent_keys(agent):
    """IdentitiesOnly yes keeps a legacy route from offering ambient agent keys."""
    _, add, _ = agent
    key, _ = add("ambient")
    async with offer_recording_server(key) as (port, pin, offered):
        try:
            conn = await route_connection(
                port,
                agent_path=None,
                identities_only=True,
                host_key_sha256=pin,
            )
        except SSHError as exc:
            assert "Permission denied" in str(exc)
        else:
            conn.close()
            await conn.wait_closed()
            pytest.fail("ambient agent key was offered despite IdentitiesOnly")
    assert offered == []


async def test_unselected_agent_identity_is_not_offered(agent):
    _, add, _ = agent
    accepted, _ = add("accepted")
    _, other_public = add("other")
    async with login_server(accepted) as (port, host_key):
        with pytest.raises(SSHError, match="Permission denied"):
            await route_connection(
                port,
                client_keys=[str(other_public)],
                identities_only=True,
                host_key_sha256=host_key.get_fingerprint(),
            )
        async with await route_connection(port, host_key_sha256=host_key.get_fingerprint()):
            pass  # Without IdentitiesOnly, the accepted identity is available.


async def test_proxyjump_uses_each_hops_agent_settings(agent, tmp_path, monkeypatch):
    path, add, _ = agent
    jump_key, jump_public = add("jump")
    route_key, route_public = add("route")
    async with login_server(jump_key) as (jump_port, jump_host_key):
        async with login_server(route_key) as (route_port, route_host_key):
            (tmp_path / ".ssh").mkdir()
            hosts = tmp_path / ".ssh" / "known_hosts"
            hosts.write_bytes(
                f"[{LOCALHOST}]:{jump_port} ".encode() + jump_host_key.export_public_key()
            )

            ssh_config = tmp_path / "ssh_config"
            ssh_config.write_text(
                f"Host jump\n  IdentityAgent {path}\n"
                "Host route\n  IdentityAgent SSH_AUTH_SOCK\n"
            )
            ssh = SSHConfig(config=str(ssh_config))

            async def config(alias, ssh):
                is_jump = alias == "jump"
                return "\n".join(
                    [
                        f"hostname {LOCALHOST}",
                        "user tester",
                        f"port {jump_port if is_jump else route_port}",
                        f"identityfile {jump_public if is_jump else route_public}",
                        f"identityagent {path if is_jump else 'SSH_AUTH_SOCK'}",
                        "identitiesonly yes",
                        "" if is_jump else "proxyjump jump",
                    ]
                )

            monkeypatch.setattr("compute_mcp.tunnel._ssh_g", config)
            route = await _resolve_route("route", ssh)
            jump = route["jumps"][0]
            assert jump["agent_path"] == path
            assert route["agent_path"] == "SSH_AUTH_SOCK"
            options = {
                "prompter": None, "ssh": ssh, "name": "test", "fallback_user": "tester",
                "agent_path": "SSH_AUTH_SOCK",
            }
            async with await _dial_hop(
                jump,
                tunnel=None,
                client_keys=list(jump["identityfiles"]),
                pin=None,
                **options,
            ) as jump_conn:
                async with await _dial_hop(
                    route,
                    tunnel=jump_conn,
                    client_keys=list(route["identityfiles"]),
                    pin=route_host_key.get_fingerprint(),
                    **options,
                ) as route_conn:
                    assert not route_conn.is_closed()


async def test_reconnect_reads_current_identities_and_never_loads_default_files(agent, tmp_path):
    _, add, command = agent
    key, public = add("first")
    default_dir = tmp_path / ".ssh"
    default_dir.mkdir()
    (default_dir / "id_ed25519").write_bytes(key.export_private_key())
    command("-D")
    with pytest.raises(AgentError, match="no identities.*load or unlock"):
        async with authentication_keys(
            [str(public)], agent_path="SSH_AUTH_SOCK", identities_only=True,
        ):
            pytest.fail("must not use a default private file")
    next_key, _ = add("next")
    async with authentication_keys([], agent_path="SSH_AUTH_SOCK") as keys:
        assert [item.public_data for item in keys] == [next_key.public_data]


async def test_disabled_agent_does_not_offer_loaded_keys(agent):
    key, _ = agent[1]("key")
    async with login_server(key) as (port, host_key):
        with pytest.raises(SSHError, match="Permission denied"):
            await route_connection(
                port,
                agent_path="none",
                host_key_sha256=host_key.get_fingerprint(),
            )


@pytest.mark.parametrize("agent_path", [None, "none"])
async def test_legacy_and_disabled_agent_auth_keys_drop_public_selector(
    tmp_path, agent_path
):
    key, private = _key_file(tmp_path, "container")
    async with authentication_keys(
        [private, private + ".pub"], agent_path=agent_path
    ) as keys:
        assert keys == [private]


async def test_explicit_socket_works_without_environment(agent, monkeypatch):
    path, add, _ = agent
    key, _ = add("key")
    monkeypatch.delenv("SSH_AUTH_SOCK")
    async with authentication_keys([], agent_path=path) as keys:
        assert [item.public_data for item in keys] == [key.public_data]


async def test_missing_agent_reports_actionable_error(tmp_path):
    with pytest.raises(SSHError, match="SSH agent unavailable.*socket does not exist"):
        await route_connection(TEST_PORT, agent_path=str(tmp_path / "missing.sock"))


async def test_explicit_environment_agent_requires_socket():
    with pytest.raises(SSHError, match="set SSH_AUTH_SOCK.*systemd service"):
        await route_connection(TEST_PORT, agent_path="SSH_AUTH_SOCK")


async def test_loaded_agent_without_selected_identity_reports_selector_remedy(agent, tmp_path):
    agent[1]("loaded")
    public = tmp_path / "not-loaded.pub"
    public.write_bytes(asyncssh.generate_private_key("ssh-ed25519").export_public_key())
    with pytest.raises(AgentError, match="no matching identity.*IdentityFile/IdentitiesOnly"):
        async with authentication_keys(
            [str(public)], agent_path="SSH_AUTH_SOCK", identities_only=True,
        ):
            pytest.fail("must not offer unrelated identities")


async def test_empty_agent_reports_inspection_command(agent):
    with pytest.raises(AgentError, match="no identities.*ssh-add -l"):
        async with authentication_keys([], agent_path="SSH_AUTH_SOCK"):
            pytest.fail("an empty agent cannot authenticate")


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (ConnectionRefusedError(errno.ECONNREFUSED, "refused"), "no agent is listening"),
        (PermissionError(errno.EACCES, "denied"), "gateway user cannot access"),
        (ValueError("Invalid agent response"), "Invalid agent response"),
    ],
)
async def test_agent_connection_errors_are_not_target_network_errors(tmp_path, monkeypatch, error, message):
    @asynccontextmanager
    async def fail(*args):
        raise error
        yield  # pragma: no cover

    monkeypatch.setattr(asyncssh, "connect_agent", fail)
    with pytest.raises(SSHError, match=message) as caught:
        await route_connection(TEST_PORT, agent_path=str(tmp_path / "agent.sock"))
    assert "Cannot reach target" not in str(caught.value)
    assert "socket permissions" in str(caught.value)


async def test_agent_identity_timeout_is_not_reported_as_target_timeout(tmp_path, monkeypatch):
    closed = []

    class UnresponsiveAgent:
        async def get_keys(self):
            await asyncio.Event().wait()

    @asynccontextmanager
    async def stalled_agent(*args):
        try:
            yield UnresponsiveAgent()
        finally:
            closed.append(True)

    monkeypatch.setattr(asyncssh, "connect_agent", stalled_agent)
    with pytest.raises(SSHError, match="SSH agent.*did not respond within"):
        await connect_ssh(
            LOCALHOST, port=TEST_PORT, name="test",
            agent_path=str(tmp_path / "agent.sock"), connect_timeout=0.01,
        )
    assert closed == [True]


async def test_empty_agent_does_not_block_interactive_auth(agent):
    async with authentication_keys([], agent_path="SSH_AUTH_SOCK", interactive=True) as keys:
        assert keys is None


def test_socket_environment_reference(tmp_path, monkeypatch):
    path = str(tmp_path / "socket")
    monkeypatch.setenv("MY_AGENT", path)
    assert agent_socket("$MY_AGENT") == path
    assert agent_socket("${MY_AGENT}") == path
    assert agent_socket("$MY_AGENT/sub") == path + "/sub"
    assert agent_socket("${MY_AGENT}/sub") == path + "/sub"
    monkeypatch.delenv("MISSING_AGENT", raising=False)
    assert agent_socket("$MISSING_AGENT/sub") == ""
    assert agent_socket("${MISSING_AGENT}/sub") == ""
    monkeypatch.setenv("LITERAL_AGENT", "${MY_AGENT}/literal")
    assert agent_socket("$LITERAL_AGENT/sub") == "${MY_AGENT}/literal/sub"
    assert agent_socket("none") == ""


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
        OSError(errno.EHOSTUNREACH, "unreachable"),
        socket.gaierror(socket.EAI_NONAME, "unknown host"),
        asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "jump could not connect"),
    ],
)
async def test_network_errors_include_generic_remedy(monkeypatch, error):
    async def fail(*args, **kwargs):
        raise error

    monkeypatch.setattr(asyncssh, "connect", fail)
    with pytest.raises(
        SSHError, match="Check network connectivity and the configured address/port"
    ):
        await connect_ssh(LOCALHOST, port=TEST_PORT, name="test")


async def test_missing_private_file_is_not_a_network_failure(tmp_path):
    with pytest.raises(FileNotFoundError):
        await connect_ssh(
            LOCALHOST,
            port=TEST_PORT,
            name="test",
            client_keys=[str(tmp_path / "missing")],
        )


@pytest.mark.parametrize("with_key", [False, True])
async def test_omitted_agent_path_preserves_native_auth_options(tmp_path, monkeypatch, with_key):
    monkeypatch.setenv("SSH_AUTH_SOCK", str(tmp_path / "unavailable.sock"))
    paths = [str(tmp_path / "private")] if with_key else None

    async def capture(*args, **kwargs):
        return kwargs

    monkeypatch.setattr(asyncssh, "connect", capture)
    options = await connect_ssh(LOCALHOST, port=TEST_PORT, name="test", client_keys=paths)
    # An empty legacy key list keeps native default/ambient identity loading;
    # None would disable AsyncSSH public-key authentication entirely.
    assert options["client_keys"] == (paths or [])
    assert "agent_path" not in options
    assert "agent_forwarding" not in options


def test_bundle_accepts_public_only_identity(tmp_path):
    key = asyncssh.generate_private_key("ssh-ed25519")
    public = tmp_path / "container.pub"
    public.write_bytes(key.export_public_key())
    target = TargetConfig(
        name="test",
        user="tester",
        client_public_key=str(public),
        transport=TransportConfig(kind="tunnel", ssh_targets=("login",)),
        bundle=BundleConfig(source="computemcp-container", deploy_dir=str(tmp_path / "deploy")),
    )
    assert public_key_for(target) == key.export_public_key().decode().strip()
    public.write_text("not a public key")
    with pytest.raises(BundleError, match="public key"):
        public_key_for(target)


@pytest.mark.parametrize("field", ["agent_path", "client_public_key"])
@pytest.mark.parametrize("value", ["", False, 42])
def test_new_auth_fields_require_nonempty_strings(field, value):
    with pytest.raises(ConfigError):
        TargetConfig(
            name="test",
            user="tester",
            **{field: value},
            transport=TransportConfig(kind="direct", remote_host=LOCALHOST, remote_port=TEST_PORT),
        )
