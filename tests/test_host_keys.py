# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Verify default known-hosts checking on both direct and tunneled route hops."""

from contextlib import nullcontext

import asyncssh
import pytest
from compute_mcp.config import SSHConfig, TargetConfig, TransportConfig
from compute_mcp.ssh_backend import SSHBackend, SSHError
from compute_mcp.tunnel import _dial_hop

LOCALHOST = "127.0.0.1"


class RouteServer(asyncssh.SSHServer):
    """Local test server requiring no user authentication."""

    def begin_auth(self, username):
        return False

    def connection_requested(self, dest_host, dest_port, orig_host, orig_port):
        return dest_host == LOCALHOST


@pytest.mark.parametrize("through_jump", [False, True])
@pytest.mark.parametrize("trusted", [False, True])
async def test_default_known_hosts(tmp_path, through_jump, trusted):
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[host_key],
    ) as server:
        port = server.get_port()
        ssh_dir = tmp_path / ".ssh"
        ssh_dir.mkdir()
        recorded = host_key if trusted else asyncssh.generate_private_key("ssh-ed25519")
        (ssh_dir / "known_hosts").write_bytes(
            f"[{LOCALHOST}]:{port} ".encode() + recorded.export_public_key()
        )
        info = {"hostname": LOCALHOST, "port": port, "user": "tester"}

        async def dial(tunnel=None, pin=None):
            return await _dial_hop(
                info, tunnel=tunnel, client_keys=[], prompter=None, pin=pin,
                ssh=SSHConfig(), name="test", fallback_user="tester",
            )

        jump = await dial(pin=host_key.get_fingerprint()) if through_jump else None
        async with jump if jump else nullcontext():
            if trusted:
                async with await dial(tunnel=jump):
                    pass
            else:
                with pytest.raises(SSHError, match="Host key is not trusted"):
                    await dial(tunnel=jump)


async def test_off_policy_still_honors_known_hosts(tmp_path):
    """An explicit known_hosts file must not be bypassed by host_key_check='off'."""
    server_key = asyncssh.generate_private_key("ssh-ed25519")
    wrong_key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[server_key],
    ) as server:
        port = server.get_port()
        trusted = tmp_path / "known_hosts"
        trusted.write_bytes(
            f"[{LOCALHOST}]:{port} ".encode() + server_key.export_public_key()
        )
        wrong = tmp_path / "wrong_known_hosts"
        wrong.write_bytes(
            f"[{LOCALHOST}]:{port} ".encode() + wrong_key.export_public_key()
        )
        for known_hosts, should_pass in ((trusted, True), (wrong, False)):
            target = TargetConfig(
                name="test",
                user="tester",
                transport=TransportConfig(
                    kind="direct", remote_host=LOCALHOST, remote_port=port
                ),
                known_hosts=str(known_hosts),
                host_key_check="off",
            )
            if should_pass:
                conn = await SSHBackend()._dial(target, LOCALHOST, port)
                conn.close()
            else:
                with pytest.raises(SSHError, match="Host key is not trusted"):
                    await SSHBackend()._dial(target, LOCALHOST, port)


@pytest.mark.parametrize(
    "pinned, matches",
    [("ssh-rsa", True), ("ssh-ed25519", True), ("ecdsa-sha2-nistp256", True), ("ssh-rsa", False)],
)
async def test_route_pin_works_for_every_key_type_of_the_server(pinned, matches):
    """The route pin does not depend on the key type the SSH library prefers."""
    types = ("ssh-rsa", "ssh-ed25519", "ecdsa-sha2-nistp256")
    keys = {name: asyncssh.generate_private_key(name) for name in types}
    pin = keys[pinned] if matches else asyncssh.generate_private_key(pinned)
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=list(keys.values()),
    ) as server:

        def dial():
            return _dial_hop(
                {"hostname": LOCALHOST, "port": server.get_port(), "user": "tester"},
                tunnel=None, client_keys=[], prompter=None, pin=pin.get_fingerprint(),
                ssh=SSHConfig(), name="test", fallback_user="tester",
            )

        if matches:
            async with await dial() as conn:
                assert conn.get_server_host_key() == pin.convert_to_public()
        else:
            with pytest.raises(SSHError, match="Host key is not trusted"):
                await dial()


async def test_route_pin_reports_the_wrong_key_when_other_types_are_missing():
    """A server without the other key types still gives the host key error."""
    key, other = (asyncssh.generate_private_key("ssh-ed25519") for _ in range(2))
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[key],
    ) as server:
        with pytest.raises(SSHError, match="Host key is not trusted"):
            await _dial_hop(
                {"hostname": LOCALHOST, "port": server.get_port(), "user": "tester"},
                tunnel=None, client_keys=[], prompter=None, pin=other.get_fingerprint(),
                ssh=SSHConfig(), name="test", fallback_user="tester",
            )


async def test_a_refused_login_is_not_repeated_with_other_key_types():
    """Only a wrong host key leads to another attempt; a login may cost a factor."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    logins = []

    class RefusingServer(asyncssh.SSHServer):
        def begin_auth(self, username):
            logins.append(username)
            return True

    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RefusingServer, server_host_keys=[key],
    ) as server:
        with pytest.raises(SSHError, match="Permission denied"):
            await _dial_hop(
                {"hostname": LOCALHOST, "port": server.get_port(), "user": "tester"},
                tunnel=None, client_keys=[], prompter=None, pin=key.get_fingerprint(),
                ssh=SSHConfig(), name="test", fallback_user="tester",
            )
    assert logins == ["tester"]
