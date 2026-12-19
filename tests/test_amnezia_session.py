"""Check discovery without accessing or modifying the machine's VPN."""

import stat
from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from headroom.proxy import amnezia_session
from headroom.proxy.amnezia_session import AmneziaSession, find_amnezia_session


@dataclass
class Entry:
    name: str
    mode: int
    inode: int
    uid: int = 0

    def lstat(self):
        return SimpleNamespace(st_mode=self.mode, st_dev=7, st_ino=self.inode, st_uid=self.uid)


@pytest.fixture
def discovery(monkeypatch):
    entries = []
    runtime = Entry("amneziawg", stat.S_IFDIR | 0o755, 1)
    runtime.iterdir = lambda: iter(entries)
    monkeypatch.setattr(amnezia_session, "AMNEZIAWG_RUNTIME", runtime)
    indices = {"utun4": 19}

    def if_nametoindex(name):
        if name not in indices:
            raise OSError("interface unavailable")
        return indices[name]

    monkeypatch.setattr(amnezia_session.socket, "if_nametoindex", if_nametoindex)
    return runtime, entries, indices


def test_same_interface_reconnects_with_new_socket(discovery):
    _, entries, _ = discovery
    entries[:] = [Entry("utun4.sock", stat.S_IFSOCK | 0o700, 35858403)]
    first = find_amnezia_session()
    assert first == AmneziaSession("utun4", 19, 7, 35858403)

    entries.clear()
    assert find_amnezia_session() is None
    entries[:] = [Entry("utun4.sock", stat.S_IFSOCK | 0o700, 36140322)]
    second = find_amnezia_session()
    assert second == AmneziaSession("utun4", 19, 7, 36140322)
    assert second != first


def test_ambiguous_tunnels_have_no_candidate(discovery):
    _, entries, indices = discovery
    entries[:] = [
        Entry("utun4.sock", stat.S_IFSOCK | 0o700, 35858403),
        Entry("utun7.sock", stat.S_IFSOCK | 0o700, 36140322),
    ]
    indices["utun7"] = 22
    assert find_amnezia_session() is None


@pytest.mark.parametrize(
    ("mode", "uid"),
    [(stat.S_IFSOCK | 0o702, 0), (stat.S_IFSOCK | 0o700, 501), (stat.S_IFLNK | 0o777, 0)],
)
def test_ignores_untrusted_socket(discovery, mode, uid):
    _, entries, _ = discovery
    entries[:] = [Entry("utun4.sock", mode, 36140322, uid)]
    assert find_amnezia_session() is None


def test_ignores_untrusted_runtime_directory(discovery):
    runtime, entries, _ = discovery
    runtime.mode |= stat.S_IWOTH
    entries[:] = [Entry("utun4.sock", stat.S_IFSOCK | 0o700, 36140322)]
    assert find_amnezia_session() is None
