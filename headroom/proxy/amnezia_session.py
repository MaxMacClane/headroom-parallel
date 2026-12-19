"""Identify the current AmneziaWG tunnel candidate on macOS."""

import re
import socket
import stat
from dataclasses import dataclass
from os import stat_result
from pathlib import Path

AMNEZIAWG_RUNTIME = Path("/var/run/amneziawg")
_SOCKET_PATTERN = re.compile(r"(utun[0-9]+)\.sock")


@dataclass(frozen=True)
class AmneziaSession:
    interface: str
    index: int
    device: int
    inode: int


def find_amnezia_session() -> AmneziaSession | None:
    """Return one live interface with a trusted socket, or no candidate.

    Only metadata is inspected. A changed socket inode denotes a different
    session even when macOS has reused the interface name and index.
    """
    try:
        directory = AMNEZIAWG_RUNTIME.lstat()
        if not stat.S_ISDIR(directory.st_mode) or not _root_owned(directory):
            return None
        entries = list(AMNEZIAWG_RUNTIME.iterdir())
    except OSError:
        return None

    candidates = []
    for entry in entries:
        match = _SOCKET_PATTERN.fullmatch(entry.name)
        if match is None:
            continue
        interface = match[1]
        try:
            info = entry.lstat()
            if not stat.S_ISSOCK(info.st_mode) or not _root_owned(info):
                continue
            index = socket.if_nametoindex(interface)
            if index:
                candidates.append(AmneziaSession(interface, index, info.st_dev, info.st_ino))
        except FileNotFoundError:
            # The provider may replace the socket while we are scanning.
            return None
        except OSError:
            continue

    return candidates[0] if len(candidates) == 1 else None


def _root_owned(info: stat_result) -> bool:
    return info.st_uid == 0 and not info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
