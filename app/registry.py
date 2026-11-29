"""上游注册表：本地嵌入式上游与 Docker 远程上游的统一抽象。"""
from __future__ import annotations

import os

from .engine import UpstreamEntry

DEFAULT_UPSTREAM_IDS = ("ntp1", "ntp2", "ntp3")


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw) if raw else default


class UpstreamRegistry:
    """upstream_id -> UpstreamEntry。"""

    def __init__(self) -> None:
        self._entries: dict[str, UpstreamEntry] = {}

    def add(self, entry: UpstreamEntry) -> None:
        self._entries[entry.upstream_id] = entry

    def get(self, upstream_id: str) -> UpstreamEntry | None:
        return self._entries.get(upstream_id)

    def all(self) -> list[UpstreamEntry]:
        return [self._entries[k] for k in sorted(self._entries)]

    def ids(self) -> list[str]:
        return sorted(self._entries)


def build_remote_registry() -> UpstreamRegistry:
    """Docker compose 模式：三台上游是独立容器，地址来自环境变量。

    例：NTP1_HOST=ntp1 NTP1_PORT=11001 NTP1_CONTROL=http://ntp1:9001
    """
    registry = UpstreamRegistry()
    for uid in DEFAULT_UPSTREAM_IDS:
        host = os.environ.get(f"{uid.upper()}_HOST", uid)
        port = _env_int(f"{uid.upper()}_PORT", 11001)
        registry.add(UpstreamEntry(upstream_id=uid, host=host, port=port))
    return registry


def control_base_url(upstream_id: str) -> str | None:
    """远程上游的控制面地址（仅 compose 模式存在）。"""
    return os.environ.get(f"{upstream_id.upper()}_CONTROL")
