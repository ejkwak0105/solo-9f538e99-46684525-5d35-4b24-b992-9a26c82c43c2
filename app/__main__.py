"""进程入口。

RELAY_MODE 环境变量：
  relay    中继服务（compose 模式，上游为独立容器），默认本地嵌入式为 relay-embedded
  upstream 模拟上游容器，需同时给出 UPSTREAM_ID / UDP_PORT / CONTROL_PORT
"""
from __future__ import annotations

import os

import uvicorn

from .clocks import ReferenceClock, UpstreamClock
from .main import (DEFAULT_BIAS_MS, DEFAULT_RELAY_PORT, create_app,
                   create_upstream_control_app)
from .upstream import SimulatedUpstream, UpstreamRuntimeConfig


def main() -> None:
    mode = os.environ.get("RELAY_MODE", "relay-embedded")
    if mode == "upstream":
        uid = os.environ["UPSTREAM_ID"]
        udp_port = int(os.environ.get("UDP_PORT", "11001"))
        control_port = int(os.environ.get("CONTROL_PORT", "9001"))
        reference = ReferenceClock()
        upstream = SimulatedUpstream(
            uid, "0.0.0.0", udp_port, UpstreamClock(reference),
            UpstreamRuntimeConfig())
        app = create_upstream_control_app(upstream)
        uvicorn.run(app, host="0.0.0.0", port=control_port)
        return

    embedded = mode != "relay"
    relay_port = int(os.environ.get("RELAY_UDP_PORT", str(DEFAULT_RELAY_PORT)))
    bias_ms = float(os.environ.get("RELAY_BIAS_MS", str(DEFAULT_BIAS_MS)))
    host = os.environ.get("CONTROL_BIND", "0.0.0.0")
    port = int(os.environ.get("CONTROL_PORT", "8000"))
    app = create_app(
        embedded=embedded,
        relay_host="0.0.0.0", relay_port=relay_port,
        relay_bias_ms=bias_ms)
    uvicorn.run(app, host=host, port=port)


if __name__ == "__main__":
    main()
