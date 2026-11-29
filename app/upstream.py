"""模拟 NTP 上游（真实 UDP 服务）。

每台上游绑定独立 UDP 端口，收到探测后按配置注入：
  - 去程延迟：在“模拟包到达”时刻才打接收时间戳 t2
  - 应答耗时：t3 = t2 + server_processing
  - 回程延迟：sleep return_delay 后再把回包真正发回网络
时间戳全部取自与其他上游共用的参考钟（UpstreamClock），即三台上游同源。
"""
from __future__ import annotations

import random
import socket
import threading
import time
from dataclasses import dataclass, asdict

from .clocks import UpstreamClock
from .ntp import PACKET_SIZE, VERSION, build_server_packet, parse_packet


@dataclass
class UpstreamRuntimeConfig:
    forward_delay_ms: float = 0.0
    server_processing_ms: float = 0.0
    return_delay_ms: float = 0.0
    loss_pct: float = 0.0
    offline: bool = False


class SimulatedUpstream:
    STRATUM = 2

    def __init__(self, upstream_id: str, host: str, port: int,
                 clock: UpstreamClock, config: UpstreamRuntimeConfig):
        self.upstream_id = upstream_id
        self.host = host
        self.port = port
        self.clock = clock
        self.config = config
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self.received = 0
        self.dropped = 0
        self.answered = 0

    def update_config(self, **kwargs) -> UpstreamRuntimeConfig:
        with self._lock:
            for key, value in kwargs.items():
                if hasattr(self.config, key):
                    setattr(self.config, key, value)
            return UpstreamRuntimeConfig(**asdict(self.config))

    def snapshot(self) -> dict:
        with self._lock:
            cfg = asdict(self.config)
        cfg.update(upstream_id=self.upstream_id, host=self.host, port=self.port)
        return cfg

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(0.2)
        self._sock = sock
        self._thread = threading.Thread(
            target=self._serve_loop, name=f"upstream-{self.upstream_id}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass

    def _serve_loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                return
            # 每个请求独立线程处理，回程 sleep 不阻塞其他探测的接收时间戳
            threading.Thread(
                target=self._handle, args=(data, addr),
                name=f"upstream-{self.upstream_id}-req", daemon=True).start()

    def _handle(self, data: bytes, addr: tuple[str, int]) -> None:
        with self._lock:
            cfg = UpstreamRuntimeConfig(**asdict(self.config))
        self.received += 1
        if len(data) < PACKET_SIZE or cfg.offline:
            self.dropped += 1
            return
        try:
            req = parse_packet(data)
        except ValueError:
            self.dropped += 1
            return
        if req.vn != VERSION or req.mode != 3:
            self.dropped += 1
            return
        if cfg.loss_pct > 0 and random.random() * 100.0 < cfg.loss_pct:
            self.dropped += 1
            return

        # 去程延迟：请求“此刻”才到达，接收时间戳按去程延迟后的参考钟打
        if cfg.forward_delay_ms:
            time.sleep(cfg.forward_delay_ms / 1000.0)
        t2 = self.clock.now()
        if cfg.server_processing_ms:
            time.sleep(cfg.server_processing_ms / 1000.0)
        t3 = self.clock.now()
        ref_ts = self.clock.now()
        reply = build_server_packet(
            request=data, recv_ts=t2, transmit_ts=t3,
            stratum=self.STRATUM, ref_id=self.upstream_id.encode("ascii")[:4],
            ref_ts=ref_ts)
        if cfg.return_delay_ms:
            time.sleep(cfg.return_delay_ms / 1000.0)
        try:
            self._sock.sendto(reply, addr)
            self.answered += 1
        except OSError:
            self.dropped += 1
