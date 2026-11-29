"""中继对外的 UDP NTP 服务。

校时有效时按 NTP 协议回校正后的时间（stratum=3）；未同步或旧结果到期时
回 LI=3 / stratum=16，设备据此拒绝采用该时间。校时进行中不中断服务，
继续返回尚未到期的旧结果。

重置闸门：每个请求在收到时报下当前供时代次，应答前用同代次取锁定结果；
若期间发生过重置，即便该请求在重置前已到达，也一律回 LI=3 / stratum=16。
"""
from __future__ import annotations

import socket
import threading
import time

from .clocks import ReferenceClock, RelayClock
from .engine import RoundEngine
from .ntp import (PACKET_SIZE, VERSION, build_client_packet,
                  build_server_packet, parse_packet)

RELAY_STRATUM = 3


class RelayUdpServer:
    def __init__(self, host: str, port: int, relay_clock: RelayClock,
                 engine: RoundEngine, reference: ReferenceClock):
        self.host = host
        self.port = port
        self._clock = relay_clock
        self._engine = engine
        self._reference = reference
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(0.2)
        self._sock = sock
        self._thread = threading.Thread(target=self._serve, name="relay-udp", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass

    def corrected_now(self, lock) -> float:
        """校正后的时间 = 中继原始钟面 + est（est 约定为参考−中继）。"""
        return self._clock.now() + lock.estimate

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                return
            if len(data) < PACKET_SIZE:
                continue
            try:
                req = parse_packet(data)
            except ValueError:
                continue
            if req.vn != VERSION or req.mode != 3:
                continue
            # 收到请求时即固定供时代次：重置前已到达的请求，若其应答生成时
            # 已跨过重置，也必须按未同步回答。判定与发送在同一把引擎状态锁内
            # 完成，杜绝“已判为同步、发出前被重置”的窗口。
            epoch = self._engine.serving_epoch()
            with self._engine.answer_guard(epoch) as lock:
                if lock is None:
                    # 未同步/已到期/已重置：LI=3（告警，未同步）+ stratum 16
                    now_raw = self._clock.now()
                    reply = build_server_packet(
                        request=data, recv_ts=now_raw, transmit_ts=now_raw,
                        stratum=16, ref_id=b"UNSY", ref_ts=0.0, li=3)
                else:
                    t2 = self.corrected_now(lock)
                    t3 = self.corrected_now(lock)
                    reply = build_server_packet(
                        request=data, recv_ts=t2, transmit_ts=t3,
                        stratum=RELAY_STRATUM, ref_id=b"LOCK",
                        ref_ts=lock.ref_ts)
                try:
                    self._sock.sendto(reply, addr)
                except OSError:
                    pass

    def query(self, timeout_s: float = 2.0) -> dict:
        """演练用：作为普通 NTP 客户端向中继自己发一个 UDP 探测并解析回包。"""
        t1 = self._reference.now()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.settimeout(timeout_s)
            sock.sendto(build_client_packet(t1), (self.host, self.port))
            data, _ = sock.recvfrom(2048)
            t4 = self._reference.now()
        finally:
            sock.close()
        pkt = parse_packet(data)
        rtt = (t4 - t1) - (pkt.transmit - pkt.recv)
        return {
            "reachable": True,
            "synced": pkt.synced,
            "li": pkt.li,
            "stratum": pkt.stratum,
            "reference_id": pkt.ref_id.decode("ascii", errors="replace"),
            "rtt_ms": rtt * 1000.0,
            "relay_offset_ms": (pkt.transmit - self._reference.now()) * 1000.0,
            "packet_summary": (
                f"LI={pkt.li} VN={pkt.vn} Mode={pkt.mode} Stratum={pkt.stratum} "
                f"RefID={pkt.ref_id!r} Origin={pkt.origin:.6f} Recv={pkt.recv:.6f} "
                f"Tx={pkt.transmit:.6f}"),
        }
