"""重置 / 取消 / 在途轮次隔离的端到端测试（真实 UDP + 真实 FastAPI 应用）。

覆盖需求：
  1. 上游应答变慢、轮次等回包时重置：重置立即返回，随后可立刻开新轮（不再 409）；
  2. 被取消的旧请求返回 cancelled，历史只记一次 cancelled 并保留实发探测数；
  3. 旧轮迟到回包与收尾不改变新轮锁定与供时状态；
  4. 连续“重置 + 校时”只复用同一个探测 UDP 套接字；
  5. 重置成功到新轮达标期间，中继取时应答一律 LI=3/stratum=16（含重置前已收到的请求）；
  6. 两个普通校时请求相撞，后一个仍返回 409；
  7. 失联上游期间重置同样不等回包/超时。
"""
from __future__ import annotations

import contextlib
import os
import socket
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _make_client(bias_ms: float = 1250.0) -> TestClient:
    ports = [_free_udp_port() for _ in range(4)]
    app = create_app(embedded=True, relay_host="127.0.0.1",
                     relay_port=ports[3], relay_bias_ms=bias_ms)
    from app.clocks import UpstreamClock
    from app.engine import UpstreamEntry
    from app.upstream import SimulatedUpstream, UpstreamRuntimeConfig

    app.state.upstreams.clear()
    app.state.registry._entries.clear()
    for uid, port in zip(("ntp1", "ntp2", "ntp3"), ports[:3]):
        upstream = SimulatedUpstream(
            uid, "127.0.0.1", port,
            UpstreamClock(app.state.reference), UpstreamRuntimeConfig())
        upstream.start()
        app.state.upstreams[uid] = upstream
        app.state.registry.add(UpstreamEntry(uid, "127.0.0.1", port))
    # 单包窗口放大，便于在“等回包”期间插入重置
    app.state.engine._probe_window = 5.0
    return TestClient(app)


@pytest.fixture()
def client():
    c = _make_client()
    try:
        yield c
    finally:
        c.app.state.engine.close()


def _payload(**overrides) -> dict:
    payload = {
        "upstream_ids": ["ntp1"],
        "max_probes": 4,
        "round_timeout_s": 8.0,
        "tolerance_ms": 50.0,
        "ttl_s": 10.0,
    }
    payload.update(overrides)
    return payload


def _config(client: TestClient, uid: str, **cfg) -> None:
    body = {"forward_delay_ms": 0.0, "server_processing_ms": 0.0,
            "return_delay_ms": 0.0, "loss_pct": 0.0, "offline": False}
    body.update(cfg)
    r = client.put(f"/upstreams/{uid}/config", json=body)
    assert r.status_code == 200, r.text


def _start_round_in_thread(client: TestClient, **overrides):
    box: dict = {}

    def run():
        box["response"] = client.post("/sync/round", json=_payload(**overrides))

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, box


def _wait_for(predicate, timeout: float = 3.0, interval: float = 0.01) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("等待条件超时")


def _wait_for_probe(client: TestClient, uid: str, count: int = 1,
                    timeout: float = 3.0) -> None:
    _wait_for(lambda: client.app.state.upstreams[uid].received >= count,
              timeout=timeout)


def _begin_round(client: TestClient, uid: str, **overrides):
    """发起一轮并等到该轮真正发出探测、停在等回包。"""
    received = client.app.state.upstreams[uid].received
    overrides.setdefault("upstream_ids", [uid])
    thread, box = _start_round_in_thread(client, **overrides)
    _wait_for(lambda: client.app.state.engine.active)
    _wait_for(lambda: client.app.state.upstreams[uid].received > received)
    return thread, box


def test_reset_during_wait_cancels_old_round_and_new_round_starts(client: TestClient) -> None:
    # 第一轮先正常锁定，建立“已同步”的起点
    first = client.post("/sync/round", json=_payload(upstream_ids=["ntp2"]))
    assert first.status_code == 200 and first.json()["status"] == "locked"

    # 上游应答调慢：本轮将一直停在等回包
    _config(client, "ntp1", return_delay_ms=1500.0)
    thread, box = _begin_round(client, "ntp1")

    # 重置必须立即返回，不等待在途探测的上游回包
    t0 = time.monotonic()
    reset = client.post("/relay/reset")
    reset_elapsed = time.monotonic() - t0
    assert reset.status_code == 200, reset.text
    assert reset.json()["synced"] is False
    assert reset.json()["cancelled_active_round"] is True
    assert reset_elapsed < 0.5, f"reset 耗时 {reset_elapsed:.3f}s，疑似等待了上游"

    # 重置成功后立即开新轮：不得再报 409，并应快速达标
    _config(client, "ntp1", return_delay_ms=0.0)
    started = time.monotonic()
    new_round = client.post("/sync/round", json=_payload(
        upstream_ids=["ntp1"], max_probes=2, tolerance_ms=50.0))
    new_elapsed = time.monotonic() - started
    assert new_round.status_code == 200, new_round.text
    assert new_round.json()["status"] == "locked"
    assert new_elapsed < 2.0, f"新轮耗时 {new_elapsed:.3f}s，疑似等了旧轮超时"

    # 原请求以“取消”返回：状态 cancelled，保留实发探测数
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    cancelled = box["response"]
    assert cancelled.status_code == 200, cancelled.text
    body = cancelled.json()
    assert body["status"] == "cancelled"
    assert body["probes_sent"] >= 1
    assert "重置取消" in body["reason"]
    assert body["replies_used"] == 0

    # 历史里被取消的轮次只出现一次
    _wait_for(lambda: any(o["status"] == "cancelled"
                          for o in client.get("/sync/history").json()))
    history = client.get("/sync/history").json()
    cancelled_entries = [o for o in history if o["round_id"] == body["round_id"]]
    assert len(cancelled_entries) == 1
    assert cancelled_entries[0]["status"] == "cancelled"
    assert cancelled_entries[0]["probes_sent"] == body["probes_sent"]

    # 迟到回包到达（1500ms 回程）后，新轮锁定与供时状态不受影响
    time.sleep(1.7)
    status = client.get("/status").json()
    assert status["synced"] is True
    assert status["last_round"]["round_id"] == new_round.json()["round_id"]
    assert status["last_round"]["status"] == "locked"
    answer = client.get("/relay/query").json()
    assert answer["synced"] is True and answer["stratum"] == 3
    # 供时锁仍在、历史按轮号排序后新轮在最后，旧轮收尾没有回写任何状态
    assert client.app.state.engine.current_lock() is not None
    assert client.app.state.engine.history()[-1].round_id == new_round.json()["round_id"]


def test_unsynced_until_new_round_locks_including_pre_reset_request() -> None:
    client = _make_client()
    try:
        first = client.post("/sync/round", json=_payload(upstream_ids=["ntp2"]))
        assert first.json()["status"] == "locked"

        # 重置后、新轮达标前，取时应答必须是 LI=3 / stratum=16
        _config(client, "ntp1", return_delay_ms=400.0)
        thread, box = _begin_round(client, "ntp1")
        client.post("/relay/reset")

        mid = client.get("/relay/query").json()
        assert mid["synced"] is False
        assert mid["li"] == 3 and mid["stratum"] == 16

        # 新轮进行中（尚未达标）仍答未同步；达标后才恢复同步。
        # ntp1 回程慢、ntp2 去程慢：第 2 个回包才锁定；_begin_round 返回时
        # 首个探测刚到达上游、回包还在路上，此刻中继必为未达标。
        _config(client, "ntp1", forward_delay_ms=0.0, return_delay_ms=400.0)
        _config(client, "ntp2", forward_delay_ms=400.0, return_delay_ms=0.0)
        new_thread, new_box = _begin_round(
            client, "ntp1", upstream_ids=["ntp1", "ntp2"],
            max_probes=2, tolerance_ms=50.0)
        assert client.app.state.engine.current_lock() is None
        during = client.get("/relay/query").json()
        assert during["li"] == 3 and during["stratum"] == 16
        new_thread.join(timeout=5.0)
        assert new_box["response"].json()["status"] == "locked"

        _wait_for(lambda: client.get("/relay/query").json()["synced"] is True)
        answer = client.get("/relay/query").json()
        assert answer["synced"] is True and answer["stratum"] == 3
        assert client.get("/status").json()["synced"] is True

        thread.join(timeout=5.0)
        assert box["response"].json()["status"] == "cancelled"
    finally:
        client.app.state.engine.close()

    # “重置前已收到的请求”用供时代次闸门做确定性验证：
    # 服务端收到请求时记下 epoch，应答前若已跨过重置则必须答未同步。
    client = _make_client()
    try:
        assert client.post("/sync/round",
                           json=_payload(upstream_ids=["ntp2"])).json()["status"] == "locked"
        engine = client.app.state.engine
        server = client.app.state.relay_server

        class ResetOnReceive:
            def __init__(self, real):
                self.real = real
                self.fired = False

            def serving_epoch(self):
                return self.real.serving_epoch()

            @contextlib.contextmanager
            def answer_guard(self, epoch):
                # 模拟“请求已被收到、已固定 epoch”后立刻发生重置：
                # 应答必须按重置后的代次判定为未同步。
                if not self.fired:
                    self.fired = True
                    self.real.reset()
                with self.real.answer_guard(epoch) as lock:
                    yield lock

        wrapper = ResetOnReceive(engine)
        server._engine = wrapper
        answer = server.query()
        assert wrapper.fired is True
        assert answer["synced"] is False
        assert answer["li"] == 3 and answer["stratum"] == 16
    finally:
        client.app.state.engine.close()


def test_two_normal_rounds_still_conflict_with_409(client: TestClient) -> None:
    _config(client, "ntp1", return_delay_ms=1200.0)
    thread, box = _begin_round(client, "ntp1")
    try:
        second = client.post("/sync/round", json=_payload(upstream_ids=["ntp2"]))
        assert second.status_code == 409, second.text
    finally:
        client.post("/relay/reset")
        thread.join(timeout=5.0)
    assert box["response"].json()["status"] == "cancelled"


def test_repeated_reset_and_round_uses_single_probe_socket(client: TestClient) -> None:
    engine = client.app.state.engine
    fd_before = len(os.listdir("/proc/self/fd"))
    socket_ids = set()
    for _ in range(6):
        _config(client, "ntp1", return_delay_ms=700.0)
        thread, box = _begin_round(client, "ntp1")
        client.post("/relay/reset")
        _config(client, "ntp1", return_delay_ms=0.0)
        ok = client.post("/sync/round", json=_payload(
            upstream_ids=["ntp1"], max_probes=1, tolerance_ms=50.0))
        assert ok.status_code == 200 and ok.json()["status"] == "locked"
        thread.join(timeout=5.0)
        assert box["response"].json()["status"] == "cancelled"
        assert engine._sock is not None
        socket_ids.add(id(engine._sock))
    fd_after = len(os.listdir("/proc/self/fd"))
    assert len(socket_ids) == 1, "多轮重置/校时应复用同一个探测套接字"
    assert fd_after - fd_before <= 2, f"疑似套接字泄漏：{fd_before} -> {fd_after}"


def test_reset_while_waiting_on_offline_upstream_returns_immediately() -> None:
    client = _make_client()
    try:
        _config(client, "ntp1", offline=True)
        thread, box = _begin_round(client, "ntp1", round_timeout_s=6.0)
        t0 = time.monotonic()
        reset = client.post("/relay/reset")
        elapsed = time.monotonic() - t0
        assert reset.status_code == 200
        assert reset.json()["cancelled_active_round"] is True
        assert elapsed < 0.5, f"失联上游下 reset 耗时 {elapsed:.3f}s"

        # 失联状态下同样可立即开新轮（本轮会失败，但不会被 409 卡住）
        _config(client, "ntp1", offline=False)
        ok = client.post("/sync/round", json=_payload(
            upstream_ids=["ntp1"], max_probes=1, tolerance_ms=50.0))
        assert ok.status_code == 200 and ok.json()["status"] == "locked"

        thread.join(timeout=5.0)
        body = box["response"].json()
        assert body["status"] == "cancelled"
        assert body["probes_sent"] == 1
    finally:
        client.app.state.engine.close()
