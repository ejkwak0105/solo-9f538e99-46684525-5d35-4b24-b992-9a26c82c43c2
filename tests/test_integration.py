"""端到端集成测试：真实 UDP 探测 + 真实 FastAPI 应用。

覆盖：
  1. 单包即可证明达标 -> 锁定，UDP 回包给出校正时间；
  2. 去程/回程延迟不等 -> 单包区间超标，多包交集（共用参考钟）压缩到容差内才锁定；
  3. 失联轮次失败时旧结果继续服务，TTL 到期后 UDP 答未同步（LI=3/stratum16）；
  4. 超时丢失的回包不计入，恢复后可重新锁定。
"""
from __future__ import annotations

import socket
import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _make_client(bias_ms: float = 1250.0) -> TestClient:
    # 每次取 4 个空闲端口（三台上游 + 中继）
    ports = [_free_udp_port() for _ in range(4)]
    app = create_app(
        embedded=True, relay_host="127.0.0.1", relay_port=ports[3],
        relay_bias_ms=bias_ms)
    # 嵌入式上游默认端口被工厂写死，这里把上游重新绑到随机端口
    from app.engine import UpstreamEntry
    app.state.upstreams.clear()
    app.state.registry._entries.clear()
    from app.clocks import UpstreamClock
    from app.upstream import SimulatedUpstream, UpstreamRuntimeConfig
    for uid, port in zip(("ntp1", "ntp2", "ntp3"), ports[:3]):
        upstream = SimulatedUpstream(
            uid, "127.0.0.1", port,
            UpstreamClock(app.state.reference), UpstreamRuntimeConfig())
        upstream.start()
        app.state.upstreams[uid] = upstream
        app.state.registry.add(UpstreamEntry(uid, "127.0.0.1", port))
    # 缩短单包接收窗口，便于演练“超过窗口的迟到回包被排除”
    app.state.engine._probe_window = 0.2
    return TestClient(app)


@pytest.fixture()
def client():
    with _make_client() as c:
        yield c


def _round(client: TestClient, **overrides) -> dict:
    payload = {
        "upstream_ids": ["ntp1", "ntp2", "ntp3"],
        "max_probes": 8,
        "round_timeout_s": 6.0,
        "tolerance_ms": 20.0,
        "ttl_s": 2.0,
    }
    payload.update(overrides)
    r = client.post("/sync/round", json=payload)
    assert r.status_code == 200, r.text
    return r.json()


def test_single_packet_lock_and_corrected_udp_answer(client: TestClient) -> None:
    """默认零延迟：RTT 极小，单包区间即落入容差，立即锁定。"""
    result = _round(client, max_probes=4, tolerance_ms=50.0)
    assert result["status"] == "locked"
    assert result["probes_sent"] == 1
    assert result["replies_used"] == 1
    sample = result["samples"][0]
    # est 约定为“参考钟 − 中继钟”，中继快 1250ms 故 est ≈ -1250ms
    assert sample["estimate_ms"] == pytest.approx(-1250.0, abs=15.0)
    assert abs(result["offset_range_ms"][0] + 1250.0) < 20.0
    assert abs(result["offset_range_ms"][1] + 1250.0) < 20.0

    status = client.get("/status").json()
    assert status["synced"] is True
    assert status["offset_estimate_ms"] == pytest.approx(-1250.0, abs=15.0)
    assert status["ttl_remaining_ms"] is not None

    answer = client.get("/relay/query").json()
    assert answer["reachable"] is True and answer["synced"] is True
    assert answer["stratum"] == 3 and answer["reference_id"] == "LOCK"
    # 中继已补偿偏差，回包时间与参考真值之差应远小于原始 1250ms 偏差
    assert abs(answer["relay_offset_ms"]) < 20.0


def test_asymmetric_forward_return_delays_need_intersection(client: TestClient) -> None:
    """三台上游分别配置方向不同的非对称延迟（去程≠回程）：

    单包区间半宽 = RTT/2 都在 35ms 左右，20ms 容差下单包不达标；
    但因共用同一参考钟，不同偏置方向的区间取交集后半宽可收敛到容差内，
    第二份回包即锁定，验证“多份回包合在一起证明达标”。
    """
    asym_configs = {
        "ntp1": {"forward_delay_ms": 60.0, "return_delay_ms": 10.0},  # est ≈ -b + 25
        "ntp2": {"forward_delay_ms": 10.0, "return_delay_ms": 60.0},  # est ≈ -b - 25
        "ntp3": {"forward_delay_ms": 35.0, "return_delay_ms": 35.0},  # est ≈ -b
    }
    for uid, delays in asym_configs.items():
        r = client.put(f"/upstreams/{uid}/config", json={
            "forward_delay_ms": delays["forward_delay_ms"],
            "server_processing_ms": 0.0,
            "return_delay_ms": delays["return_delay_ms"],
            "loss_pct": 0.0,
            "offline": False})
        assert r.status_code == 200

    # 5ms 容差：即便多包交集（半宽约 10ms）也无法达标
    fail = _round(client, max_probes=6, round_timeout_s=10.0, tolerance_ms=5.0)
    assert fail["status"] == "failed"
    assert fail["replies_used"] >= 2
    assert "仍超出允许误差" in fail["reason"]

    # 20ms 容差：单包（半宽 35ms）不达标，交集收敛后在第 2~3 个回包锁定
    ok = _round(client, max_probes=6, round_timeout_s=10.0, tolerance_ms=20.0)
    assert ok["status"] == "locked"
    assert ok["replies_used"] >= 2
    assert ok["replies_used"] <= 3
    lo, hi = ok["offset_range_ms"]
    # 真实 est = -b = -1250ms，交集必须覆盖它
    assert lo <= -1250.0 <= hi
    assert (hi - lo) / 2.0 <= 20.0  # 残余误差达标
    # 交集中点接近真实值 -1250ms，不再带单包 ±25ms 的方向性偏置
    assert (lo + hi) / 2.0 == pytest.approx(-1250.0, abs=10.0)

    answer = client.get("/relay/query").json()
    assert answer["synced"] is True


def test_failed_round_keeps_old_result_until_ttl_expires(client: TestClient) -> None:
    # 先成功校时，TTL 取长一点以覆盖整个失败轮次
    first = _round(client, max_probes=3, tolerance_ms=50.0, ttl_s=4.0)
    assert first["status"] == "locked"
    assert client.get("/status").json()["synced"] is True

    # 全部失联：本轮必然失败，旧结果未到期前 UDP 仍可服务
    for uid in ("ntp1", "ntp2", "ntp3"):
        client.put(f"/upstreams/{uid}/config", json={
            "forward_delay_ms": 0.0, "server_processing_ms": 0.0,
            "return_delay_ms": 0.0, "loss_pct": 0.0, "offline": True})
    failed = _round(client, max_probes=4, round_timeout_s=1.2, ttl_s=4.0)
    assert failed["status"] == "failed"
    assert failed["probes_sent"] == 4 and failed["replies_used"] == 0
    assert "没有收到任何同轮有效回包" in failed["reason"]
    # 等待回包/失败期间旧结果继续生效
    answer = client.get("/relay/query").json()
    assert answer["synced"] is True and answer["stratum"] == 3

    # 恢复一台上游，做一次短 TTL 锁定，用于验证到期行为
    client.put("/upstreams/ntp1/config", json={
        "forward_delay_ms": 0.0, "server_processing_ms": 0.0,
        "return_delay_ms": 0.0, "loss_pct": 0.0, "offline": False})
    short = _round(client, upstream_ids=["ntp1"],
                   max_probes=3, tolerance_ms=50.0, ttl_s=0.6)
    assert short["status"] == "locked"
    assert client.get("/relay/query").json()["synced"] is True

    # 旧结果到期：状态变 expired，UDP 答 LI=3 / stratum=16
    time.sleep(0.7)
    status = client.get("/status").json()
    assert status["synced"] is False
    assert status["status"].startswith("expired")
    answer = client.get("/relay/query").json()
    assert answer["synced"] is False
    assert answer["li"] == 3 and answer["stratum"] == 16

    # 恢复其余上游并重新校时成功
    for uid in ("ntp2", "ntp3"):
        client.put(f"/upstreams/{uid}/config", json={
            "forward_delay_ms": 0.0, "server_processing_ms": 0.0,
            "return_delay_ms": 0.0, "loss_pct": 0.0, "offline": False})
    again = _round(client, max_probes=3, tolerance_ms=50.0, ttl_s=2.0)
    assert again["status"] == "locked"
    answer = client.get("/relay/query").json()
    assert answer["synced"] is True and answer["stratum"] == 3


def test_unknown_upstream_does_not_stall_engine(client: TestClient) -> None:
    r = client.post("/sync/round", json={
        "upstream_ids": ["ntpX"], "max_probes": 2,
        "round_timeout_s": 2.0, "tolerance_ms": 50.0, "ttl_s": 2.0})
    assert r.status_code == 404
    # 引擎不应停留在忙状态，后续正常轮次仍可发起
    assert client.get("/status").json()["round_active"] is False
    ok = _round(client, max_probes=2, tolerance_ms=50.0)
    assert ok["status"] == "locked"


def test_slow_reply_beyond_window_is_excluded(client: TestClient) -> None:
    """回程 400ms 超过单包接收窗口：本轮零回包，不得锁定。"""
    client.put("/upstreams/ntp1/config", json={
        "forward_delay_ms": 0.0, "server_processing_ms": 0.0,
        "return_delay_ms": 400.0, "loss_pct": 0.0, "offline": False})
    result = _round(client,
                    upstream_ids=["ntp1"], max_probes=2,
                    round_timeout_s=3.0, tolerance_ms=50.0)
    assert result["status"] == "failed"
    assert result["replies_used"] == 0
    assert result["probes_sent"] == 2
