"""NTP 编解码与四时间戳数学的纯单元测试（不涉及网络）。"""
from __future__ import annotations

import math

from app.ntp import (NTP_EPOCH_OFFSET, build_client_packet, from_ntp,
                     intersect, offset_interval, parse_packet, to_ntp)


def test_ntp_timestamp_roundtrip() -> None:
    for ts in (0.0, 1.0, 1_700_000_000.5, 1_700_000_000.123456):
        restored = from_ntp(to_ntp(ts))
        assert math.isclose(restored, ts, abs_tol=1e-7)


def test_ntp_packet_fields() -> None:
    t = 1_700_000_000.25
    pkt = build_client_packet(t)
    assert len(pkt) == 48
    parsed = parse_packet(pkt)
    assert parsed.vn == 4 and parsed.mode == 3
    assert math.isclose(parsed.transmit, t, abs_tol=1e-7)


def test_offset_interval_symmetric_path() -> None:
    # 中继快 1s（b=1），对称链路 d+=d-=0.05s
    b, dp, dm = 1.0, 0.05, 0.05
    t1 = 100.0
    t2 = t1 + dp - b
    t3 = t2 + 0.01
    t4 = t3 + dm + b
    lo, hi, rtt, est = offset_interval(t1, t2, t3, t4)
    assert math.isclose(rtt, dp + dm, abs_tol=1e-9)
    assert math.isclose(est, -b, abs_tol=1e-9)      # 对称时点估计恰为 -b
    assert math.isclose(lo, -b - rtt / 2, abs_tol=1e-9)
    assert math.isclose(hi, -b + rtt / 2, abs_tol=1e-9)


def test_offset_interval_asymmetric_bounds() -> None:
    # 任意非对称拆分 d+ + d- = rtt，真实 -b 都必须落在区间内
    b, rtt = 0.5, 0.1
    for dp in (0.0, 0.02, 0.05, 0.08, 0.1):
        dm = rtt - dp
        t1 = 50.0
        t2 = t1 + dp - b
        t3 = t2
        t4 = t3 + dm + b
        lo, hi, got_rtt, _ = offset_interval(t1, t2, t3, t4)
        assert math.isclose(got_rtt, rtt, abs_tol=1e-9)
        assert lo <= -b <= hi


def test_intersect_basic_and_disjoint() -> None:
    assert intersect([(0.0, 10.0), (2.0, 8.0)]) == (2.0, 8.0)
    assert intersect([(-5.0, 1.0), (0.0, 6.0)]) == (0.0, 1.0)
    assert intersect([(0.0, 1.0), (2.0, 3.0)]) is None
    assert intersect([]) is None


def test_epoch_constant() -> None:
    # NTP 纪元差固定值
    assert NTP_EPOCH_OFFSET == 2208988800
