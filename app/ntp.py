"""NTP 报文编解码与四时间戳校时数学。

时间戳约定（全部为“该设备自己钟面读到的秒数”，UNIX 纪元浮点秒）：
    t1 客户端发送时刻（本演练里是中继原始钟）
    t2 服务端接收时刻（上游参考钟）
    t3 服务端应答发送时刻（上游参考钟）
    t4 客户端接收时刻（中继原始钟）

设去程链路耗时 d+、回程 d-（均 >= 0 且未知），中继相对参考钟的固定偏差为 b
（中继钟面 = 参考真值 + b；本演练默认 b=1.25s），则：
    t2 - t1 = d+ - b
    t4 - t3 = d- + b
单包能证明的偏差范围（注意 est 的约定是“参考钟 − 中继钟”，故与 b 异号）：
    est = ((t2 - t1) + (t3 - t4)) / 2 = -b + (d+ - d-)/2
    rtt = (t4 - t1) - (t3 - t2) = d+ + d-      # 总往返链路耗时
    b' = -b ∈ [est - rtt/2, est + rtt/2]       # 非对称延迟下参考−中继的完整取值区间
中继校正：校正时间 = 中继原始钟面 + est（= 钟面 - b）。
多份回包（上游共用同一参考钟）的区间取交集，交集半宽（采纳中点补偿后的残余
不确定度）不超过允许误差，即证明校时达标。
"""
from __future__ import annotations

import struct

NTP_EPOCH_OFFSET = 2208988800  # 1900-01-01 与 1970-01-01 相差的秒数
PACKET_SIZE = 48

MODE_CLIENT = 3
MODE_SERVER = 4
VERSION = 4


def to_ntp(ts: float) -> bytes:
    """UNIX 浮点秒 -> 8 字节 NTP 时间戳（32 位秒 + 32 位小数）。"""
    secs = int(ts)
    frac = int(round((ts - secs) * (1 << 32)))
    if frac == 1 << 32:  # 四舍五入进位
        secs += 1
        frac = 0
    return struct.pack("!II", secs + NTP_EPOCH_OFFSET, frac)


def from_ntp(data: bytes) -> float:
    """8 字节 NTP 时间戳 -> UNIX 浮点秒。"""
    secs_ntp, frac = struct.unpack("!II", data)
    return secs_ntp - NTP_EPOCH_OFFSET + frac / (1 << 32)


def build_client_packet(transmit_ts: float) -> bytes:
    """构造 VN4 客户端请求（LI=0, mode=3），仅填发送时间戳。"""
    pkt = bytearray(PACKET_SIZE)
    pkt[0] = (VERSION << 3) | MODE_CLIENT
    pkt[1] = 0  # stratum 未定义
    pkt[2] = 4  # poll
    pkt[3] = 0xE4  # precision = -28
    pkt[40:48] = to_ntp(transmit_ts)
    return bytes(pkt)


class NTPPacket:
    def __init__(self, li: int, vn: int, mode: int, stratum: int, poll: int,
                 precision: int, ref_id: bytes, ref_ts: float,
                 origin: float, recv: float, transmit: float):
        self.li = li
        self.vn = vn
        self.mode = mode
        self.stratum = stratum
        self.poll = poll
        self.precision = precision
        self.ref_id = ref_id
        self.ref_ts = ref_ts
        self.origin = origin
        self.recv = recv
        self.transmit = transmit

    @property
    def synced(self) -> bool:
        return self.li != 3 and self.stratum not in (0, 16)


def parse_packet(data: bytes) -> NTPPacket:
    if len(data) < PACKET_SIZE:
        raise ValueError("NTP 报文不足 48 字节")
    b0 = data[0]
    li = (b0 >> 6) & 0x3
    vn = (b0 >> 3) & 0x7
    mode = b0 & 0x7
    stratum = data[1]
    poll = data[2]
    precision = struct.unpack("!b", bytes([data[3]]))[0]
    ref_id = bytes(data[12:16])
    ref_ts = from_ntp(data[16:24])
    origin = from_ntp(data[24:32])
    recv = from_ntp(data[32:40])
    transmit = from_ntp(data[40:48])
    return NTPPacket(li, vn, mode, stratum, poll, precision, ref_id,
                     ref_ts, origin, recv, transmit)


def build_server_packet(*, request: bytes, recv_ts: float, transmit_ts: float,
                        stratum: int, ref_id: bytes, ref_ts: float,
                        li: int = 0) -> bytes:
    """构造服务端应答：原样回填请求的 origin 时间戳。"""
    pkt = bytearray(PACKET_SIZE)
    pkt[0] = (li << 6) | (VERSION << 3) | MODE_SERVER
    pkt[1] = stratum
    pkt[2] = 4
    pkt[3] = 0xE4
    pkt[12:16] = ref_id
    pkt[16:24] = to_ntp(ref_ts)
    # 回填客户端请求里的 transmit 作为 origin
    pkt[24:32] = request[40:48]
    pkt[32:40] = to_ntp(recv_ts)
    pkt[40:48] = to_ntp(transmit_ts)
    return bytes(pkt)


def offset_interval(t1: float, t2: float, t3: float, t4: float) -> tuple[float, float, float, float]:
    """由四个时间戳返回 (区间下界, 区间上界, 往返耗时 rtt, 点估计 est)，单位秒。

    调用方需先做 rtt 合理性校验；rtt 为负说明回包不属于本次探测或钟异常。
    """
    rtt = (t4 - t1) - (t3 - t2)
    est = ((t2 - t1) + (t3 - t4)) / 2.0
    return est - rtt / 2.0, est + rtt / 2.0, rtt, est


def intersect(intervals: list[tuple[float, float]]) -> tuple[float, float] | None:
    """多个偏差区间取交集；无交集返回 None。"""
    if not intervals:
        return None
    lo = max(iv[0] for iv in intervals)
    hi = min(iv[1] for iv in intervals)
    return (lo, hi) if lo <= hi else None
