"""Pydantic 请求/响应模型（/docs 表单与中文描述）。"""
from __future__ import annotations

from pydantic import BaseModel, Field


class UpstreamConfig(BaseModel):
    forward_delay_ms: float = Field(0.0, ge=0, description="去程链路延迟（毫秒），探测包到达上游前注入")
    server_processing_ms: float = Field(0.0, ge=0, description="上游收到请求后到发出应答的处理耗时（毫秒）")
    return_delay_ms: float = Field(0.0, ge=0, description="回程链路延迟（毫秒），应答回到中继前注入")
    loss_pct: float = Field(0.0, ge=0, le=100, description="丢包概率（0-100），命中则该包静默丢弃")
    offline: bool = Field(False, description="失联开关：true 时该上游不响应任何探测")


class UpstreamConfigOut(UpstreamConfig):
    upstream_id: str = Field(..., description="上游标识 ntp1/ntp2/ntp3")
    host: str
    port: int


class RoundRequest(BaseModel):
    upstream_ids: list[str] = Field(..., min_length=1, description="本轮选用的上游标识，如 [\"ntp1\",\"ntp2\"]")
    max_probes: int = Field(..., ge=1, le=64, description="探测包数上限（所有入选上游合计）")
    round_timeout_s: float = Field(..., gt=0, le=120, description="整轮时限（秒），到时立即结算")
    tolerance_ms: float = Field(..., gt=0, description="允许误差（毫秒）：偏差区间整体落入 ±该值 才算校时达标")
    ttl_s: float = Field(..., gt=0, le=86400, description="校时有效期（秒）：自校时成功时刻起算")


class ProbeSample(BaseModel):
    upstream_id: str
    seq: int
    t1: float = Field(..., description="中继发送时刻（中继原始钟，UNIX 秒）")
    t2: float = Field(..., description="上游接收时刻（参考钟）")
    t3: float = Field(..., description="上游应答发送时刻（参考钟）")
    t4: float = Field(..., description="中继收到回包时刻（中继原始钟）")
    rtt_ms: float
    estimate_ms: float
    interval_low_ms: float
    interval_high_ms: float


class RoundResult(BaseModel):
    round_id: int
    status: str = Field(..., description="locked 校时成功 / failed 校时失败 / cancelled 被重置取消")
    reason: str
    selected_upstreams: list[str]
    probes_sent: int
    replies_used: int = Field(..., description="同轮按时收到并用于推算的回包数")
    elapsed_ms: float
    offset_estimate_ms: float | None = Field(None, description="锁定的偏差点估计（参考钟 − 中继钟，毫秒；校正时加到中继钟面上）")
    offset_range_ms: tuple[float, float] | None = Field(None, description="多包交集给出的偏差范围（毫秒，参考−中继）")
    tolerance_ms: float | None = None
    locked_until: str | None = Field(None, description="校时有效期截止时间（UTC ISO）")
    samples: list[ProbeSample]


class RelayState(BaseModel):
    synced: bool
    status: str = Field(..., description="synced 已校时且有效 / unsynced 未同步 / expired 旧结果已到期")
    raw_bias_ms: float = Field(..., description="中继原始钟固定偏差（模拟配置，毫秒）")
    offset_estimate_ms: float | None = Field(None, description="当前生效的校正偏差估计（参考 − 中继，毫秒）")
    offset_range_ms: tuple[float, float] | None = None
    locked_at: str | None = None
    locked_until: str | None = None
    ttl_remaining_ms: float | None = None
    round_active: bool = False
    last_round: RoundResult | None = None


class RelayUdpAnswer(BaseModel):
    reachable: bool
    synced: bool
    li: int
    stratum: int
    reference_id: str
    rtt_ms: float | None
    relay_offset_ms: float | None = Field(
        None, description="中继回包 transmit 与参考真值之差（毫秒），用于直观查看校正效果")
    packet_summary: str
