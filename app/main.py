"""FastAPI 应用工厂：/docs 页面完成全部演练操作。

两种部署形态：
  * 本地/测试（embedded=True）：同进程内启动三台模拟上游 UDP 服务，
    配置接口直接改内存；
  * Docker compose（embedded=False）：上游是独立容器，中继通过真实
    UDP 跨容器探测，配置接口经 HTTP 转发到对应上游的控制面。
"""
from __future__ import annotations

from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, HTTPException

from .clocks import ReferenceClock, RelayClock, UpstreamClock
from .engine import (RoundBusyError, RoundCancelledError, RoundEngine,
                     UnknownUpstreamError, UpstreamEntry)
from .registry import (DEFAULT_UPSTREAM_IDS, UpstreamRegistry,
                       build_remote_registry, control_base_url)
from .relay_udp import RelayUdpServer
from .schemas import (ProbeSample, RelayState, RelayUdpAnswer, RoundRequest,
                      RoundResult, UpstreamConfig, UpstreamConfigOut)
from .upstream import SimulatedUpstream, UpstreamRuntimeConfig

# 模拟上游默认监听端口（嵌入式）
DEFAULT_UPSTREAM_PORTS = {"ntp1": 11001, "ntp2": 11002, "ntp3": 11003}
DEFAULT_RELAY_PORT = 11123
DEFAULT_BIAS_MS = 1250.0  # 中继原始钟固定偏差（毫秒）


def _iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def _sample_out(sample) -> ProbeSample:
    return ProbeSample(
        upstream_id=sample.upstream_id, seq=sample.seq,
        t1=sample.t1, t2=sample.t2, t3=sample.t3, t4=sample.t4,
        rtt_ms=sample.rtt * 1000.0, estimate_ms=sample.estimate * 1000.0,
        interval_low_ms=sample.lo * 1000.0, interval_high_ms=sample.hi * 1000.0)


def _round_out(outcome) -> RoundResult:
    lock = outcome.lock
    return RoundResult(
        round_id=outcome.round_id, status=outcome.status, reason=outcome.reason,
        selected_upstreams=outcome.upstream_ids, probes_sent=outcome.probes_sent,
        replies_used=len(outcome.samples), elapsed_ms=outcome.elapsed_s * 1000.0,
        offset_estimate_ms=(lock.estimate * 1000.0 if lock else None),
        offset_range_ms=((lock.range_low * 1000.0, lock.range_high * 1000.0)
                         if lock else None),
        tolerance_ms=outcome.tolerance_ms,
        locked_until=(_iso(lock.locked_wall + lock.ttl_s) if lock else None),
        samples=[_sample_out(s) for s in outcome.samples])


def create_app(*, embedded: bool = True,
               relay_host: str = "127.0.0.1", relay_port: int = DEFAULT_RELAY_PORT,
               relay_bias_ms: float = DEFAULT_BIAS_MS) -> FastAPI:
    app = FastAPI(
        title="机房 NTP 中继校时演练",
        version="1.0",
        description=(
            "三台模拟上游共用参考钟，可分别设置去程延迟、回程延迟、应答耗时与失联；"
            "中继原始钟带固定偏差。在本页选择本轮上游并发起真实 UDP 校时，"
            "仅采信同轮按时收到的 NTP 回包，按四时间戳推算偏差范围；"
            "单包或多包交集能证明误差达标即更新中继，有效期自校时成功起算。"))
    app.state.embedded = embedded
    app.state.reference = ReferenceClock()
    app.state.relay_clock = RelayClock(app.state.reference, relay_bias_ms / 1000.0)
    app.state.relay_host = relay_host
    app.state.relay_port = relay_port

    if embedded:
        registry = UpstreamRegistry()
        app.state.upstreams: dict[str, SimulatedUpstream] = {}
        for uid in DEFAULT_UPSTREAM_IDS:
            port = DEFAULT_UPSTREAM_PORTS[uid]
            upstream = SimulatedUpstream(
                uid, "127.0.0.1", port,
                UpstreamClock(app.state.reference), UpstreamRuntimeConfig())
            upstream.start()
            app.state.upstreams[uid] = upstream
            registry.add(UpstreamEntry(uid, "127.0.0.1", port))
    else:
        registry = build_remote_registry()
        app.state.upstreams = {}

    app.state.registry = registry
    app.state.engine = RoundEngine(
        app.state.relay_clock, registry, reference=app.state.reference)
    app.state.relay_server = RelayUdpServer(
        relay_host, relay_port, app.state.relay_clock,
        app.state.engine, app.state.reference)
    app.state.relay_server.start()

    # ---------- 状态与说明 ----------
    @app.get("/health", tags=["基础"], summary="存活检查")
    def health() -> dict:
        return {"status": "ok", "embedded": embedded,
                "upstreams": registry.ids()}

    @app.get("/status", response_model=RelayState, tags=["校时"],
             summary="查看中继同步状态、当前偏差范围与最近校时轮次")
    def get_status() -> RelayState:
        engine: RoundEngine = app.state.engine
        lock = engine.current_lock()
        last = engine.last_outcome()
        if lock is None:
            # 区分“重置/从未成功”和“旧结果到期”；重置会推进供时代次
            status_text = ("expired 旧校时结果已到期"
                           if engine.ever_locked_since_reset()
                           else "unsynced 尚未同步（已重置或从未校时）")
            return RelayState(
                synced=False, status=status_text,
                raw_bias_ms=app.state.relay_clock.bias * 1000.0,
                offset_estimate_ms=None, offset_range_ms=None,
                locked_at=None, locked_until=None, ttl_remaining_ms=None,
                round_active=engine.active,
                last_round=_round_out(last) if last else None)
        return RelayState(
            synced=True, status="synced 已校时且结果在有效期内",
            raw_bias_ms=app.state.relay_clock.bias * 1000.0,
            offset_estimate_ms=lock.estimate * 1000.0,
            offset_range_ms=(lock.range_low * 1000.0, lock.range_high * 1000.0),
            locked_at=_iso(lock.locked_wall),
            locked_until=_iso(lock.locked_wall + lock.ttl_s),
            ttl_remaining_ms=lock.remaining_s() * 1000.0,
            round_active=engine.active,
            last_round=_round_out(last))

    # ---------- 上游配置 ----------
    @app.get("/upstreams", response_model=list[UpstreamConfigOut],
             tags=["上游配置"], summary="列出三台上游及其延迟/失联配置")
    def list_upstreams() -> list[UpstreamConfigOut]:
        if embedded:
            return [UpstreamConfigOut(**u.snapshot())
                    for u in app.state.upstreams.values()]
        result = []
        for entry in registry.all():
            base = control_base_url(entry.upstream_id)
            try:
                resp = httpx.get(f"{base}/config", timeout=3.0)
                resp.raise_for_status()
                result.append(UpstreamConfigOut(**resp.json()))
            except httpx.HTTPError as exc:
                raise HTTPException(502, f"上游 {entry.upstream_id} 控制面不可达: {exc}")
        return result

    @app.put("/upstreams/{upstream_id}/config", response_model=UpstreamConfigOut,
             tags=["上游配置"],
             summary="设置某台上游的去程/回程延迟、应答耗时、丢包率与失联开关")
    def set_upstream_config(upstream_id: str, cfg: UpstreamConfig) -> UpstreamConfigOut:
        if upstream_id not in registry.ids():
            raise HTTPException(404, f"未知上游 {upstream_id}，可选 {registry.ids()}")
        payload = cfg.model_dump()
        if embedded:
            upstream: SimulatedUpstream = app.state.upstreams[upstream_id]
            upstream.update_config(**payload)
            return UpstreamConfigOut(**upstream.snapshot())
        base = control_base_url(upstream_id)
        try:
            resp = httpx.put(f"{base}/config", json=payload, timeout=3.0)
            resp.raise_for_status()
            return UpstreamConfigOut(**resp.json())
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"上游 {upstream_id} 控制面不可达: {exc}")

    # ---------- 校时 ----------
    @app.post("/sync/round", response_model=RoundResult, tags=["校时"],
              summary="发起一轮真实 UDP 校时（同步等待整轮结束）")
    def run_sync_round(req: RoundRequest) -> RoundResult:
        unknown = [u for u in req.upstream_ids if u not in registry.ids()]
        if unknown:
            raise HTTPException(404, f"未知上游 {unknown}，可选 {registry.ids()}")
        engine: RoundEngine = app.state.engine
        # 收到请求即固定供时代次：若在注册轮次前发生了重置，本轮按取消结算，
        # 保证重置成功后旧请求不会占用 active、也不会再发探测。
        request_epoch = engine.serving_epoch()
        try:
            outcome = engine.run_round(
                upstream_ids=req.upstream_ids,
                max_probes=req.max_probes,
                round_timeout_s=req.round_timeout_s,
                tolerance_ms=req.tolerance_ms,
                ttl_s=req.ttl_s,
                request_epoch=request_epoch)
        except RoundCancelledError as exc:
            # 取消不占用“忙”状态：只有请求到达后、注册轮次前已发生重置的请求
            # 会走到这里（其余取消由执行线程以结果返回）。原请求答取消。
            if exc.outcome is not None:
                return _round_out(exc.outcome)
            raise HTTPException(409, str(exc))
        except RoundBusyError as exc:
            raise HTTPException(409, str(exc))
        except UnknownUpstreamError as exc:
            raise HTTPException(404, f"未知上游 {exc}")
        return _round_out(outcome)

    @app.get("/sync/history", response_model=list[RoundResult],
             tags=["校时"], summary="最近 10 轮校时记录（含失败轮）")
    def sync_history() -> list[RoundResult]:
        return [_round_out(o) for o in app.state.engine.history()]

    @app.post("/relay/reset", tags=["校时"],
              summary="重置中继：立即清除校时结果并取消在途轮次（不等上游回包）")
    def reset_relay() -> dict:
        engine: RoundEngine = app.state.engine
        cancelled_round = engine.reset()
        return {"status": "reset", "synced": False,
                "cancelled_active_round": cancelled_round}

    @app.post("/relay/bias", tags=["校时"],
             summary="修改中继原始钟固定偏差（毫秒，仅演练用）")
    def set_bias(bias_ms: float) -> dict:
        app.state.relay_clock.set_bias(bias_ms / 1000.0)
        return {"raw_bias_ms": bias_ms}

    # ---------- 中继 UDP 实测 ----------
    @app.get("/relay/query", response_model=RelayUdpAnswer, tags=["中继 UDP"],
             summary="向中继发一个真实 UDP NTP 请求，查看回包、实测偏差与同步状态")
    def query_relay() -> RelayUdpAnswer:
        try:
            answer = app.state.relay_server.query()
        except OSError:
            raise HTTPException(503, "中继 UDP 端口不可达")
        return RelayUdpAnswer(**answer)

    return app


def create_upstream_control_app(upstream: SimulatedUpstream) -> FastAPI:
    """独立上游容器内的控制面（compose 模式），同时承载 UDP 模拟服务。"""
    app = FastAPI(title=f"模拟 NTP 上游 {upstream.upstream_id}", version="1.0")
    upstream.start()
    app.state.upstream = upstream

    @app.get("/health", tags=["基础"])
    def health() -> dict:
        return {"status": "ok", "upstream": upstream.upstream_id}

    @app.get("/config", response_model=UpstreamConfigOut, tags=["配置"])
    def get_config() -> UpstreamConfigOut:
        return UpstreamConfigOut(**upstream.snapshot())

    @app.put("/config", response_model=UpstreamConfigOut, tags=["配置"])
    def put_config(cfg: UpstreamConfig) -> UpstreamConfigOut:
        upstream.update_config(**cfg.model_dump())
        return UpstreamConfigOut(**upstream.snapshot())

    return app
