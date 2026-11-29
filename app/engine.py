"""校时引擎：对入选上游发真实 UDP NTP 探测，只采信同轮按时回包。

规则实现：
  * t1/t4 读中继原始钟，t2/t3 来自上游（共用参考钟）；
  * 单个探测包得到一个偏差闭区间，多包区间取交集；
  * 交集整体落入 ±允许误差 即判定校时达标，锁定校正值，有效期自成功时刻起算；
  * 校时失败、等待回包期间，UDP 服务继续使用未到期的旧锁定结果；
  * 旧结果到期后对外答“未同步”（LI=3, stratum=16）。

重置语义：
  * reset() 立即清除锁定结果、递增供时代次并取消在途轮次，不等待上游回包或
    整轮时限；返回后即可发起新一轮；
  * 整个引擎只维护一个上游探测 UDP 套接字，连续“重置 + 校时”不会叠加套接字；
  * 被取消的轮次不再发包，迟到回包与旧轮收尾都不得写入锁定或供时状态；
  * 取消轮次只在历史里记录一次，状态 cancelled，并保留实发探测数。
"""
from __future__ import annotations

import contextlib
import select
import socket
import threading
import time
from dataclasses import dataclass, field

from .clocks import RelayClock
from .ntp import (PACKET_SIZE, VERSION, build_client_packet,
                  from_ntp, intersect, offset_interval, parse_packet)

# 单个探测包等待回包的最大窗口（秒），同时还受整轮时限 deadline 约束
PROBE_WINDOW_S = 1.0
ORIGIN_TOLERANCE_S = 1e-6
HISTORY_LIMIT = 10


class RoundBusyError(RuntimeError):
    """已有一轮校时正在进行。"""


class UnknownUpstreamError(KeyError):
    """选择了未注册的上游标识。"""


class RoundCancelledError(RuntimeError):
    """在途轮次已被重置取消。"""

    def __init__(self, message: str, outcome: "RoundOutcome | None" = None):
        super().__init__(message)
        self.outcome = outcome


@dataclass
class UpstreamEntry:
    upstream_id: str
    host: str
    port: int


@dataclass
class Sample:
    upstream_id: str
    seq: int
    t1: float
    t2: float
    t3: float
    t4: float
    rtt: float
    estimate: float
    lo: float
    hi: float


@dataclass
class LockResult:
    estimate: float                      # 采纳的偏差点估计（秒，中继 - 参考）
    range_low: float
    range_high: float
    tolerance_ms: float
    locked_wall: float                   # 校时成功的 wall 时间
    locked_mono: float                   # 对应的单调钟锚点
    ttl_s: float
    ref_ts: float = 0.0                  # 锁定时刻的参考钟时间（NTP Reference Timestamp）

    def expired(self, mono_now: float | None = None) -> bool:
        mono_now = time.monotonic() if mono_now is None else mono_now
        return mono_now >= self.locked_mono + self.ttl_s

    def remaining_s(self, mono_now: float | None = None) -> float:
        mono_now = time.monotonic() if mono_now is None else mono_now
        return max(0.0, self.locked_mono + self.ttl_s - mono_now)


@dataclass
class RoundOutcome:
    round_id: int
    status: str
    reason: str
    upstream_ids: list[str]
    probes_sent: int
    elapsed_s: float
    samples: list[Sample] = field(default_factory=list)
    merged: tuple[float, float] | None = None
    tolerance_ms: float | None = None
    ttl_s: float | None = None
    lock: LockResult | None = None


@dataclass
class _ActiveRound:
    round_id: int
    cancel: threading.Event = field(default_factory=threading.Event)


class RoundEngine:
    def __init__(self, relay_clock: RelayClock,
                 registry,  # Mapping[str, UpstreamEntry]
                 reference=None,        # ReferenceClock，用于记录锁定瞬间的参考时间
                 probe_window_s: float = PROBE_WINDOW_S):
        self._clock = relay_clock
        self._registry = registry
        self._reference = reference
        self._probe_window = probe_window_s
        self._state_lock = threading.Lock()
        # 供时闸门：reset() 递增该代次；轮次开始与锁定都绑定开轮时的代次。
        # 代次已被重置推进的轮次不得再发包、写锁定，只在历史里补记一次 cancelled。
        self._serving_epoch = 0
        self._active_round: _ActiveRound | None = None
        self._lock: LockResult | None = None
        self._ever_locked_since_reset = False
        self._history: list[RoundOutcome] = []
        self._counter = 0
        # 探测套接字在整个引擎生命周期内复用，保证任何时刻最多占用一个 UDP 套接字；
        # 取消/超时后清空接收缓冲，避免旧回包串入下一轮。
        self._sock_lock = threading.Lock()
        self._sock: socket.socket | None = None
        # 只允许一个轮次实际使用探测套接字。重置会立即放开“忙”闸门，被取消的
        # 旧轮最多在下一次 50ms 取消检查时退出，新轮只需等这最后一小段，而不必
        # 等上游回包或整轮时限。
        self._probe_turn = threading.Lock()

    # ---------- 状态读取 ----------
    @property
    def active(self) -> bool:
        return self._active_round is not None

    def serving_epoch(self) -> int:
        """当前供时代次；reset 后递增，用于让旧请求判为未同步。"""
        with self._state_lock:
            return self._serving_epoch

    def ever_locked_since_reset(self) -> bool:
        """自最近一次重置以来是否成功校时过（用于区分“从未同步”与“结果到期”）。"""
        with self._state_lock:
            return self._ever_locked_since_reset

    def current_lock(self) -> LockResult | None:
        with self._state_lock:
            lock = self._lock
        if lock is not None and lock.expired():
            return None
        return lock

    @contextlib.contextmanager
    def answer_guard(self, epoch: int):
        """在持有状态锁期间给出“本次应答可用的锁定结果”（可能为 None）。

        中继在锁内完成“判定 + 构造 + 发送”整段：reset() 也要拿同一把锁，
        因此要么本次应答完整发生在重置生效前，要么重置后一律按未同步回答，
        不存在“已判定为同步、发出前被重置”的窗口。
        发送为本地 UDP sendto，耗时极短，不会阻塞重置。
        """
        with self._state_lock:
            lock = self._lock if self._serving_epoch == epoch else None
            if lock is not None and lock.expired():
                lock = None
            yield lock

    def history(self) -> list[RoundOutcome]:
        with self._state_lock:
            return list(self._history)

    def last_outcome(self) -> RoundOutcome | None:
        with self._state_lock:
            return self._history[-1] if self._history else None

    def clear_lock(self) -> None:
        """仅清除锁定结果（不推进供时代次、不取消在途轮次）。"""
        with self._state_lock:
            self._lock = None

    def _insert_history_locked(self, outcome: RoundOutcome) -> None:
        """按 round_id 顺序记入历史，同一轮只记一次（调用方需持有状态锁）。

        被取消的旧轮可能比新轮更晚收尾；按轮号插入可保证历史顺序稳定，
        且旧轮收尾不会覆盖或重复记录新轮。
        """
        if any(o.round_id == outcome.round_id for o in self._history):
            return
        self._history.append(outcome)
        self._history.sort(key=lambda o: o.round_id)
        if len(self._history) > HISTORY_LIMIT:
            self._history = self._history[-HISTORY_LIMIT:]

    def _append_history(self, outcome: RoundOutcome) -> None:
        with self._state_lock:
            self._insert_history_locked(outcome)

    def reset(self) -> bool:
        """重置中继：清锁定、推进供时代次、取消在途轮次，立即返回。

        不等待上游回包、不等整轮时限。返回后 active 即为 False，可立即开新轮。
        返回 True 表示当时确有在途轮次被取消（该轮由执行线程统一记入历史）。
        """
        with self._state_lock:
            self._lock = None
            self._serving_epoch += 1
            self._ever_locked_since_reset = False
            active = self._active_round
            # 立即摘掉在途轮次，让 reset 返回后马上可以开新轮（不等旧轮收尾）
            self._active_round = None
            if active is not None:
                active.cancel.set()
            return active is not None

    def _discard_pending_replies(self) -> None:
        """清空探测套接字接收缓冲：旧轮/重置前发出的探测的迟到回包在这里丢弃。"""
        sock = self._sock
        if sock is None:
            return
        while True:
            try:
                readable, _, _ = select.select([sock], [], [], 0)
            except (OSError, ValueError):
                return
            if not readable:
                return
            try:
                sock.recv(2048)
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                return

    def _probe_socket(self) -> socket.socket:
        """懒创建并复用唯一的探测 UDP 套接字。"""
        with self._sock_lock:
            if self._sock is None:
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                sock.setblocking(False)
                self._sock = sock
            else:
                self._discard_pending_replies()
            return self._sock

    def close(self) -> None:
        with self._sock_lock:
            if self._sock is not None:
                with contextlib.suppress(OSError):
                    self._sock.close()
                self._sock = None

    # ---------- 校时轮次 ----------
    def run_round(self, upstream_ids: list[str], max_probes: int,
                  round_timeout_s: float, tolerance_ms: float,
                  ttl_s: float,
                  request_epoch: int | None = None) -> RoundOutcome:
        """执行一轮校时。

        request_epoch 由调用方在收到请求时读取：若请求到达后、注册轮次前发生过
        重置，本轮直接以 cancelled 结算，不注册 active、不发任何探测，确保重置
        成功后不会被旧请求挡住。
        """
        # 先做入参校验，避免占用 active 后再失败把引擎卡在“忙”状态
        entries: list[UpstreamEntry] = []
        for uid in upstream_ids:
            entry = self._registry.get(uid)
            if entry is None:
                raise UnknownUpstreamError(uid)
            entries.append(entry)

        active: _ActiveRound | None
        with self._state_lock:
            if self._active_round is not None:
                raise RoundBusyError("已有一轮校时正在进行，请等待其结束")
            self._counter += 1
            round_id = self._counter
            epoch = self._serving_epoch
            stale_request = (request_epoch is not None
                             and request_epoch != self._serving_epoch)
            if stale_request:
                active = None
            else:
                active = _ActiveRound(round_id=round_id)
                self._active_round = active

        if active is None:
            outcome = RoundOutcome(
                round_id=round_id, status="cancelled",
                reason="请求在重置前到达、重置已生效：本轮不发出任何探测，中继保持未同步",
                upstream_ids=list(upstream_ids), probes_sent=0, elapsed_s=0.0,
                samples=[], merged=None, tolerance_ms=tolerance_ms, ttl_s=ttl_s,
                lock=None)
            self._append_history(outcome)
            raise RoundCancelledError("本轮校时已被重置取消", outcome)

        tolerance_s = tolerance_ms / 1000.0
        started = time.monotonic()
        deadline = started + round_timeout_s
        samples: list[Sample] = []
        intervals: list[tuple[float, float]] = []
        probes_sent = 0
        lock: LockResult | None = None
        merged: tuple[float, float] | None = None
        reason = ""
        cancelled = False
        cursor = 0

        # 被取消的旧轮可能还能在 50ms 内看到一次取消信号并退出；新轮在此
        # 短暂等待其释放探测套接字，绝不等到上游回包或整轮时限。
        got_turn = self._probe_turn.acquire(timeout=0.25)
        try:
            if not got_turn:
                reason = "等待上一轮停止发包超时，本轮未发出任何探测"
            else:
                self._probe_socket()  # 开轮即清掉重置前遗留的迟到回包
                while probes_sent < max_probes and time.monotonic() < deadline:
                    if active.cancel.is_set():
                        cancelled = True
                        break
                    entry = entries[cursor % len(entries)]
                    cursor += 1
                    sent, sample = self._probe(entry, probes_sent + 1, deadline,
                                               active.cancel)
                    if sent:
                        probes_sent += 1
                    if sample is None:
                        if active.cancel.is_set():
                            cancelled = True
                            break
                        continue  # 超时/丢失：只凭按时收到的回包，跳过
                    samples.append(sample)
                    intervals.append((sample.lo, sample.hi))
                    merged = intersect(intervals)
                    if merged is not None:
                        # 采纳交集中点作为偏差估计；校准时把它整体补偿掉，
                        # 因此“允许误差”约束的是补偿后的残余不确定度（区间半宽），
                        # 而不是偏差本身的绝对大小。
                        half_width = (merged[1] - merged[0]) / 2.0
                        if half_width <= tolerance_s:
                            estimate = (merged[0] + merged[1]) / 2.0
                            lock = LockResult(
                                estimate=estimate,
                                range_low=merged[0], range_high=merged[1],
                                tolerance_ms=tolerance_ms,
                                locked_wall=time.time(),
                                locked_mono=time.monotonic(),
                                ttl_s=ttl_s,
                                ref_ts=(self._reference.now()
                                        if self._reference is not None else 0.0))
                            reason = (f"偏差交集 [{merged[0]*1000:.3f}, "
                                      f"{merged[1]*1000:.3f}] ms，采纳中点补偿后残余误差 "
                                      f"±{half_width*1000:.3f} ms ≤ ±{tolerance_ms:.3f} ms")
                            break

                if active.cancel.is_set():
                    cancelled = True
                # 取消发生在锁定判定之后：丢弃本轮锁定，绝不写入供时状态
                if cancelled:
                    lock = None
                    reason = ("本轮被重置取消：已停止发包，未采用剩余回包，"
                              "中继保持未同步")
                elif got_turn and lock is None:
                    reason = self._failure_reason(samples, merged, tolerance_s, deadline)
        finally:
            if got_turn:
                # 取消后清空缓冲，防止仍在网络中的回包进入下一轮
                if cancelled:
                    with self._sock_lock:
                        self._discard_pending_replies()
                self._probe_turn.release()
            elapsed = time.monotonic() - started
            outcome = RoundOutcome(
                round_id=round_id,
                status=("cancelled" if cancelled
                        else "locked" if lock is not None else "failed"),
                reason=reason,
                upstream_ids=list(upstream_ids),
                probes_sent=probes_sent,
                elapsed_s=elapsed,
                samples=[] if cancelled else samples,
                merged=None if cancelled else merged,
                tolerance_ms=tolerance_ms,
                ttl_s=ttl_s,
                lock=None if cancelled else lock)
            with self._state_lock:
                # 只有仍属当前供时代次的轮次才能落地锁定与历史；
                # 被重置取消的轮次仍补记一次历史（cancelled），其余旧代次轮次丢弃。
                current = epoch == self._serving_epoch
                if current:
                    if lock is not None:
                        self._lock = lock
                        self._ever_locked_since_reset = True
                    self._insert_history_locked(outcome)
                else:
                    # 新一轮可能已先落地；旧轮只补记一次 cancelled，绝不覆盖新轮。
                    if active.cancel.is_set():
                        self._insert_history_locked(outcome)
                if self._active_round is active:
                    self._active_round = None
        if cancelled:
            raise RoundCancelledError("本轮校时已被重置取消", outcome)
        return outcome

    @staticmethod
    def _failure_reason(samples, merged, tolerance_s, deadline) -> str:
        if not samples:
            if time.monotonic() >= deadline:
                return "整轮时限内没有收到任何同轮有效回包，保持旧的校时结果（若已到期则未同步）"
            return "没有收到任何同轮有效回包，保持旧的校时结果（若已到期则未同步）"
        if merged is None:
            return "各回包推算的偏差区间没有交集，无法给出一致偏差，保持旧结果"
        half_width = (merged[1] - merged[0]) / 2.0
        return (f"偏差交集 [{merged[0]*1000:.3f}, {merged[1]*1000:.3f}] ms，"
                f"采纳中点后残余误差 ±{half_width*1000:.3f} ms 仍超出允许误差 "
                f"±{tolerance_s*1000:.3f} ms，保持旧结果")

    def _probe(self, entry: UpstreamEntry, seq: int,
               deadline: float, cancel: threading.Event | None = None
               ) -> tuple[bool, Sample | None]:
        """发一个真实 UDP 探测；仅接受同轮、同源、origin 匹配的按时回包。

        使用引擎唯一的探测套接字；等待回包期间以 50ms 为粒度检查取消信号，
        重置取消后立即返回、不再发包。返回 (是否已发出探测, 回包样本)。
        """
        cancel = cancel or threading.Event()
        remaining = deadline - time.monotonic()
        if remaining <= 0 or cancel.is_set():
            return False, None
        sock = self._probe_socket()
        window_end = time.monotonic() + min(self._probe_window, remaining)
        t1 = self._clock.now()
        try:
            sock.sendto(build_client_packet(t1), (entry.host, entry.port))
        except OSError:
            return False, None
        while True:
            if cancel.is_set():
                return True, None
            now = time.monotonic()
            if now >= window_end or now >= deadline:
                return True, None
            try:
                readable, _, _ = select.select(
                    [sock], [], [], min(0.05, window_end - now, deadline - now))
            except (OSError, ValueError):
                return True, None
            if not readable:
                continue
            try:
                data, addr = sock.recvfrom(2048)
            except (BlockingIOError, InterruptedError):
                continue
            except OSError:
                return True, None
            if (addr[0], addr[1]) != (entry.host, entry.port):
                continue  # 非本上游地址，忽略并继续等
            if len(data) < PACKET_SIZE:
                continue
            try:
                pkt = parse_packet(data)
            except ValueError:
                continue
            if pkt.mode != 4 or pkt.vn != VERSION:
                continue
            # origin 必须与本包 t1 匹配：排除迟到的上一轮/上一包回包
            if abs(pkt.origin - t1) > ORIGIN_TOLERANCE_S:
                continue
            t4 = self._clock.now()
            lo, hi, rtt, est = offset_interval(t1, pkt.recv, pkt.transmit, t4)
            if rtt < 0:
                continue
            return True, Sample(
                upstream_id=entry.upstream_id, seq=seq,
                t1=t1, t2=pkt.recv, t3=pkt.transmit, t4=t4,
                rtt=rtt, estimate=est, lo=lo, hi=hi)
