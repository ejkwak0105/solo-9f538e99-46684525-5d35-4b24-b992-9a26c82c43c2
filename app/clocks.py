"""演练用的三种时钟。

ReferenceClock 是三台上游共用的参考钟（真值）；UpstreamClock 直接读参考钟，
表示上游本身没有偏差；RelayClock 是中继的原始本地钟，相对参考钟存在固定偏差
bias（中继钟面 = 真值 + bias），等待校时引擎去测定并补偿。
"""
from __future__ import annotations

import time


class ReferenceClock:
    """共用参考钟。基于单调钟驱动，避免宿主机 wall clock 跳变影响演练。"""

    def __init__(self) -> None:
        self._base_wall = time.time()
        self._base_mono = time.monotonic()

    def now(self) -> float:
        return self._base_wall + (time.monotonic() - self._base_mono)


class UpstreamClock:
    """模拟上游：与参考钟同源，无自身偏差。"""

    def __init__(self, reference: ReferenceClock) -> None:
        self._ref = reference

    def now(self) -> float:
        return self._ref.now()


class RelayClock:
    """中继原始钟：真值 + 固定偏差 bias（秒）。"""

    def __init__(self, reference: ReferenceClock, bias: float) -> None:
        self._ref = reference
        self._bias = float(bias)

    @property
    def bias(self) -> float:
        return self._bias

    def set_bias(self, bias: float) -> None:
        self._bias = float(bias)

    def now(self) -> float:
        return self._ref.now() + self._bias
