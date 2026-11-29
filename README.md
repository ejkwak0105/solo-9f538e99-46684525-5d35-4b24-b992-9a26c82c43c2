# 机房 NTP 中继校时演练（FastAPI + 真实 UDP）

机房设备开机时从**内网 NTP 中继**取时。本项目在本地完整演练这条链路：三台模拟
NTP 上游共用一个参考钟，可分别注入去程延迟、回程延迟、应答耗时、丢包与失联；
中继自己的原始钟带固定偏差，通过真实 UDP NTP 探测测定偏差并在有效期内对外给时。

## 1. 组成与端口

| 角色 | 进程 | 端口 |
| --- | --- | --- |
| 模拟上游 ntp1/ntp2/ntp3 | 真实 UDP NTP 服务（stratum=2），三台共用 `ReferenceClock` | UDP 11001/11002/11003 |
| 上游控制面（仅 compose 独立部署时） | FastAPI `GET/PUT /config` | HTTP 9001/9002/9003 |
| NTP 中继 | 对外 UDP NTP 服务（同步后 stratum=3，RefID=LOCK；未同步 LI=3/stratum=16） | UDP 11123 |
| 中继控制面 | FastAPI，Swagger 在 `/docs` | HTTP 8000（本地默认 18000 之外自定） |

本地嵌入式模式下，三台上游与中继跑在同一进程，配置接口直接改内存；
Docker compose 模式下上游是三个独立容器，中继跨容器发真实 UDP，配置经 HTTP 转发。

## 2. 快速开始

### 本地（无需 Docker）

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m uvicorn app.main:create_app --factory --port 18000
# 浏览器打开 http://127.0.0.1:18000/docs
```

命令行直接试取中继 UDP 回包：

```bash
.venv/bin/python scripts/ntp_query.py 127.0.0.1 11123
```

### Docker compose

```bash
docker compose up --build
# 中继文档： http://localhost:8000/docs
# 中继 NTP：  UDP localhost:11123
python3 scripts/ntp_query.py 127.0.0.1 11123
```

## 3. /docs 操作流程

1. `PUT /upstreams/{id}/config`：给每台上游设去程/回程延迟（ms）、应答耗时、
   丢包率、失联开关。
2. `POST /sync/round`：选本轮上游，填**探测包数上限、整轮时限、允许误差（ms）、
   校时有效期 TTL（s）**，同步等待本轮结束。
3. `GET /status`：查看同步状态、生效的偏差估计与偏差范围、TTL 剩余、最近轮次。
4. `GET /relay/query` 或 `scripts/ntp_query.py`：作为普通 NTP 客户端向中继发
   真实 UDP 请求，查看回包字段、实测 RTT 与回包钟差。
5. `GET /sync/history`：最近 10 轮记录（含失败轮、实发探测数、锁定耗时、
   每包四时间戳与区间）。`POST /relay/reset` 清锁定回到冷启动。

## 4. 校时数学（四时间戳）

`t1/t4` 读中继原始钟，`t2/t3` 读上游参考钟；去程耗时 d+、回程 d- 未知且非负，
中继钟面 = 真值 + b：

```
rtt = (t4-t1) - (t3-t2) = d+ + d-
est = ((t2-t1)+(t3-t4))/2 = -b + (d+ - d-)/2     # est 约定为“参考 − 中继”
参考−中继 的可行区间 = [est - rtt/2, est + rtt/2]
```

- **单包**：区间半宽 = rtt/2。半宽 ≤ 允许误差即可单包证明达标。
- **多包**：上游同源，各包区间取**交集**；采纳交集中点作为偏差估计（中继给时 =
  原始钟面 + est），补偿后的残余不确定度 = 交集半宽。半宽 ≤ 允许误差才锁定。
- 容差约束的是**补偿后的残余误差**，不是偏差绝对值——1250ms 的固定偏差会被
  整体补偿掉。
- 只采信**同轮、同源地址、origin 时间戳与本包 t1 匹配、且在时限内收到**的回包；
  迟到/错源/重影包一律丢弃。
- 锁定后有效期自**校时成功时刻**起算；失败或等待回包期间继续使用未到期旧结果，
  到期后 UDP 回 LI=3、stratum=16，设备不得采用。

## 5. 实测结果（本机冒烟，原始偏差 1250ms）

| 场景 | 配置 | 结果 |
| --- | --- | --- |
| 冷启动 | 未校时 | UDP 回 LI=3/stratum=16，回包钟差 +1249.9ms |
| 单包达标 | 零延迟，容差 50ms | 实发 1 包即锁定，est≈-1250ms，校正后回包钟差 \|0.14\|ms |
| 非对称延迟（去程≠回程） | ntp1 60/10、ntp2 10/60、ntp3 35/35 ms，容差 5ms | 6 包全回，交集半宽 ±10.36ms，**失败**并保留旧结果 |
| 同上，容差 20ms | 同上 | 第 **2** 个回包交集半宽 ±10.40ms 达标即停，实发 2 包，锁定耗时 146ms，中点 -1250.01ms |
| 全失联 | 三台 offline，时限 1.2s | 实发 4 包 0 回包，失败；TTL 内 UDP 仍 stratum=3 正常给时 |
| TTL 到期 | 短 TTL 锁定后等待 | 状态 expired，UDP 回 LI=3/stratum=16 |
| 轮次进行中取时 | 单包 300ms 慢探测 | 等待回包期间旧结果不中断，回包钟差 -0.004ms |
| 并发轮次 | 两轮同时 POST | 第二轮返回 HTTP 409 |

自动化测试（`pytest`，10 项全过）：四时间戳数学/交集/编解码 6 项单测 +
真实 UDP 端到端 4 项（单包锁定与校正、非对称交集、失败保留与到期、迟到回包排除）。

## 6. 目录

```
app/ntp.py        NTP 报文编解码、偏差区间与交集
app/clocks.py     共用参考钟 / 上游钟 / 带固定偏差的中继原始钟
app/upstream.py   模拟上游真实 UDP 服务（延迟/丢包/失联注入）
app/engine.py     校时引擎（真实 UDP 探测、同轮采信、锁定与 TTL）
app/relay_udp.py  中继对外 UDP NTP 服务与试取客户端
app/main.py       FastAPI 应用工厂（嵌入式 / compose 远程两种形态）
app/__main__.py   进程入口（RELAY_MODE 切换中继/上游角色）
scripts/ntp_query.py  纯标准库 UDP 试取脚本
tests/            单元与端到端集成测试
```

## 7. 余项与演练边界

- 模拟链路延迟用服务端 `sleep` 实现，时间戳按“延迟后到达”打点，语义与真实
  非对称链路一致；宿主机调度抖动会带来亚毫秒级误差，已在测试断言中留裕量。
- 未实现 NTP 认证（NTS/Symmetric Key）、真实内核 disciplined clock（adjtime/
  chrony）与频率漂移建模；本演练聚焦**偏差范围的可证明性与有效期治理**。
- 单包接收窗口默认 1s（测试夹具调到 0.2s 便于构造超时），整轮时限仍是硬上限。
- 上游丢包为独立伯努利试验；如需确定性丢包序列可在 `UpstreamRuntimeConfig`
  上扩展。
