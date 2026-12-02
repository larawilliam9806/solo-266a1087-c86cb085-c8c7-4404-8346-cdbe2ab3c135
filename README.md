# 授时网关（Time Gateway）

FastAPI 授时网关：通过 UDP 定时探测两台本地 NTP 样例源，按“主源优先、主源超时才用备源”的规则校准，并保证**按发放顺序，时间戳不会倒退**，即使切换到一台慢 2 秒的时钟。

## 快速开始

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

页面可以：

- 查看网关当前发放的时刻、来源（主源 / 备源 / 未同步）、是否在校准、残差；
- 给两台样例源单独设置 **时差**、**延迟应答**、**停答**；
- 连续发放 5 个时间戳，核对是否倒退；
- 查看最近探测轮（谁按时应答、本轮的校偏）与网关的发放记录；
- 发放记录带服务端分配的**连续编号**；在「告警取证包」卡片填入起止编号（含两端）即可下载 JSON 取证包，逐笔还原当时生效的探测轮与最后一次成功校准（均附双源探测明细）。

> 本机没有 Docker 时，可直接运行：
>
> ```bash
> python3 -m venv .venv
> .venv/bin/pip install -r requirements-dev.txt
> .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
> ```

网关与两台样例源都在同一进程内（样例源监听 `127.0.0.1:12345` 与 `127.0.0.1:12346`）。因此 `docker-compose.yml` 只需一个服务。

## 规则与实现

| 需求 | 实现位置 |
| --- | --- |
| 每轮优先主源，主源超时才用同轮按时应答的备源 | `app/gateway.py` 的 `GatewayClock.run_round` |
| 迟到答复作废 | `app/ntp.py` 到点关闭 socket；`GatewayClock._reject_late` 按轮截止时刻剔除迟到结果 |
| 两源都超时按上次校准走时并标记未同步 | `active_source = "unsynced"`，时间戳仍可发放，`synchronized=False` |
| 首次校准前暂不可用 | `NotCalibrated` → `GET /api/time` 返回 503 |
| 探测与换源时照常发放 | 探测在锁外进行，发放锁只覆盖校准/发放的短临界区 |
| 按发放顺序不得倒退 | `app/clock.py` 的 `IssuingClock.issue` 最终钳制 + 慢钟追赶策略 |
| 换源后追上新时钟；慢 2 秒的备源在 5 秒内使偏差 ≤ 100 ms | `IssuingClock` 先短暂保持、再以 0.5 倍速追赶，约 3.5 秒落后归零 |

### 为什么这样不会倒退

- 源时钟**向前**跳（新源更快）：立即对齐，时间戳只会更大。
- 源时钟**向后**跳（切换到慢 2 秒的备源）：不能直接回拨。发放值先短暂保持（不减小），再以半速前进，直到（更慢的）新源线追上它时正好落到新时钟上；此后全速前进。
  - 精确落点：设落后 `g` 秒、保持 `0.25g` 秒，则 `落点 = 切换时刻 + 0.25g + (g - 0.125g)/0.5 = 切换时刻 + 3.5g`；2 秒落后 → 3.5 秒后残差归零，满足“5 秒内 ≤ 100 毫秒”。
  - 追赶过程中的例行校准若只读到小幅正向偏差，视为噪声、不打断追赶；只有大幅前跳才立即切换。
  - 任何情况下 `issue()` 都会最终钳制到不小于上一次发放的值，杜绝倒退。

## 手动验收场景

1. **正常授时**：打开页面，状态为“已同步 · primary”，连续发放时来源均为 primary。
2. **主源停答**：勾选主源“停答”并应用，下一轮探测起来源变为 secondary；发放时间戳仍单调。
3. **主源延迟**：把主源延迟设为大于探测超时（默认 1s，如 1.5s），该轮主源视为超时，备源接管。
4. **备源迟到**：主源停答、备源延迟大于探测超时，该轮备源答复作废，网关标记未同步并继续按上次校准走时。
5. **两源都停答**：状态变为“未同步 · 按上次校准走时”，`GET /api/time` 仍返回 200，来源 `unsynced`。
6. **慢钟接替**：停答主源，切到稳定且慢 2 秒的备源，页面“残差”在 5 秒内归零。
7. **取证包与双源超时**：先发放若干笔并在取证卡片下载其编号区间 JSON，核对每笔的 `effective_round` / `last_calibration_round` 及双源明细；再把两源都停答、强制若干超时轮并在期间发放，下载这些发放编号的包，可见生效轮为超时轮（`chosen=null`）、末次校准为之前的好轮。
8. **区间缺笔**：在取证卡片填入超出页面提示的当前可取范围的起止编号，页面红字显示服务端返回的当前可取范围且不下载文件；直接请求 API 时为 409 + `available_range`。
9. **滚动中下载**：下载大范围取证包的同时连续发放 / 强制探测，授时不中断、两张表按原容量滚动，下载到的包始终完整一致。

## 告警取证包（连续编号 JSON）

告警时间异常时，值班员用发放记录上的**连续编号**定位区间，在页面「告警取证包（JSON）」卡片填入起止编号并下载（区间含两端）。也可以直接请求：

```bash
curl -OJ "http://localhost:8000/api/forensics?from_seq=120&to_seq=180"
```

包结构（`format = time-gateway-forensic-package`）：

- `range`：`{from_seq, to_seq, inclusive: true, count}`，回显受理区间；
- `server_accepted_at`：服务端**受理该下载请求的时刻**；包体在网关锁内一次性快照为纯 JSON 数据，内容以受理时为准，之后两张表继续滚动也不影响已生成的文件；
- `available_range_at_acceptance`：受理时发放表的连续编号 horizon；
- `issuances[]`：区间内每一笔发放，按编号升序，每项含
  - `seq`、`accepted_at`（服务端受理该次发放的墙钟）、`issued_timestamp`（实际发放的网关时间戳）、`stamp`（完整发放字段）；
  - `effective_round`：**该笔发放当时生效的一轮探测**——发放临界区里最新完成的轮次（其结果决定 `active_source`）；
  - `last_calibration_round`：**当时最后一次成功校准的轮次**；
  - 两个轮次对象都带 `seq / started_at / chosen / reason / calibration` 以及 `primary`、`secondary` 的完整探测明细（`ok / offset / rtt / arrived_mono / server_epoch_at_arrival`），不止页面表格里的摘要。

### 保留与回收语义

- 发放编号与轮次编号都是进程内 gapless 连续序列；`/api/state` 的 `issued[]`、`rounds[]` 每条都带 `seq`，并新增 `issued_range` / `rounds_range` 给出当前可取范围与容量。
- 原有两张记录表的容量与滚动方式**不变**（`GatewayClock` 默认各 500；可用环境变量 `ISSUED_LOG_LIMIT` / `HISTORY_LIMIT` 覆盖，Compose 未设置即原容量）。
- 取证层 `app/forensics.py` 是独立的**引用驱动**归档：每轮完整明细都留存；每笔留存发放记录保存到「生效轮 / 末次校准轮」的引用。发放记录滚出 `_issued_log` 时其链接一并删除；轮次明细只有在以下任一条件成立时保留：仍在滚动探测列表中、是当前 `last_round`、或被某笔留存发放引用。其余明细立即回收。
- 因此**双源超时**期间的发放，其 `effective_round` 是超时轮（`chosen=null`、双源 `ok=false`），`last_calibration_round` 指向上一次有源按时应答并校准的轮；即使这两轮后来都被 500 容量的探测列表淘汰，只要引用它们的发放记录还在发放表窗口内，取证包仍能完整查到这两轮及明细。
- 区间校验是**全有或全无**：起止非正整数 / 起始大于结束返回 400；区间内任意编号已滚出发放表或超出最新编号，返回 **409**，体含 `available_range = {first_seq, last_seq, retained, capacity}` 与中文提示，页面会直接显示当前可取范围，不生成文件。

### 下载期间不影响授时

包组装只在锁内复制内存中的不可变快照，不做网络 I/O，JSON 序列化在锁外完成；探测仍在锁外并发进行，发放锁只覆盖短临界区。下载/生成期间 `/api/time` 照常 200，两张表按原容量继续滚动（已由并发自测验证，见下）。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 演示页（发放记录带连续编号，含取证包下载卡片） |
| GET | `/api/time` | 发放一个时间戳（首次校准前 503）；响应含 `seq`、`accepted_at` |
| GET | `/api/state` | 网关状态、两台样例源状态、最近探测轮与发放记录（均带 `seq`），以及 `issued_range` / `rounds_range` |
| GET | `/api/forensics?from_seq=&to_seq=` | 下载区间（含两端）的 JSON 取证包；缺笔返回 409 与 `available_range`。兼容别名 `from`/`to`、`start`/`end` |
| POST | `/api/probe` | 立即执行一轮探测（响应含轮次 `seq`） |
| POST | `/api/source/{primary\|secondary}` | JSON：`skew_seconds`、`delay_seconds`、`stopped` |

## 测试

```bash
.venv/bin/python -m pytest
```

覆盖：校准前不可用、主源优先、主源超时切备源、迟到答复作废、双源超时未同步、换源不倒退、慢 2 秒备源 5 秒内追平、HTTP 相关接口；以及 `tests/test_forensics.py` 的连续编号、取证包结构（生效轮 + 末次校准 + 双源明细）、**双源超时两轮在探测列表淘汰后仍可取证**、缺笔 409 与可取范围、并发滚动期间导出一致性、HTTP 契约与页面控件（共 36 个用例）。

另有两个对运行中实例的自测脚本（仅用 Python 标准库）：

```bash
# 既有验收场景（默认 Compose 实例即可，约 1 分钟）
python3 scripts/selfcheck.py http://127.0.0.1:8000

# 取证流程端到端：结构、缺笔拒绝、双源超时、下载期间并发滚动
python3 scripts/forensic_selfcheck.py http://127.0.0.1:8000

# 含「淘汰后仍可查」的完整滚动验证：用小容量 + 短超时起一个快速实例
HISTORY_LIMIT=8 ISSUED_LOG_LIMIT=16 PROBE_TIMEOUT=0.2 PROBE_INTERVAL=0.2 \
  .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8011
python3 scripts/forensic_selfcheck.py http://127.0.0.1:8011 --evict
```

## 已知限制 / 未完成

- 本次交付环境的沙箱**没有 `docker` / `docker compose` 可执行文件与守护进程，且 unprivileged user namespace 被策略拒绝（`unshare -U` Operation not permitted）**，因此未能在该沙箱内实际执行 `docker compose up --build`。已完成的等价核对：`docker-compose.yml` YAML 解析通过、全部环境变量与 `app/main.py` 读取一致、Compose healthcheck 命令实测通过；并用 **Dockerfile 中完全相同的启动命令** `uvicorn app.main:app --host 0.0.0.0 --port 8000`（依赖按 `requirements.txt` 锁定版本安装）启动服务，跑通全部 36 个 pytest、`scripts/selfcheck.py` 全部可执行场景，以及 `scripts/forensic_selfcheck.py`（含 `--evict` 的淘汰留存实测与并发滚动下载）。在装有 Docker 的环境中按 README 顶部 `docker compose up --build` 即可启动；`Dockerfile` 仅 `COPY app ./app`，新增的 `app/forensics.py` 会自动入镜像且无新依赖。
- 样例源的「延迟」是服务端处理延迟：若延迟小于探测超时，该源仍按按时应答使用，但 NTP 偏移公式会带入约「延迟/2」的偏差。这是演示用简化，不是真实 NTP 的非对称路径模型；延迟大于超时则整轮作废。
- 样例源不校验请求的 originate 时间戳，不实现真实 NTP 的请求-答复配对与限速。由于网关每次探测都用新 socket、超时即关闭，迟到答复无法串到后续轮次。
- 时间戳与连续编号只保证进程内单调/连续，不做跨重启持久化；进程重启后编号从 1 重新开始、从头校准。取证包也只覆盖当前进程仍在发放表窗口（默认最近 500 笔）内的记录；更早的发放编号已随原容量滚动淘汰，区间包含它们时会被拒绝并提示当前范围。
- 没有客户端认证/限流，仅用于本地演示。
