# 实验 005 · 测量网关增加的延迟和瓶颈

## 摘要

- **低负载开销：** 并发 1–10 时，网关使 TTFT P50 增加约 3–6 ms，ITL P50 基本不变。
- **容量拐点：** 并发 20 起 TTFT 长尾逐渐增大；并发从 60 升到 70 时，TTFT P50 从约 55 ms 跳到数百毫秒。单进程网关在约 150 请求/秒时接近饱和。
- **瓶颈位置：** 延迟主要集中在网关调用 HTTPX 发送请求到取得上游连接之间。同期网关 CPU 峰值约 100%，单个请求的 CPU 开销上升。
- **下一步：** 用 CPU profiling 找出热点，再做单因素对照实验验证。

## 1. 实验设置

- 环境：macOS 13.2.1（Apple Silicon），Python 3.14.6，HTTPX 0.29.0，httpcore 1.0.9。客户端、网关和 Mock Engine 运行在同一台机器上，网关为单进程。
- 负载：闭环压测，输入 1008 tokens，输出 30 tokens。Mock TTFT 50 ms、TPOT 10 ms，单个请求理想耗时 340 ms。
- 采样：每组预热 10 秒后发送 1000 个正式请求。除特别说明外每档测 3 轮，交替直连和经网关的先后顺序。表中数值为各轮分位数的中位数，单位 ms。
- 配额：`tenant_02` 调高到 2000 万 RPM、2,147,483,647 TPM，避免限流干扰。
- 指标定义见 [压测说明](../benchmarks/README.md)。

## 2. 直连与经网关对比

每格为 **直连 / 经网关**。本组请求全部成功，逐轮数据见 [005-gateway-baseline.csv](005-gateway-baseline.csv)。

| 并发 | 轮数 | TTFT P50 | TTFT P99 | ITL P50 | ITL P99 |
|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 54.3 / 59.9 | 60.7 / 86.2 | 10.17 / 10.12 | 12.0 / 12.1 |
| 5 | 3 | 53.6 / 57.1 | 65.7 / 85.8 | 9.91 / 9.97 | 12.4 / 13.1 |
| 10 | 3 | 52.7 / 56.0 | 67.2 / 94.0 | 9.90 / 9.84 | 12.0 / 15.4 |
| 50 | 3 | 53.1 / 54.5 | 79.2 / 411.7 | 9.90 / 9.91 | 16.5 / 15.5 |
| 100 | 3 | 61.3 / 913.9 | 118.8 / 5251.0 | 9.94 / 11.97 | 19.0 / 54.7 |

ITL 衡量的是相邻输出的间隔，网关给每个事件增加的固定开销不会体现在 ITL 上。

## 3. 网关内部分段计时

网关为每个请求记录以下阶段：

- `before_upstream`：进入中间件到调用 HTTPX `send`，含鉴权、分词和准入。
- `upstream_wait`：调用 `send` 到收到首个有效输出，可再拆为 `to_headers`（到收到响应头）和 `headers_to_output`。
- `forward`：收到首个有效输出到发送给客户端完成。

在并发 20–100 之间加密采样，节选如下，完整数据见 [005-gateway-timing.csv](005-gateway-timing.csv)。

| 并发 | 直连 TTFT P50 | 网关 TTFT P50 | 网关 TTFT P99 | before_upstream P99 | upstream_wait P99 | forward P99 |
|---:|---:|---:|---:|---:|---:|---:|
| 20 | 52.6 | 55.0 | 107.1 | 19.8 | 85.9 | 0.07 |
| 40 | 52.4 | 54.0 | 264.1 | 42.6 | 212.7 | 0.05 |
| 60 | 52.5 | 55.2 | 683.0 | 92.0 | 595.6 | 0.08 |
| 70 | 53.1 | 395.3 | 2533.7 | 125.3 | 2500.6 | 0.08 |
| 100 | 56.6 | 754.2 | 5236.3 | 123.2 | 5176.7 | 0.05 |

- 并发 70–100 时，每轮最慢的 10 个请求有 99% 以上的时间花在 `upstream_wait`。
- 响应结束后的额度结算 P99 不到 0.01 ms。SQLite 写入本身的 P99 在各档约为 3.5–26 ms，等待工作线程的 P99 不到 3 ms。并发 100 时写完后等待协程恢复的 P99 达到 84 ms，说明事件循环繁忙。
- 网关 27,000 个请求中失败 89 个，其中 87 个是 `inter_token_timeout`，大多成批出现在个别轮次；另外 2 个是 HTTPX `ReadError`。直连失败 1 个。SQLite 写入无失败。

## 4. 拐点附近的进一步排查

针对并发 60 和 70 单独复测，同时采集进程 CPU 和事件循环延迟。12,000 个请求全部成功，逐轮数据见 [005-gateway-runtime.csv](005-gateway-runtime.csv)。

| 经网关 | 并发 60 | 并发 70 |
|---|---:|---:|
| 吞吐量（请求/秒） | 149 | 82 |
| 客户端 TTFT P50 / P99 | 54.6 / 647 | 300.6 / 2241 |
| before_upstream P50 / P99 | 1.9 / 90 | 18.1 / 123 |
| to_headers P50 / P99 | 1.4 / 540 | 216.8 / 2169 |
| └ 取得连接前 P50 / P99 | 0.2 / 520 | 173.3 / 2126 |
| └ 取得连接到响应头 P50 / P99 | 1.1 / 32 | 38.2 / 88 |
| headers_to_output P50 / P99 | 50.1 / 86 | 50.0 / 98 |
| 网关 CPU 平均 / 峰值 | 90% / 92% | 82% / 101% |
| 每请求 CPU（估算） | 6.0 | 9.9 |
| 网关事件循环延迟（最差窗口 P99） | 16.8 | 50.3 |
| Engine CPU 平均 | 43% | 24% |

同样两档直连 Engine 时，吞吐量为 167 和 190 请求/秒，TTFT P50 均约 53 ms。

- **延迟集中在取得连接之前。** 并发 70 时，最慢的 10 个请求约 95% 的时间花在这一段。因连接池达到上限而排队的时间 P99 不到 0.01 ms，可以排除连接数不足。
- **网关接近 CPU 饱和。** 并发 70 时 CPU 峰值达到一个核。平均值下降，可能是因为压测后半段只剩少数慢请求。`before_upstream` 和取得连接之后的阶段也一起变慢，符合事件循环整体繁忙的表现。
- **单个请求的开销随并发上升。** 吞吐量下降的同时，每请求 CPU 从约 6 ms 升到约 10 ms，提示存在随并发增长的开销。

计算口径：吞吐量 = 1000 ÷ 正式压测时长；每请求 CPU = 平均 CPU 使用率 ÷ 吞吐量。CPU 只统计完整落在压测窗口内的采样，因此每请求 CPU 是估算值。连接阶段的数据来自临时挂在 httpcore 内部接口上的探针，该探针已从代码中移除。

## 5. 对网关做 CPU profiling

在并发 70 下，对网关用 py-spy 做 CPU profiling，

```
sudo py-spy record \
    --pid 50640 \
    --duration 60 \
    --rate 100 \
    --output gateway_cpu.svg

sudo py-spy record \
    --pid 50640 \
    --duration 60 \
    --rate 100 \
    --output gateway_cpu_gil.svg --gil # 只保留持有 GIL 的线程
```

从生成的火焰图中可以看到 CPU 热点在 `AsyncConnectionPool._assign_requests_to_connections` 上，对应之前 `to_headers` 时间暴增，我们去看一下
`httpcore/_async/connection_pool.py` 里的 `handle_async_request` 和 `_assign_requests_to_connections` 函数。

**1. 分配连接的开销为什么随并发增长？**

在 httpcore 1.0.9 中，设池内有 N 条连接、M 个请求等待分配。每个待分配请求都要遍历连接池，分别找出可用连接和空闲连接，分配阶段的开销为 O(M × N)。清理阶段还会对每条空闲连接再次遍历全池，最坏为 O(N²)。请求进入和响应关闭时都会触发分配。并发升高时，如果池内连接和待分配请求增多，每次扫描就会更耗时。这些循环同步执行，期间事件循环无法调度其他协程。

**2. 两个请求可能分到同一条空闲连接吗？**

可能。分配时只把连接对象交给请求，直到 HTTP/1.1 真正处理请求时才将连接从 IDLE 改为 ACTIVE。因此，即使按顺序分配，两个请求也可能选中同一条空闲连接。先占用的请求可以继续发送，另一个请求若发现连接已被占用，就会触发 `ConnectionNotAvailable`，清除分配结果并重新扫描连接池。

**3. 为什么 `to_headers` /`to_connection` 很长？**

`to_connection` 从调用 HTTPX 的 `send()` 计到最后一次取得连接对象，包括池扫描、关闭过期连接、调度等待和可能的重新分配。

一个合理的假设：

```
并发增加
    ↓
多个请求竞争同一条空闲连接，连接池的请求数和连接数增加
    ↓
ConnectionNotAvailable 次数增加，连接池遍历开销增加
    ↓
反复执行 _assign_requests_to_connections()
    ↓
重复遍历连接池，增加 CPU 和协程调度开销
    ↓
EventLoop Lag 增加
    ↓
连接占用、释放和重新分配进一步延迟
    ↓
TTFT 出现明显长尾
```

## 6. 针对热点进行优化



**局限：** 本实验的请求只有 0.34 秒，远短于真实 LLM 请求，容量应按请求速率理解，不能直接换算成线上并发数。三个进程同机运行，也会互相影响。

## 附：复现命令

```shell
# 终端 1：Mock Engine
BENCHMARK_MONITOR=1 MOCK_TTFT_SECONDS=0.05 MOCK_TPOT_SECONDS=0.01 \
  uv run python -u -m uvicorn mock_engine.mock_engine:app --port 8002 --no-access-log > /tmp/engine.log

# 终端 2：Gateway
BENCHMARK_MONITOR=1 uv run python -u -m uvicorn gateway.gateway:app \
  --port 8003 --no-access-log > /tmp/gateway.log

# 终端 3：单组压测并汇总
uv run python -m benchmarks.benchmark --url gateway --concurrency 70 > /tmp/client.log
uv run python scripts/summarize_gateway_timing.py /tmp/gateway.log \
  --engine /tmp/engine.log --client /tmp/client.log

# 批量对比直连和经网关
uv run python scripts/benchmark_latency.py --concurrency 10 50 100 --rounds 3
```
