# Streaming Proxy Lab

用 FastAPI 和 HTTPX 比较同一条 SSE 流在直连、Pull-based Gateway 和 Queue-based Gateway 三种路径下的接收时间。Mock Engine 每隔约 20 毫秒生成一条事件，共 100 条，每条包含 `index` 和 `timestamp_ns`。

## 1. 本地运行

在仓库根目录执行 `uv sync`。在 macOS 上使用 Python 3.10 或更新版本，让客户端和服务端的 `time.monotonic_ns()` 可以跨进程比较。

在两个终端中分别启动 Mock Engine 和 Gateway：

```bash
uv run python -m uvicorn streaming_proxy_lab.mock_engine:app --port 8000
```

```bash
uv run python -m uvicorn streaming_proxy_lab.gateway:app --port 8001
```

在第三个终端选择客户端模式：

```bash
uv run python streaming_proxy_lab/client.py direct
uv run python streaming_proxy_lab/client.py pull
uv run python streaming_proxy_lab/client.py queue
```

| 模式 | 请求路径 | 转发方式 |
| --- | --- | --- |
| `direct` | Mock Engine 的 `GET /stream` | 直接接收 SSE |
| `pull`（默认） | Gateway 的 `GET /proxy/pull` | 下游消费时，Gateway 从上游读取并原样转发字节 |
| `queue` | Gateway 的 `GET /proxy/queue` | 独立 Reader 将字节放入每个请求自己的队列，最多缓存 5 个数据块 |

可以用 
```
curl -N http://127.0.0.1:8000/stream
curl -N http://127.0.0.1:8001/proxy/pull 
curl -N http://127.0.0.1:8001/proxy/queue
```
直接查看返回内容

## 2. 输出指标

- `Time to first token` 是客户端收到响应头后，到读到第一条 SSE 数据的时间。
- `event interval` 是相邻两条事件在客户端的接收间隔。
- `generate_to_receive` 是事件从 Mock Engine 生成到客户端读取的时间。这个指标需要两端运行在同一台机器并共享单调时钟。

所有指标均以纳秒（ns）输出。

## 3. 实验

### 3.1 分别直连、Pull-based、Queue-based，观察输出指标

三种模式交替运行，各重复 10 次，每次接收 100 条事件。下表为各指标的中位数，单位为毫秒（ms）。

| 模式 | 首条事件耗时（ms） | 相邻事件间隔（ms） | 生成到接收延迟（ms） |
| --- | ---: | ---: | ---: |
| 直连 | 20.957 | 21.102 | 0.303 |
| Pull-based | 21.767 | 21.107 | 0.487 |
| Queue-based | 21.788 | 21.104 | 0.602 |

三种模式的相邻事件间隔都约为 21.1 ms。相比直连，Pull-based 和 Queue-based 的首条事件分别晚了 0.810 ms 和 0.831 ms，生成到接收延迟的中位数分别高了 0.184 ms 和 0.299 ms。

### 3.2 修改 HTTPX chunk_size=512，模拟 API 攒批

Pull-based 在 get_from_upstream() 里改成：
```
async for chunk in response.aiter_raw(chunk_size=512):
    yield chunk
```

Queue-based 在 reader() 里改创建迭代器的那行：
```
chunks = response.aiter_raw(chunk_size=512)
```

运行发现，确实有数据集中交付的情况出现：
```
Time to first token: 223389666 ns
index=0, event interval= -- ns, generate_to_receive=187965458 ns
index=1, event interval=16459 ns, generate_to_receive=167708959 ns
index=2, event interval=5750 ns, generate_to_receive=146228042 ns
index=3, event interval=2750 ns, generate_to_receive=125103375 ns
index=4, event interval=1833 ns, generate_to_receive=104741958 ns
index=5, event interval=2000 ns, generate_to_receive=83851958 ns
index=6, event interval=1833 ns, generate_to_receive=63766666 ns
index=7, event interval=1834 ns, generate_to_receive=42693417 ns
index=8, event interval=1750 ns, generate_to_receive=21615750 ns
index=9, event interval=211142750 ns, generate_to_receive=211659709 ns
index=10, event interval=44083 ns, generate_to_receive=190589625 ns
index=11, event interval=12917 ns, generate_to_receive=169517542 ns
index=12, event interval=10750 ns, generate_to_receive=148444000 ns
index=13, event interval=9666 ns, generate_to_receive=127944250 ns
index=14, event interval=10459 ns, generate_to_receive=106878584 ns
index=15, event interval=8708 ns, generate_to_receive=85753542 ns
index=16, event interval=9667 ns, generate_to_receive=64574167 ns
index=17, event interval=9916 ns, generate_to_receive=43420916 ns
index=18, event interval=11625 ns, generate_to_receive=22314333 ns
index=19, event interval=190613584 ns, generate_to_receive=191739459 ns
...
```

#### 攒批前后对比

默认 `aiter_raw()` 和 `aiter_raw(chunk_size=512)` 各跑一轮，每轮交替测试三种模式，各重复 10 次。下表的每个单元格为「中位数 / P95」，单位为毫秒。每个模式在每轮有 10 个首条事件耗时、990 个相邻事件间隔和 1,000 个生成到接收延迟样本。P95 用最近秩法计算，因此首条事件耗时的 P95 是这 10 次中的最大值。

| 模式 | 设置 | 首条事件耗时（ms） | 相邻事件间隔（ms） | 生成到接收延迟（ms） |
| --- | --- | ---: | ---: | ---: |
| Pull-based | 默认 | 21.744 / 22.303 | 21.110 / 21.362 | 0.464 / 0.640 |
| Pull-based | 512 字节 | 211.714 / 215.094 | 0.009 / 190.106 | 105.885 / 191.433 |
| Queue-based | 默认 | 21.686 / 21.929 | 21.111 / 21.428 | 0.581 / 0.846 |
| Queue-based | 512 字节 | 211.807 / 212.451 | 0.009 / 189.968 | 106.155 / 191.754 |

- 两种 Gateway 的首条事件耗时中位数从约 22 ms 升到约 212 ms，生成到接收延迟的 P95 从不到 1 ms 升到约 191–192 ms。
- 攒批后，相邻事件间隔的中位数降到约 9 µs，P95 升到约 190 ms。这与上面日志里一组事件连续到达、随后等待下一组的现象一致。

### 3.3 在 Gateway 下游消费路径中加入 100ms 异步等待，观察背压

更新 def reader, 观察 Reader 状态、Queue Occupancy、上游读取时间。

```python
async def reader(request: Request, queue: asyncio.Queue, end_obj: object):
    client = request.app.state.http_client
    try:
        async with client.stream("GET", upstream_url) as response:
            chunks = response.aiter_raw()
            try:
                while True:
                    read_start = time.monotonic_ns()
                    try:
                        chunk = await chunks.__anext__()
                    except StopAsyncIteration:
                        break
                    read_ms = (time.monotonic_ns() - read_start) / 1e6

                    size_before_put = queue.qsize()
                    put_start = time.monotonic_ns()
                    await queue.put(chunk)
                    put_ms = (time.monotonic_ns() - put_start) / 1e6

                    print(
                        f"reader size_before_put={size_before_put} "
                        f"size_after_put={queue.qsize()} "
                        f"read_ms={read_ms:.3f} put_ms={put_ms:.3f}"
                    )
            finally:
                await chunks.aclose()
    except Exception as exc:
        await queue.put(exc)
    else:
        await queue.put(end_obj)
```

原始：

```
reader size_before_put=0 size_after_put=1 read_ms=20.992 put_ms=0.009
reader size_before_put=0 size_after_put=1 read_ms=20.830 put_ms=0.004
reader size_before_put=0 size_after_put=1 read_ms=20.807 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=20.850 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.091 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.085 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.117 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.153 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.177 put_ms=0.005
reader size_before_put=0 size_after_put=1 read_ms=21.183 put_ms=0.004
reader size_before_put=0 size_after_put=1 read_ms=21.009 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.150 put_ms=0.004
reader size_before_put=0 size_after_put=1 read_ms=21.977 put_ms=0.004
reader size_before_put=0 size_after_put=1 read_ms=21.185 put_ms=0.006
reader size_before_put=0 size_after_put=1 read_ms=21.004 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.034 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=20.525 put_ms=0.003
reader size_before_put=0 size_after_put=1 read_ms=21.055 put_ms=0.003
...
```

在 Gateway 下游消费路径中加入 100ms 异步等待：

```
reader size_before_put=0 size_after_put=1 read_ms=20.967 put_ms=0.011
reader size_before_put=0 size_after_put=1 read_ms=20.674 put_ms=0.002
reader size_before_put=1 size_after_put=2 read_ms=20.193 put_ms=0.002
reader size_before_put=2 size_after_put=3 read_ms=21.095 put_ms=0.002
reader size_before_put=3 size_after_put=4 read_ms=21.077 put_ms=0.002
reader size_before_put=3 size_after_put=4 read_ms=21.069 put_ms=0.002
reader size_before_put=4 size_after_put=5 read_ms=21.137 put_ms=0.003
reader size_before_put=5 size_after_put=5 read_ms=20.428 put_ms=57.344
reader size_before_put=5 size_after_put=5 read_ms=0.242 put_ms=101.464
reader size_before_put=5 size_after_put=5 read_ms=0.198 put_ms=100.342
reader size_before_put=5 size_after_put=5 read_ms=0.439 put_ms=100.540
reader size_before_put=5 size_after_put=5 read_ms=0.170 put_ms=101.403
reader size_before_put=5 size_after_put=5 read_ms=0.225 put_ms=101.397
reader size_before_put=5 size_after_put=5 read_ms=0.213 put_ms=100.827
reader size_before_put=5 size_after_put=5 read_ms=0.220 put_ms=100.413
reader size_before_put=5 size_after_put=5 read_ms=0.050 put_ms=100.565
```

可以看到在Gateway 下游消费路径中加入 100ms 异步等待	，queue occupancy 上升，入 queue 速度降至 100ms 左右，上游生产数据有挤压，导致从上游读下一个数据入 queue 的时间从 20ms 降到 0.2ms 左右。
