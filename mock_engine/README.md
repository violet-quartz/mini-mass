# 实验

对 mock_engine 在以下方面进行测试，代码在 /mock_engine/test_client.py

| 场景 | 预期结果 | 用什么来证明 |
|---|---|---|
| 开启 include_usage，不开启 continuous_usage_stats |  流正常结束，返回最终的 usage 统计 | 客户端收到 [DONE]，且只有最后一个 chunk 包含 usage |
| 开启 include_usage，开启 continuous_usage_stats |  流正常结束，返回 usage 统计 | 客户端收到 [DONE]，且每个 chunk 包含 usage |
| 不开启 include_usage | 流正常结束，不返回 usage 统计 | 客户端收到 [DONE]，且没有包含 usage 统计的 chunk |
| 收到 5 个 chunk 后客户端断开 | 引擎任务停止生成 | 引擎日志记录最后生成的 token 序号和任务退出时间 |
| 客户端读得很慢 | 后续 chunk 中出现合并后的多 token delta | 检查客户端输出中的 delta.content，确认单个 chunk 包含多个模拟 token |
| 引擎任务抛出异常 | 客户端收到错误，请求不会挂起 | 记录客户端收到的错误，并用超时检测确认请求及时结束 |
| 引擎崩溃 | 客户端连接被关闭，请求不会挂起 | 记录客户端收到的断连，并用超时检测确认请求及时结束 |


## 1. 启动 Mock Engine

从仓库根目录安装依赖并启动服务：

```bash
uv sync
uv run python -m uvicorn mock_engine.mock_engine:app --port 8002
```

服务提供 `POST /v1/chat/completions`。启动时会加载 tokenizer，默认读取仓库中的 `tokenizers/Qwen3-8B`。如果本地 tokenizer 放在其他目录，用 `MOCK_TOKENIZER` 指定路径。

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `MOCK_TOKENIZER` | `tokenizers/Qwen3-8B` | tokenizer 的本地目录或 Hugging Face 模型 ID |
| `MOCK_TTFT_SECONDS` | `1.0` | 从模拟引擎开始执行到计划产出首个 token 的时间，单位为秒 |
| `MOCK_TPOT_SECONDS` | `0.02` | 后续模拟 token 的计划生成间隔，单位为秒 |

服务启动时读取这些配置。比如要以 200 ms TTFT、1 ms TPOT 启动：

```bash
MOCK_TTFT_SECONDS=0.2 MOCK_TPOT_SECONDS=0.001 \
  uv run python -m uvicorn mock_engine.mock_engine:app --port 8002
```

## 2. 对 /v1/chat/completions 进行测试

另开终端，从仓库根目录执行：

```bash
uv run python mock_engine/test_client.py basic
uv run python mock_engine/test_client.py single-token
uv run python mock_engine/test_client.py usage
uv run python mock_engine/test_client.py continuous-usage
uv run python mock_engine/test_client.py disconnect
uv run python mock_engine/test_client.py slow-reader --read-delay 51
uv run python mock_engine/test_client.py engine-error
uv run python mock_engine/test_client.py engine-crash
```

`basic` 测试关闭 usage，`usage` 测试最终统计，`continuous-usage` 测试逐块累计统计。省略用例名或传 `all` 会按顺序运行全部用例。客户端默认连接 `http://127.0.0.1:8002/v1/chat/completions`，可以用 `--url` 覆盖。

- `disconnect` 读到 5 个 SSE 数据块后关闭响应。用客户端打印的 `request_id` 找对应的引擎退出日志。
- `slow-reader` 请求 50,000 个模拟 token，收到响应头后先暂停读取。`--read-delay` 的单位是秒，默认 15。为增加积压，可用 `MOCK_TPOT_SECONDS=0.001` 重启服务，再跑上面的 51 秒停读用例。恢复读取后，检查相邻内容块的 `usage.completion_tokens` 是否一次增加超过 1。
- `engine-error` 自动发送 `X-Mock-Fault: ENGINE_ERROR`。引擎异常后，客户端可能以 HTTPX 读取异常退出，可用 `request_id` 对照服务端日志。
- `engine-crash` 自动发送 `X-Mock-Fault: ENGINE_CRASH`。模拟引擎崩溃的情况。

## 3. /v1/chat/completions 的实验结果

以下结果是在如下环境中运行得到的：

| 项目 | 配置 |
|---|---|
| 操作系统 | macOS 13.2.1（22D68），Apple Silicon（arm64） |
| Python 环境 | Python 3.14.6，使用 uv 0.13.13 管理依赖 |
| 服务端 | FastAPI 0.166.0、Starlette 1.10.0、Uvicorn 0.56.0 |
| 客户端 | HTTPX 0.29.0，通过 mock_engine/test_client.py 发起请求 |
| 网络拓扑 | 客户端和 Mock Engine 在同一台 Mac 上运行，通过 127.0.0.1:8002 建立 HTTP/1.1 SSE 流 |
| 分词 | Transformers 5.27.1，从本地 tokenizers/Qwen3-8B 加载 tokenizer 和 chat template |
| 代码 commit | 3dfc202f0a77172dee778ad141c188fd02a3c3c2 |

### 3.1 Usage 测试

basic single-token:
```
[single-token] request_id=single-token-0530853d648c48f8aaa8999bf4e8a603
timestamp: 574335127214250, ttft = 1030470042 ns, content=data: {"id":"single-token-0530853d648c48f8aaa8999bf4e8a603","object":"chat.completion.chunk","created":1797654825,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":null}
timestamp: 574335127335208, tpot = 120958 ns, content=data: {"id":"single-token-0530853d648c48f8aaa8999bf4e8a603","object":"chat.completion.chunk","created":1797654825,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 574335127407791, tpot = 72583 ns, content=data: {"id":"single-token-0530853d648c48f8aaa8999bf4e8a603","object":"chat.completion.chunk","created":1797654825,"model":"Qwen3-8B","choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":null}
timestamp: 574335127472916, tpot = 65125 ns, content=data: [DONE]
```
usage:
```
[usage] request_id=usage-9b89f5217a374dad98db4f5b5279bdad
timestamp: 574365691359375, ttft = 1021658625 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":null}
timestamp: 574365691493083, tpot = 133708 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 574365710665291, tpot = 19172208 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 574365729712041, tpot = 19046750 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
...
timestamp: 574366049910250, tpot = 20377334 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 574366069884125, tpot = 19973875 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 574366069922541, tpot = 38416 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":null}
timestamp: 574366069939333, tpot = 16792 ns, content=data: {"id":"usage-9b89f5217a374dad98db4f5b5279bdad","object":"chat.completion.chunk","created":1797654855,"model":"Qwen3-8B","choices":[],"usage":{"prompt_tokens":9,"completion_tokens":20,"total_tokens":29}}
timestamp: 574366069954708, tpot = 15375 ns, content=data: [DONE]
```
continuous-usage:
```
[continuous-usage] request_id=continuous-usage-c68c4fcb7500489d863b7605cfaab9cb
timestamp: 574454209252916, ttft = 1024514625 ns, content=data: {"id":"continuous-usage-c68c4fcb7500489d863b7605cfaab9cb","object":"chat.completion.chunk","created":1797654944,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 574454209341000, tpot = 88084 ns, content=data: {"id":"continuous-usage-c68c4fcb7500489d863b7605cfaab9cb","object":"chat.completion.chunk","created":1797654944,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 574454225912416, tpot = 16571416 ns, content=data: {"id":"continuous-usage-c68c4fcb7500489d863b7605cfaab9cb","object":"chat.completion.chunk","created":1797654944,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}
timestamp: 574454244807541, tpot = 18895125 ns, content=data: {"id":"continuous-usage-c68c4fcb7500489d863b7605cfaab9cb","object":"chat.completion.chunk","created":1797654944,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":3,"total_tokens":12}}
...
timestamp: 574454585410208, tpot = 20463250 ns, content=data: {"id":"continuous-usage-c68c4fcb7500489d863b7605cfaab9cb","object":"chat.completion.chunk","created":1797654944,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":20,"total_tokens":29}}
timestamp: 574454585485750, tpot = 75542 ns, content=data: {"id":"continuous-usage-c68c4fcb7500489d863b7605cfaab9cb","object":"chat.completion.chunk","created":1797654944,"model":"Qwen3-8B","choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":{"prompt_tokens":9,"completion_tokens":20,"total_tokens":29}}
timestamp: 574454585893000, tpot = 407250 ns, content=data: {"id":"continuous-usage-c68c4fcb7500489d863b7605cfaab9cb","object":"chat.completion.chunk","created":1797654944,"model":"Qwen3-8B","choices":[],"usage":{"prompt_tokens":9,"completion_tokens":20,"total_tokens":29}}
timestamp: 574454585964625, tpot = 71625 ns, content=data: [DONE]
```

### 3.2 客户端断开测试

客户端：
```bash
python test_client.py disconnect      
[disconnect] request_id=disconnect-226eb2996ffd46348350ce72c0855484
timestamp: 574554891079208, ttft = 1024453792 ns, content=data: {"id":"disconnect-226eb2996ffd46348350ce72c0855484","object":"chat.completion.chunk","created":1797655045,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 574554891140541, tpot = 61333 ns, content=data: {"id":"disconnect-226eb2996ffd46348350ce72c0855484","object":"chat.completion.chunk","created":1797655045,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 574554911379416, tpot = 20238875 ns, content=data: {"id":"disconnect-226eb2996ffd46348350ce72c0855484","object":"chat.completion.chunk","created":1797655045,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}
timestamp: 574554929582166, tpot = 18202750 ns, content=data: {"id":"disconnect-226eb2996ffd46348350ce72c0855484","object":"chat.completion.chunk","created":1797655045,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":3,"total_tokens":12}}
timestamp: 574554949985791, tpot = 20403625 ns, content=data: {"id":"disconnect-226eb2996ffd46348350ce72c0855484","object":"chat.completion.chunk","created":1797655045,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":4,"total_tokens":13}}
```

服务端日志：
```
INFO:     127.0.0.1:65170 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=disconnect-226eb2996ffd46348350ce72c0855484, Engine quit generating after 1.0609999999869615 seconds with 4 tokens generated.
```

### 3.3 慢客户端测试

慢客户端测试有一个坑：服务端和客户端的内核 TCP 缓冲区会先吸收大量 chunk。每个 chunk 只有约 200 字节，缓冲区能装下几千个，所以只是稍微读慢一点，根本看不到合并发生。

为了真正触发合并，可以试验下面两种方法：
1. 增加 max_tokens 数量，降低服务端 TPOT，同时客户端延长等待时间，使得缓冲区无法装下
2. 缩小 TCP 连接的缓冲区，可以用以下代码进行设置 `socket.SO_RCVBUF`
```python
transport = httpx.AsyncHTTPTransport(
    socket_options=[
        (socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024),
    ],
)

async with httpx.AsyncClient(transport=transport) as client:
    async with client.stream(
        "POST", url, headers=headers, json=body
    ) as response:
    ...
```

我们采用第一种方案，设置 max_tokens=50_000, TPOT=0.001s, read_delay=51s:

客户端输出节选：

| SSE 记录 | `delta.content` | 累计 `completion_tokens` |
| --- | --- | ---: |
| 合并前的最后一个内容块 | `你好` | 2,162 |
| 合并后的内容块 | `你好你好你好…`（截断展示） | 50,000 |
| 最终 usage | | 50,000 |
| `[DONE]` | | |

单个内容块的累计计数从 2,162 跳到 50,000，说明这一块合并了 **47,838 个模拟 token**。

服务端日志：
```
INFO:     127.0.0.1:49153 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=slow-reader-0515629d8bdc4156a9c24d12dec9ec6c, Engine quit generating after 50.9989999999525 seconds with 50000 tokens generated.
```

### 3.4 引擎抛出异常测试

客户端输出：
```
[engine-error] request_id=engine-error-543fc21593db4ac8a85346691f10abad
timestamp: 582338127116875, ttft = 1034778750 ns, content=data: {"id":"engine-error-543fc21593db4ac8a85346691f10abad","object":"chat.completion.chunk","created":1797662888,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 582338127204250, tpot = 87375 ns, content=data: {"id":"engine-error-543fc21593db4ac8a85346691f10abad","object":"chat.completion.chunk","created":1797662888,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 582338149339583, tpot = 22135333 ns, content=data: {"error":{"message":"ENGINE_ERROR","type":"server_error","param":null,"code":"engine_error"}}
timestamp: 582338149392583, tpot = 53000 ns, content=data: [DONE]
```

服务器日志：
```
INFO:     127.0.0.1:51637 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=engine-error-543fc21593db4ac8a85346691f10abad, Exception happened in engine: ENGINE_ERROR
Request_id=engine-error-543fc21593db4ac8a85346691f10abad, Engine quit generating after 1.0239999999757856 seconds with 1 tokens generated.
```

### 3.5 引擎崩溃测试

客户端输出：
```
[engine-crash] request_id=engine-crash-86c68a460b2d497092c460c9bb6bdbeb
time_to_error=1064.572 ms error=RemoteProtocolError: peer closed connection without sending complete message body (incomplete chunked read)
Traceback (most recent call last):
...
```

服务器日志：
```
INFO:     127.0.0.1:50776 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=engine-crash-86c68a460b2d497092c460c9bb6bdbeb, Exception happened in engine: ENGINE_CRASH
Request_id=engine-crash-86c68a460b2d497092c460c9bb6bdbeb, Engine quit generating after 1.0229999999992287 seconds with 1 tokens generated.
ERROR:    Exception in ASGI application
...
```

### 3.6 慢读后断开

测试断开时 generator(def generate_output) 停在 yield 处时的情况（ QueueStreamingResponse 里调用 aclose()，generator 收到的是 GeneratorExit）：


服务器输出：
```
INFO:     127.0.0.1:50974 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=slow-reader-ebb1533fd69b4fe1b723543fa4453a38, Engine generation cancelled.
Request_id=slow-reader-ebb1533fd69b4fe1b723543fa4453a38, Engine quit generating after 10.02099999999973 seconds with 9017 tokens generated.
```

## 4. 对 /metrics 进行测试

用 mock_engine/test_client.py 跑下面三个测试，每跑完一个都执行一次 curl /metrics

| 测试 | 预期的 /metrics 变化 |
|---|---|
| continuous-usage | length 计数加 1，生成 token 计数加 20，running 回到 0 |
| disconnect | abort 计数加 1，生成 token 计数约加 4，running 回到 0 |
| engine-error | error 计数加 1，running 回到 0 |

目前 Mock 只支持单一模型，不校验 model 字段。

### 4.1 continuous-usage

```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 20.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 9.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 1.0
```
符合预期

### 4.2 disconnect

```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 24.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 18.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 1.0
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
```
符合预期

### 4.3 engine-error

```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 25.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 27.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 1.0
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
vllm:request_success_total{engine="0",finished_reason="error",model_name="Qwen3-8B"} 1.0
```
符合预期

### 4.4 打开和关闭 ENGINE_ABORT_AFTER_DISCONNECT 后测试 disconnect

在启动 mock engine 时，可以通过设置 ENGINE_ABORT_AFTER_DISCONNECT 为 0 或 1 来设置 disconnect 后取消传播和不取消传播到 engine。

在测试时，先运行 basic case，再运行 disconnet case，下面是两种情况下的 /metrics 结果：

ENGINE_ABORT_AFTER_DISCONNECT=0
```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 20.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 9.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 1.0

# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 40.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 18.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 2.0
```

ENGINE_ABORT_AFTER_DISCONNECT=1
```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 20.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 9.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 1.0

# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 24.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 18.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 1.0
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
```