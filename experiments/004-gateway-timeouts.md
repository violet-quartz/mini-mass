# 实验 004 · Gateway 流式请求超时

实验环境：

| 项目 | 配置 |
|---|---|
| 操作系统 | macOS 13.2.1（22D68），Apple Silicon（arm64） |
| Python 环境 | Python 3.14.6，使用 uv 0.13.13 管理依赖 |
| 服务端 | FastAPI 0.166.0、Starlette 1.10.0、Uvicorn 0.56.0 |
| 客户端 | HTTPX 0.29.0，通过 test_client.py 发起请求 |
| 代码 commit | 86a07895286f75f0e80f40bd2fa08a63ad0d59da |

## 1. 计时规则

| 环境变量 | 默认值（秒） | 计时范围 |
|---|---:|---|
| `TTFT_TIMEOUT_SECONDS` | 30 | 从调用上游到收到第一条有效输出，包含等待响应头的时间 |
| `INTER_TOKEN_TIMEOUT_SECONDS` | 5 | 两条有效输出之间的等待时间，收到有效输出后重新计时 |
| `TOTAL_TIMEOUT_SECONDS` | 300 | 从 Gateway 收到请求到响应结束，包括读取请求体、分词、等待上游和下游背压 |

前两项不计向下游发送 SSE 时暂停的时间。非空的 `delta.content`、`delta.reasoning_content` 或 `delta.tool_calls` 视为有效输出。仅包含角色的事件、心跳和 usage 不刷新计时。一次 SSE 输出可以包含多个模型 token。收到 `[DONE]` 后停止首输出和输出间隔计时。

配置使用正数秒，支持小数，修改后重启 Gateway。连接池、建连和写入仍受 HTTPX 各自的超时约束。

响应头发送之前超时返回 HTTP 504 和 JSON 错误。已经开始 SSE 时保持 HTTP 200，关闭上游响应，发送带对应 `error.code` 的 SSE 错误，正常结束 HTTP 响应，不补发 `[DONE]`。如果下游阻塞，总超时后最多再尝试发送 1 秒，无法保证客户端收到错误事件。

## 2. 自动化验证

```bash
uv run python -m unittest discover -s tests -p test_gateway_timeout.py -v
```

使用模拟上游和进程内 ASGI 调用，覆盖响应头前后的超时、半条 SSE、慢读、配额结算和资源释放。

## 3. 本地验证

使用已配置鉴权和配额的 Gateway，在仓库根目录启动服务。确保测试客户端的 API Key 有效。

```bash
TTFT_TIMEOUT_SECONDS=2 INTER_TOKEN_TIMEOUT_SECONDS=1 TOTAL_TIMEOUT_SECONDS=5 \
  uv run python -m uvicorn gateway.gateway:app --port 8003
```

另开终端，每次选用下表中的一组值重启 Mock Engine。以下命令对应首输出超时。

```bash
MOCK_TTFT_SECONDS=3 MOCK_TPOT_SECONDS=0.02 \
  uv run python -m uvicorn mock_engine.mock_engine:app --port 8002
```

在第三个终端执行 `uv run python test_client.py continuous-usage`，该用例请求 20 个 token。

| MOCK_TTFT_SECONDS | MOCK_TPOT_SECONDS | 预期 request_status | 预期响应 |
|---:|---:|---|---|
| 0.2 | 0.02 | success | 有 Final Usage 和 `[DONE]` |
| 3 | 0.02 | ttft_timeout | 无有效输出，收到超时错误 |
| 0.2 | 2 | inter_token_timeout | 首次输出后收到超时错误 |
| 0.2 | 0.4 | total_timeout | 持续输出，约 5 秒时收到超时错误 |

### 3.1 MOCK_TTFT_SECONDS=0.2, MOCK_TPOT_SECONDS=0.02

正常结束，符合预期。

存储的 request status：

```
{
  "request_id": "4a583dc6a666459380d1d15d987fbc13",
  "client_request_id": "continuous-usage-484756aad5fd415f9464afd8a82548a8",
  "tenant_id": "tenant_02",
  "model": "Qwen3-8B",
  "http_status": 200,
  "error_code": null,
  "request_status": "success",
  "usage_status": "FINAL",
  "prompt_tokens": 9,
  "completion_tokens": 20,
  "reserved_tokens": 29,
  "settlement_status": "unchanged",
  "settlement_tokens": 0,
  "start_at": 1798357343065,
  "first_output_time": 1798357343308,
  "ended_at": 1798357343688
}
```

### 3.2 MOCK_TTFT_SECONDS=3, MOCK_TPOT_SECONDS=0.02

无有效输出，收到超时错误。

客户端输出：
```
[continuous-usage] client_request_id=continuous-usage-c771bc20e3b14b4c9a08d1110a01bd2e
[continuous-usage] request_id=7a70e3fd1baa440db03e607f710201f4
timestamp: 341095395403000, ttft = 2022517625 ns, content=data: {"error": {"type": "server_error", "code": "ttft_timeout", "param": null, "message": "Timed out waiting for the first output token."}}
```

Gateway 日志：
```
INFO:     127.0.0.1:62344 - "POST /v1/chat/completions HTTP/1.1" 200 OK
request_id=7a70e3fd1baa440db03e607f710201f4, request_status=ttft_timeout, error_code=ttft_timeout, usage_status=UNKNOWN, parse_error_cnt=0, prompt_tokens=None, completion_tokens=None
```

存储的 request status:
```
{
  "request_id": "7a70e3fd1baa440db03e607f710201f4",
  "client_request_id": "continuous-usage-c771bc20e3b14b4c9a08d1110a01bd2e",
  "tenant_id": "tenant_02",
  "model": "Qwen3-8B",
  "http_status": 200,
  "error_code": "ttft_timeout",
  "request_status": "ttft_timeout",
  "usage_status": "UNKNOWN",
  "prompt_tokens": null,
  "completion_tokens": null,
  "reserved_tokens": 29,
  "settlement_status": "reserved",
  "settlement_tokens": null,
  "start_at": 1798357670165,
  "first_output_time": null,
  "ended_at": 1798357672170
}
```

/metrics:
```
gateway:num_requests_running 0.0
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
```

### 3.3 MOCK_TTFT_SECONDS=0.2, MOCK_TPOT_SECONDS=2

首次输出后，收到超时错误。

客户端输出：
```
[continuous-usage] client_request_id=continuous-usage-bacd79100a8649398106e858b146ae93
[continuous-usage] request_id=3b116335c6ca4928b6e078f023878699
timestamp: 341563890448666, ttft = 264279333 ns, content=data: {"id":"3b116335c6ca4928b6e078f023878699","object":"chat.completion.chunk","created":1798358140,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 341563890567500, tpot = 118834 ns, content=data: {"id":"3b116335c6ca4928b6e078f023878699","object":"chat.completion.chunk","created":1798358140,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 341564893657791, tpot = 1003090291 ns, content=data: {"error": {"type": "server_error", "code": "inter_token_timeout", "param": null, "message": "Timed out waiting for the next output token."}}
```

Gateway 日志：
```
INFO:     127.0.0.1:62472 - "POST /v1/chat/completions HTTP/1.1" 200 OK
request_id=3b116335c6ca4928b6e078f023878699, request_status=inter_token_timeout, error_code=inter_token_timeout, usage_status=PARTIAL, parse_error_cnt=0, prompt_tokens=9, completion_tokens=1
```

存储的 request status：
```
{
  "request_id": "3b116335c6ca4928b6e078f023878699",
  "client_request_id": "continuous-usage-bacd79100a8649398106e858b146ae93",
  "tenant_id": "tenant_02",
  "model": "Qwen3-8B",
  "http_status": 200,
  "error_code": "inter_token_timeout",
  "request_status": "inter_token_timeout",
  "usage_status": "PARTIAL",
  "prompt_tokens": 9,
  "completion_tokens": 1,
  "reserved_tokens": 29,
  "settlement_status": "reserved",
  "settlement_tokens": null,
  "start_at": 1798358140433,
  "first_output_time": 1798358140662,
  "ended_at": 1798358141666
}
```

/metrics:
```
gateway:num_requests_running 0.0
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
```

### 3.4 MOCK_TTFT_SECONDS=0.2, MOCK_TPOT_SECONDS=0.4

持续输出，约 5 秒时收到超时错误。

客户端输出：
```
[continuous-usage] client_request_id=continuous-usage-48f74e1b4c2640119fe4a3ccaba8115a
[continuous-usage] request_id=b02a73a23474476fb52c693ac40a0f9e
timestamp: 342201808238583, ttft = 230528042 ns, content=data: {"id":"b02a73a23474476fb52c693ac40a0f9e","object":"chat.completion.chunk","created":1798358778,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 342201808359208, tpot = 120625 ns, content=data: {"id":"b02a73a23474476fb52c693ac40a0f9e","object":"chat.completion.chunk","created":1798358778,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 342202208618791, tpot = 400259583 ns, content=data: {"id":"b02a73a23474476fb52c693ac40a0f9e","object":"chat.completion.chunk","created":1798358778,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}
...
timestamp: 342205808728708, tpot = 400005875 ns, content=data: {"id":"b02a73a23474476fb52c693ac40a0f9e","object":"chat.completion.chunk","created":1798358778,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":11,"total_tokens":20}}
timestamp: 342206207674458, tpot = 398945750 ns, content=data: {"id":"b02a73a23474476fb52c693ac40a0f9e","object":"chat.completion.chunk","created":1798358778,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":12,"total_tokens":21}}
timestamp: 342206602929250, tpot = 395254792 ns, content=data: {"error": {"type": "server_error", "code": "total_timeout", "param": null, "message": "Request exceeded the total time limit."}}
```

Gateway 日志：
```
INFO:     127.0.0.1:62618 - "POST /v1/chat/completions HTTP/1.1" 200 OK
request_id=b02a73a23474476fb52c693ac40a0f9e, request_status=total_timeout, error_code=total_timeout, usage_status=PARTIAL, parse_error_cnt=0, prompt_tokens=9, completion_tokens=12
```

存储的 request status：
```
{
  "request_id": "b02a73a23474476fb52c693ac40a0f9e",
  "client_request_id": "continuous-usage-48f74e1b4c2640119fe4a3ccaba8115a",
  "tenant_id": "tenant_02",
  "model": "Qwen3-8B",
  "http_status": 200,
  "error_code": "total_timeout",
  "request_status": "total_timeout",
  "usage_status": "PARTIAL",
  "prompt_tokens": 9,
  "completion_tokens": 12,
  "reserved_tokens": 29,
  "settlement_status": "reserved",
  "settlement_tokens": null,
  "start_at": 1798358778366,
  "first_output_time": 1798358778577,
  "ended_at": 1798358783371
}
```

/metrics:
```
gateway:num_requests_running 0.0
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
```

## 4. SSE 事件与排空上限

| 环境变量 | 默认值 | 达到限制时的行为 |
|---|---:|---|
| `MAX_SSE_EVENT_BYTES` | 262144 字节 | 单条事件含分隔符可恰好等于上限。若仍未找到分隔符，关闭上游并发送 `sse_event_too_large` |
| `DRAIN_TIMEOUT_SECONDS` | 1 秒 | 结束整个排空阶段，增加 `gateway:upstream_drain_timeout_total` |
| `MAX_DRAIN_BYTES` | 65536 字节 | 从 `[DONE]` 末尾开始累计，达到预算后不再请求下一块数据 |

排空依然服从总超时。已交付 `[DONE]` 后，排空超时或连接异常不追加错误事件，保留引擎结果与结算。字节预算按 HTTPX 返回的数据块检查，最后一块可能跨过阈值。

运行 `uv run python -m unittest discover -s tests -p test_sse_parser.py -v` 检查分隔符拆分、批量事件和缓冲上限。第 2 节的测试同时覆盖排空期限、字节预算与上游异常。
