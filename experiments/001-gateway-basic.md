# 实验 001 · Gateway 流式转发与异常处理

使用仓库根目录下的 [test_client.py](../test_client.py) 对 Gateway 进行测试。

## 0. 实验环境

| 项目 | 配置 |
|---|---|
| 操作系统 | macOS 13.2.1（22D68），Apple Silicon（arm64） |
| Python 环境 | Python 3.14.6，使用 uv 0.13.13 管理依赖 |
| 服务端 | FastAPI 0.166.0、Starlette 1.10.0、Uvicorn 0.56.0 |
| 客户端 | HTTPX 0.29.0，通过 test_client.py 发起请求 |
| 代码 commit | 08940a9506f8c9b4dca75d13497d3d7716e68711 |

## 1. 启动 Gateway

从仓库根目录安装依赖并启动 Mock engine 和 Gateway服务：

```bash
uv sync
uv run python -m uvicorn mock_engine.mock_engine:app --port 8002 
uv run python -m uvicorn gateway.gateway:app --port 8003
```

## 2. 测试 `/v1/chat/completions`

使用 test_client.py 测试以下场景。

| 用例 | 通过标准 |
|---|---|
| basic、continuous-usage | 输出与直连 Mock 一致，Gateway 日志打印最终 usage |
| disconnect | Mock 的 /metrics 中 abort 加 1，running 回到 0 |
| 慢读后断开 | 同上，验证生成器暂停在 yield 时的断开处理路径 |
| engine-error | 错误事件原样透传，Gateway 日志将该请求标记为失败 |
| engine-crash | 客户端感知连接中断，且未收到 [DONE] |
| 关闭 Mock Engine | 连接失败，返回 502 |
| 使用 MOCK_TTFT_SECONDS=6 启动 Mock Engine，跑一下 basic | 输出与直连 Mock 一致，Gateway 日志打印最终 usage |

### 2.1 `basic` 与 `continuous-usage` 测试

basic

客户端输出：
```
[basic] request_id=basic-47129442516d43fe9cce286c0c83118a
timestamp: 31454925078666, ttft = 1115470583 ns, content=data: {"id":"basic-47129442516d43fe9cce286c0c83118a","object":"chat.completion.chunk","created":1797828048,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":null}
timestamp: 31454925412458, tpot = 333792 ns, content=data: {"id":"basic-47129442516d43fe9cce286c0c83118a","object":"chat.completion.chunk","created":1797828048,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 31454944648625, tpot = 19236167 ns, content=data: {"id":"basic-47129442516d43fe9cce286c0c83118a","object":"chat.completion.chunk","created":1797828048,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 31454963533000, tpot = 18884375 ns, content=data: {"id":"basic-47129442516d43fe9cce286c0c83118a","object":"chat.completion.chunk","created":1797828048,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
...
timestamp: 31455303664958, tpot = 401458 ns, content=data: {"id":"basic-47129442516d43fe9cce286c0c83118a","object":"chat.completion.chunk","created":1797828048,"model":"Qwen3-8B","choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":null}
timestamp: 31455303770416, tpot = 105458 ns, content=data: [DONE]
```

Gateway 输出：
```
INFO:     127.0.0.1:57179 - "POST /v1/chat/completions HTTP/1.1" 200 OK
```

continuous-usage

客户端输出：
```
[continuous-usage] request_id=continuous-usage-1b65b682e10e466a94bdb57bbddf1dec
timestamp: 31538164692541, ttft = 1016499458 ns, content=data: {"id":"continuous-usage-1b65b682e10e466a94bdb57bbddf1dec","object":"chat.completion.chunk","created":1797828132,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 31538164982458, tpot = 289917 ns, content=data: {"id":"continuous-usage-1b65b682e10e466a94bdb57bbddf1dec","object":"chat.completion.chunk","created":1797828132,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 31538183484916, tpot = 18502458 ns, content=data: {"id":"continuous-usage-1b65b682e10e466a94bdb57bbddf1dec","object":"chat.completion.chunk","created":1797828132,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}
...
timestamp: 31538544215166, tpot = 280583 ns, content=data: {"id":"continuous-usage-1b65b682e10e466a94bdb57bbddf1dec","object":"chat.completion.chunk","created":1797828132,"model":"Qwen3-8B","choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":{"prompt_tokens":9,"completion_tokens":20,"total_tokens":29}}
timestamp: 31538544478916, tpot = 263750 ns, content=data: {"id":"continuous-usage-1b65b682e10e466a94bdb57bbddf1dec","object":"chat.completion.chunk","created":1797828132,"model":"Qwen3-8B","choices":[],"usage":{"prompt_tokens":9,"completion_tokens":20,"total_tokens":29}}
timestamp: 31538544537500, tpot = 58584 ns, content=data: [DONE]
```

Gateway 输出：
```
INFO:     127.0.0.1:57209 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Token usage of continuous-usage-1b65b682e10e466a94bdb57bbddf1dec is prompt_tokens=9 completion_tokens=20 total_tokens=29
```

### 2.2 `disconnect` 测试

客户端输出：
```
[disconnect] request_id=disconnect-dd76ae73974b47fabaaffe55a250c684
timestamp: 31825399726750, ttft = 1029219042 ns, content=data: {"id":"disconnect-dd76ae73974b47fabaaffe55a250c684","object":"chat.completion.chunk","created":1797828419,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 31825400089750, tpot = 363000 ns, content=data: {"id":"disconnect-dd76ae73974b47fabaaffe55a250c684","object":"chat.completion.chunk","created":1797828419,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 31825418119625, tpot = 18029875 ns, content=data: {"id":"disconnect-dd76ae73974b47fabaaffe55a250c684","object":"chat.completion.chunk","created":1797828419,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":2,"total_tokens":11}}
timestamp: 31825438139208, tpot = 20019583 ns, content=data: {"id":"disconnect-dd76ae73974b47fabaaffe55a250c684","object":"chat.completion.chunk","created":1797828419,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":3,"total_tokens":12}}
timestamp: 31825457295166, tpot = 19155958 ns, content=data: {"id":"disconnect-dd76ae73974b47fabaaffe55a250c684","object":"chat.completion.chunk","created":1797828419,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":4,"total_tokens":13}}
```

Gateway 日志：
```
NFO:     127.0.0.1:57281 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Token usage of disconnect-dd76ae73974b47fabaaffe55a250c684 is prompt_tokens=9 completion_tokens=4 total_tokens=13
```

Mock Engine 日志：
```
INFO:     127.0.0.1:57282 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=disconnect-dd76ae73974b47fabaaffe55a250c684, Engine generation cancelled.
Request_id=disconnect-dd76ae73974b47fabaaffe55a250c684, Engine quit generating after 1.0619999999908032 seconds with 4 tokens generated.
```

Mock Engine Metrics：
```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 4.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 9.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
```

### 2.3 慢读后断开

Gateway 日志
```
INFO:     127.0.0.1:57834 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Token usage of slow-reader-a265bc4d0e194fdb8886b7c084305db3 is prompt_tokens=9 completion_tokens=1239 total_tokens=1248
```

Mock Engine 日志
```
INFO:     127.0.0.1:57835 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=slow-reader-a265bc4d0e194fdb8886b7c084305db3, Engine generation cancelled.
Request_id=slow-reader-a265bc4d0e194fdb8886b7c084305db3, Engine quit generating after 2.2410000000090804 seconds with 1241 tokens generated.
```

Mock Engine Metrics
```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 1241.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 9.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 1.0
```

### 2.4 engine-error 测试

客户端输出
```
[engine-error] request_id=engine-error-6f6c6b4c8eed4b49b0be7f42e59a8b02
timestamp: 33098586084541, ttft = 1026839583 ns, content=data: {"id":"engine-error-6f6c6b4c8eed4b49b0be7f42e59a8b02","object":"chat.completion.chunk","created":1797829692,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":0,"total_tokens":9}}
timestamp: 33098586410625, tpot = 326084 ns, content=data: {"id":"engine-error-6f6c6b4c8eed4b49b0be7f42e59a8b02","object":"chat.completion.chunk","created":1797829692,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":{"prompt_tokens":9,"completion_tokens":1,"total_tokens":10}}
timestamp: 33098605324875, tpot = 18914250 ns, content=data: {"error":{"message":"ENGINE_ERROR","type":"server_error","param":null,"code":"engine_error"}}
timestamp: 33098605351041, tpot = 26166 ns, content=data: [DONE]
```

Gateway 输出
```
NFO:     127.0.0.1:57703 - "POST /v1/chat/completions HTTP/1.1" 200 OK
request_id=engine-error-6f6c6b4c8eed4b49b0be7f42e59a8b02 failed with error response
Token usage of engine-error-6f6c6b4c8eed4b49b0be7f42e59a8b02 is prompt_tokens=9 completion_tokens=1 total_tokens=10
```

Mock Engine 输出
```
INFO:     127.0.0.1:57704 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=engine-error-6f6c6b4c8eed4b49b0be7f42e59a8b02, Exception happened in engine: ENGINE_ERROR
Request_id=engine-error-6f6c6b4c8eed4b49b0be7f42e59a8b02, Engine quit generating after 1.022000000011758 seconds with 1 tokens generated.
```

### 2.5 engine-crash 测试

客户端输出
```
(mini-mass) flora@bogon mini-mass % python test_client.py --url http://127.0.0.1:8003/v1/chat/completions engine-crash
[engine-crash] request_id=engine-crash-2034ca7f721a4a94b4041d0a416d535f
time_to_error=1078.792 ms error=RemoteProtocolError: peer closed connection without sending complete message body (incomplete chunked read)
Traceback (most recent call last):
...
```

Gateway 输出
```
IINFO:     127.0.0.1:57751 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Token usage of engine-crash-2034ca7f721a4a94b4041d0a416d535f is prompt_tokens=9 completion_tokens=1 total_tokens=10
ERROR:    Exception in ASGI application
Traceback (most recent call last):
...
httpx.RemoteProtocolError: peer closed connection without sending complete message body (incomplete chunked read)
```

Mock Engine 输出
```
INFO:     127.0.0.1:57752 - "POST /v1/chat/completions HTTP/1.1" 200 OK
Request_id=engine-crash-2034ca7f721a4a94b4041d0a416d535f, Exception happened in engine: ENGINE_CRASH
Request_id=engine-crash-2034ca7f721a4a94b4041d0a416d535f, Engine quit generating after 1.021999999997206 seconds with 1 tokens generated.
ERROR:    Exception in ASGI application
...
Exception: ENGINE_CRASH
```

### 2.6 关闭 Mock Engine 测试

客户端输出
```
[basic] request_id=basic-fb956ee7487042e9a401d8849bc46b71
timestamp: 51605139489333, ttft = 77187458 ns, content={"message":"Failed to connect to upstream engine","type":"server_error","param":null,"code":"upstream_connect_error"}
```

Gateway日志
```
request_id=basic-fb956ee7487042e9a401d8849bc46b71, upstream_connect_error=ConnectError('All connection attempts failed')
INFO:     127.0.0.1:61263 - "POST /v1/chat/completions HTTP/1.1" 502 Bad Gateway
```

### 2.7 使用 `MOCK_TTFT_SECONDS=6` 启动 Mock Engine

测试 basic，能够正常输出

客户端输出
```
[basic] request_id=basic-79579b0def384e62860cb96460a09847
timestamp: 53883957250083, ttft = 6027095458 ns, content=data: {"id":"basic-79579b0def384e62860cb96460a09847","object":"chat.completion.chunk","created":1797856866,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":null}
timestamp: 53883958098125, tpot = 848042 ns, content=data: {"id":"basic-79579b0def384e62860cb96460a09847","object":"chat.completion.chunk","created":1797856866,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 53883974568708, tpot = 16470583 ns, content=data: {"id":"basic-79579b0def384e62860cb96460a09847","object":"chat.completion.chunk","created":1797856866,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 53883994679583, tpot = 20110875 ns, content=data: {"id":"basic-79579b0def384e62860cb96460a09847","object":"chat.completion.chunk","created":1797856866,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 53884334159916, tpot = 19308750 ns, content=data: {"id":"basic-79579b0def384e62860cb96460a09847","object":"chat.completion.chunk","created":1797856866,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 53884334176666, tpot = 16750 ns, content=data: {"id":"basic-79579b0def384e62860cb96460a09847","object":"chat.completion.chunk","created":1797856866,"model":"Qwen3-8B","choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":null}
timestamp: 53884334186250, tpot = 9584 ns, content=data: [DONE]
```

也实验过如果在参数中加入 "temperature":0.1，能够透传到 Mock Engine
