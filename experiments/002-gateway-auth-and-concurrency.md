# 实验 002 · Gateway 鉴权与并发限制

给网关增加鉴权和并发限制的功能并测试。

## 0. 实验环境

| 项目 | 配置 |
|---|---|
| 操作系统 | macOS 13.2.1（22D68），Apple Silicon（arm64） |
| Python 环境 | Python 3.14.6，使用 uv 0.13.13 管理依赖 |
| 服务端 | FastAPI 0.166.0、Starlette 1.10.0、Uvicorn 0.56.0 |
| 客户端 | HTTPX 0.29.0，通过 test_client.py / test_multi_client.py 发起请求 |
| 代码 commit | 2e3141947e3e8f21a3a63c659a516bb21dd87b24 |

## 1. 启动服务

从仓库根目录安装依赖并启动 Mock engine 和 Gateway服务：

```bash
uv sync
uv run python -m uvicorn mock_engine.mock_engine:app --port 8002 
uv run python -m uvicorn gateway.gateway:app --port 8003
```

## 2. 测试 API Key 鉴权

| 用例 | 预期结果 |
|---|---|
| 请求不带 Authorization | HTTP 401，错误码 `missing_api_key` |
| 请求携带格式正确但未注册的随机密钥 | HTTP 401，错误码 `invalid_api_key` |
| 请求携带已注册的密钥 | HTTP 200，返回 `text/event-stream`，收到非空 `delta.content` 和 `[DONE]`，无 SSE 错误事件 |

使用 [test_client.py](../test_client.py) 测试 `basic`, `missing-api-key` 以及 `invalid-api-key` 用例测试，符合上述预期结果。

## 3. 测试并发限制

| 用例 | 预期结果 |
|---|---|
| 并发上限设为 2， 同时发 3 个请求 | 第 3 个请求立即收到 503 |
| 把所有异常用例跑一遍（断开、慢读后断开、引擎出错、引擎出错、引擎崩溃、Mock停掉）后 | 网关的在途请求数回到 0 |

使用 [test_multi_client.py](../test_multi_client.py) 测试 3 个请求并发的情况，符合预期：

客户端输出：
```
[basic] request_id=basic-a8243802f4964d53aa537fefe1965440
[basic] request_id=basic-7636bf9319e946909a11b20820cb8d82
[basic] request_id=basic-77d7b700a25948ad90e84733feb26c00
[basic] request_id=basic-77d7b700a25948ad90e84733feb26c00, HTTP 503
timestamp: 136277296604791, ttft = 12018000 ns, content={"error":{"message":"Gateway is overloaded. Please retry later.","type":"server_error","param":null,"code":"service_unavailable"}}
[basic] request_id=basic-a8243802f4964d53aa537fefe1965440, HTTP 200
[basic] request_id=basic-7636bf9319e946909a11b20820cb8d82, HTTP 200
timestamp: 136278308277833, ttft = 1045033875 ns, content=data: {"id":"basic-a8243802f4964d53aa537fefe1965440","object":"chat.completion.chunk","created":1798030654,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":null}
...
```

把所有异常用例跑一遍（断开、慢读后断开、引擎出错、引擎崩溃、Mock停掉）后，观测 `/metrics `，发现网关的在途请求数为 0。

metrics 输出
```
# HELP gateway:num_requests_running Number of requests running
# TYPE gateway:num_requests_running gauge
```
