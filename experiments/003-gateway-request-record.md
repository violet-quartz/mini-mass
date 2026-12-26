# 实验 003 · Gateway 将请求状态存入 SQLite

验证每一条 Gateway 请求都存入了 SQLite。

## 0. 实验环境

| 项目 | 配置 |
|---|---|
| 操作系统 | macOS 13.2.1（22D68），Apple Silicon（arm64） |
| Python 环境 | Python 3.14.6，使用 uv 0.13.13 管理依赖 |
| 服务端 | FastAPI 0.166.0、Starlette 1.10.0、Uvicorn 0.56.0 |
| 客户端 | HTTPX 0.29.0，通过 test_multi_client.py 发起请求 |
| 代码 commit | ae9ba3de833869eedc1dd8f23417396fa634c927 |

## 1. 启动服务

从仓库根目录安装依赖并启动 Mock engine 和 Gateway服务：

```bash
uv sync
uv run python -m uvicorn mock_engine.mock_engine:app --port 8002 
uv run python -m uvicorn gateway.gateway:app --port 8003
```

## 2. 实验

用 test_multi_client.py 发 N 个并发请求，其中让一部分中途断开。然后检查：

1. 数据库里正好有 N 条记录；
2. 各种状态的数量和预期的一致；

```
python test_multi_client.py -n 10 -m 3 # 发送 10 个并发请求，让其中 3 个请求中途断开
```

数据库中有 10 条记录，状态与预期的一致，7 条 success，3 条 disconnect

一条中途断开的请求的记录：
```
{
  "request_id": "f329408d25034cc7bd2693816f16ec30",
  "client_request_id": "disconnect-c9baec62dddd4476a46aa26e5aa779f2",
  "tenant_id": "tenant_02",
  "model": "Qwen3-8B",
  "http_status": 200,
  "error_code": "client_disconnect",
  "request_status": "client_disconnect",
  "usage_status": "PARTIAL",
  "prompt_tokens": 9,
  "completion_tokens": 4,
  "reserved_tokens": 29,
  "settlement_status": "reserved",
  "settlement_tokens": null,
  "start_at": 1798273548742,
  "first_output_time": 1798273549874,
  "ended_at": 1798273549931
}
```

一条正常请求的记录：
```
{
  "request_id": "7de8deae73c24d0db762099d7d96fbfe",
  "client_request_id": "continuous-usage-85c83d3ff3c947099a4cfc5490c81e20",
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
  "start_at": 1798273548768,
  "first_output_time": 1798273549876,
  "ended_at": 1798273550259
}
```

引擎的 metrics：
```
# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen3-8B"} 0.0
# HELP vllm:generation_tokens_total Number of generation tokens processed.
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{engine="0",model_name="Qwen3-8B"} 152.0
# HELP vllm:prompt_tokens_total Number of prompt tokens.
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen3-8B"} 90.0
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{engine="0",finished_reason="abort",model_name="Qwen3-8B"} 3.0
vllm:request_success_total{engine="0",finished_reason="length",model_name="Qwen3-8B"} 7.0
```

状态为 FINAL 的请求的 completion_tokens 总和为 140，vllm:generation_tokens_total 为 152， 多出的 12 是为客户端断开的请求
生成的 token 数量，在这个实验中刚好和断开请求的 completion_tokens 数量相等，但这个相等并不总是成立的。

对于没有设置 `stream_options": {"include_usage": True, "continuous_usage_stats": True}` 的请求，也测试了一下，数据库中的记录为：

```
{
  "request_id": "90478f716dc14092b58f9f5441bdb0b0",
  "client_request_id": "basic-aede016e139c45948e71af14384f3bfb",
  "tenant_id": "tenant_02",
  "model": "Qwen3-8B",
  "http_status": 200,
  "error_code": null,
  "request_status": "success",
  "usage_status": "UNKNOWN",
  "prompt_tokens": null,
  "completion_tokens": null,
  "reserved_tokens": 29,
  "settlement_status": "reserved",
  "settlement_tokens": null,
  "start_at": 1798269860024,
  "first_output_time": 1798269861169,
  "ended_at": 1798269861550
}
```

由于没有 usage 信息返回，所以 prompt_tokens 和 completion_tokens 为 null 代表未知，TPM 按预留量扣除，不返还，符合当前的设计。
