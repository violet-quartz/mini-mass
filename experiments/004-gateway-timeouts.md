# 实验 004 · Gateway 流式请求超时

## 1. 计时规则

| 环境变量 | 默认值（秒） | 计时范围 |
|---|---:|---|
| `TTFT_TIMEOUT_SECONDS` | 30 | 从调用上游到收到第一条有效输出，包含等待响应头的时间 |
| `INTER_TOKEN_TIMEOUT_SECONDS` | 5 | 两条有效输出之间的等待时间，收到有效输出后重新计时 |
| `TOTAL_TIMEOUT_SECONDS` | 300 | 从 Gateway 收到请求到响应结束，包括读取请求体、分词、等待上游和下游背压 |

前两项不计向下游发送 SSE 时暂停的时间。非空的 `delta.content`、`delta.reasoning_content` 或 `delta.tool_calls` 视为有效输出。仅包含角色的事件、心跳和 usage 不刷新计时。一次 SSE 输出可以包含多个模型 token。收到 `[DONE]` 后停止首输出和输出间隔计时。

配置使用正数秒，支持小数，修改后重启 Gateway。连接池、建连和写入仍受 HTTPX 各自的超时约束。

## 2. 本地验证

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

响应头发送之前超时返回 HTTP 504 和 JSON 错误。已经开始 SSE 时保持 HTTP 200，关闭上游响应，发送带对应 `error.code` 的 SSE 错误，正常结束 HTTP 响应，不补发 `[DONE]`。如果下游阻塞，总超时后最多再尝试发送 1 秒，无法保证客户端收到错误事件。

用 Gateway 日志中的网关 ID 执行 `uv run python scripts/get_record.py <request_id>`，核对状态、用量和结算。已接受但没有最终用量的请求保留预扣。查看 8003 的 `/metrics` 确认并发名额归还，默认启用断连取消时查看 8002 的 `/metrics` 确认未完成的推理已停止。

## 3. 自动化验证

```bash
uv run python -m unittest discover -s tests -p test_gateway_timeout.py -v
```

使用模拟上游和进程内 ASGI 调用，覆盖响应头前后的超时、半条 SSE、慢读、配额结算和资源释放。

## 4. SSE 事件与排空上限

| 环境变量 | 默认值 | 达到限制时的行为 |
|---|---:|---|
| `MAX_SSE_EVENT_BYTES` | 262144 字节 | 单条事件含分隔符可恰好等于上限。若仍未找到分隔符，关闭上游并发送 `sse_event_too_large` |
| `DRAIN_TIMEOUT_SECONDS` | 1 秒 | 结束整个排空阶段，增加 `gateway:upstream_drain_timeout_total` |
| `MAX_DRAIN_BYTES` | 65536 字节 | 从 `[DONE]` 末尾开始累计，达到预算后不再请求下一块数据 |

排空依然服从总超时。已交付 `[DONE]` 后，排空超时或连接异常不追加错误事件，保留引擎结果与结算。字节预算按 HTTPX 返回的数据块检查，最后一块可能跨过阈值。

运行 `uv run python -m unittest discover -s tests -p test_sse_parser.py -v` 检查分隔符拆分、批量事件和缓冲上限。第 3 节的测试同时覆盖排空期限、字节预算与上游异常。
