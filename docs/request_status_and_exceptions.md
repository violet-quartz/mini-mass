# 网关请求状态与异常处理

排查流式请求时，先看 `request_status` 和 `error_code`，再看 `http_status`。网关可能已经发送 HTTP 200，随后才收到引擎错误事件。这时记录为 `http_status=200`、`request_status=engine_error`，错误码取自事件的 `error.code`。

## 1. 第一次确定的结果生效

[RequestRecord.finish()](../gateway/request_record.py) 是写入最终状态和错误码的统一入口。请求开始时两个字段都为空。首次调用返回 `True`，后续调用返回 `False`，并保留原来的两个字段。成功时错误码为空，失败且未指定错误码时默认使用状态名。

假设引擎先报错，随后一直没有关闭连接，最终触发总超时。

```python
record.finish("engine_error", "model_failed")  # True，记录引擎错误
record.finish("total_timeout")                 # False，保留原始错误
```

网关已经透传了引擎错误，因此总超时只结束响应，不再补发超时事件。即使引擎在报错后发来 `[DONE]`，后续的 `finish("success")` 也不会覆盖错误。

**只有确定结果时才调用 `finish()`。** 流式生成器收到取消时，还无法判断是总超时、客户端断开还是外部任务取消。此时让取消继续传播，由掌握原因的外层判定。调用 `finish()` 只更新记录，发送响应、关闭连接和写入 SQLite 各有独立的执行路径。

## 2. 各层如何分工

| 处理位置 | 判定依据与职责 | 可能写入的状态 |
|---|---|---|
| `proxy()` 及其响应辅助函数 | 校验请求、鉴权、申请并发名额和配额 | `invalid_request`、`auth_failed`、`concurrency_limited`、`rate_limited`、`quota_not_configured` |
| `proxy()` 等待上游响应头 | 首 token 期限到达、HTTPX 请求失败、上游返回 4xx 或 5xx | `ttft_timeout`、`upstream_error` |
| `RequestRecord.observe()` | 识别 SSE 中的引擎错误事件，提取错误码，原始事件继续透传 | `engine_error` |
| `stream_upstream()` | 判断流式读取超时、事件超限、HTTPX 断流，以及成功转发 `[DONE]` | `ttft_timeout`、`inter_token_timeout`、`upstream_error`、`success` |
| `RequestLifecycleMiddleware` | 观察 ASGI 收发、总超时和未处理异常，兜底判定并在请求结束时写入记录 | `client_disconnect`、`total_timeout`、`cancelled`、`internal_error`、`success` |

Middleware 收到 `http.disconnect`、下游发送抛出 `OSError` 或捕获到 `ClientDisconnect` 时记录客户端断开。总超时由自己的取消作用域识别。传播到外层的 `CancelledError` 记为 `cancelled`，其他未分类异常记为 `internal_error`，捕获后继续抛出。

如果 ASGI 应用正常返回且还没有确定结果，Middleware 根据最后一个响应体是否发送完成来兜底。已完成记为 `success`，未完成记为 `cancelled`。因此当前实现中，上游正常结束 HTTP 响应但缺少 `[DONE]` 时，也可能记为成功。

## 3. 异常发生后，客户端会看到什么

| 发生时机 | 网关行为 |
|---|---|
| 响应头发送前 | 可以选择 HTTP 状态码。连接上游失败返回 502，连接池等待超时返回 503，等待上游超时返回 504。上游已返回的 4xx 或 5xx 透传状态码和响应体。 |
| SSE 已开始，首 token 或 token 间超时、单个事件超限 | 主动关闭上游。若本次 `finish()` 返回 `True`，发送一个 SSE 错误事件后结束，不补发 `[DONE]`。 |
| SSE 已开始，总超时 | Middleware 在最多 1 秒内尝试完成下游响应。仅在本次首次确定超时且解析器未见 `[DONE]` 时补发错误事件。 |
| SSE 读取抛出 HTTPX 异常 | 记录 `upstream_error`，抛出 `UpstreamStreamError`，让客户端感知异常断流。 |
| 已成功转发 `[DONE]` | 在限时排空上游之前调用 `finish("success")`。排空期间触发总超时也保留已确定的结果。 |

## 4. 谁负责关闭上游

[proxy()](../gateway/gateway.py) 拿到上游响应后立即向请求级 `AsyncExitStack` 注册 `close_upstream(response)`。即使客户端在发送响应头时断开，流式生成器一次都没执行，退出请求作用域时也会关闭上游响应。

[QueueStreamingResponse](../streaming_response.py) 负责关闭下游响应体迭代器，覆盖生成器停在 `yield` 时发送失败的情况。`stream_upstream()` 无需再用通用的 `finally` 重复关闭 HTTPX 响应。流式读取超时和事件超限仍需提前关闭上游，避免慢客户端阻塞错误事件发送时继续占用上游连接。

相关回归测试见 [请求记录与断开处理](../tests/test_request_record.py) 和 [网关超时](../tests/test_gateway_timeout.py)。
