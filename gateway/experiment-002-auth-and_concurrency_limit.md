# 实验 002 鉴权与并发限制

## API Key 鉴权

在两个终端分别启动 Mock Engine 和 Gateway。

```bash
uv run python -m uvicorn mock_engine.mock_engine:app --port 8002
uv run python -m uvicorn gateway.gateway:app --port 8003
```

| 请求 | 预期结果 |
|---|---|
| 不带 Authorization | HTTP 401，错误码 `missing_api_key` |
| 携带格式正确但未注册的随机密钥 | HTTP 401，错误码 `invalid_api_key` |
| 携带已注册的密钥 | HTTP 200，返回 `text/event-stream`，收到非空 `delta.content` 和 `[DONE]`，无 SSE 错误事件 |

