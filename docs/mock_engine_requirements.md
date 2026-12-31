# Mini LLM Gateway — Mock Engine Requirements

## 1. 目的

为 Gateway 提供可控、可观测、可重复的模拟推理后端， 无需 GPU 或真实模型。

## 2. 支持功能

- 可配置 TTFT、TPOT、输出长度
- 通过 `ENGINE_START_SECONDS` 配置启动延迟。HTTP 服务开始监听后，模拟引擎就绪前 `/health` 返回 503。
- 可配置最大运行数
- 延迟随并发变化，用 T(b) 让 TPOT 随 running 数增大而变长
```math
T(b) \approx \frac{W + b \cdot s \cdot \text{kv\_per\_token}}{BW}
```
T(b) 是 decode 阶段的单步耗时，在 memory bound 的情况下上述公式成立，其中 W 为模型权重（去掉 embedding 参数）数据量，b 为 batch size，s 为 seq_len，$`s\cdot\text{kv\_per\_token}`$ 为每个请求的 KV Cache 读取量，BW 为显存带宽。

- 生成任务和 HTTP 发送解耦（真实的 vLLM 就是如此，不管客户端读多快都会继续生成）
- 返回 Final Usage 和 Continuous Usage
- 断开连接后停止生成，再加一个“不传播取消”的对照开关
- 3 到 4 种故障：开始前就报错、中途截断、生成卡住、缺少 Final Usage
- 聚合指标：running、waiting、generation tokens 和 aborted 计数，指标名和 vLLM 保持一致


## 3. 接口

| Interface | Requirement |
|---|---|
| POST /v1/chat/completions | 接收 Gateway 使用的模型、messages、输出上限、stream 和 stream_options；返回 OpenAI-compatible SSE |
| GET /health | 就绪返回 200，启动中或不健康时返回 503。两种响应体均为空，探测方只检查状态码。 |
| GET /metrics | 暴露模拟 Engine 的聚合指标 |

## 4. 其他
1. 配置如何传入？
全局参数（启动延迟、并发容量等）用环境变量；单个请求的参数（输出长度、注入哪种故障等）用请求头。

2. Mock 如何得知客户端已经断开？
- 客户端正常关闭连接：uvicorn 能感知到，并生成 http.disconnect
- 网络突然断开，没有发出 FIN：服务端什么都感知不到。只有写入失败，或者 TCP keepalive 和超时机制触发时，才会发现连接已断。

检测到断开后，HTTP Server 会通知引擎停掉生成任务。
