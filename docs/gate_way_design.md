# Mini LLM Gateway — Design Document

详细设计见 [网关请求状态与异常处理](request_status_and_exceptions.md)。

## 1. 目标

**目标**：实现轻量的 OpenAI-compatible LLM Gateway，支持低延迟 SSE 流式代理、API Key 鉴权、多租户 RPM/TPM 限流、请求取消传播、Token 计量及连接资源管理；

**范围**：Python + FastAPI + asyncio + HTTPX + SQLite；单 Worker、单 vLLM Backend、HTTP/1.1；先支持单模型、文本 Chat Completion、单输出序列（n=1）。

**非目标**：多副本一致性、动态路由、完整生产级计费/支付、跨重启额度恢复、严格滚动 60 秒 TPM 保证、完整 OpenAI API 覆盖。工具调用、多模态、多输出序列及 HTTP/2 暂不纳入基础验收。


## 2. 架构

![整体架构](infra.svg)


## 3. 请求链路

```text
Client 
  │ POST /v1/chat/completions (stream=true)
Authentication
  |
Concurrency Limiter
  |
RPM/TPM Rate Limiting - Reservation
  ｜
Read
  ｜
SSE Parser -> Usage State
  ｜
Writer -> Client
  | 
Settlement
  |
Usage Store (SQLite) / Metrics / Logs
```

## 4. 接口清单

| Interface | Purpose |
|---|---|
| POST /v1/chat/completions | Bearer API Key、模型与消息校验、流式推理代理 |
| GET /health | Gateway 进程健康检查，不承诺后端可用 |
| GET /metrics | Gateway 聚合监控指标 |
| Upstream POST /v1/chat/completions | vLLM 或 Mock Engine 推理接口 |
| Upstream GET /metrics | Engine 聚合观测与受控对账 |

API Key 到 tenant_id 的映射及配额通过配置提供；不记录明文密钥。

网关为每次请求生成独立的 UUID（`request_id`），通过 `X-Request-ID` 转发到上游并返回给客户端。SQLite 使用 `request_id` 作为主键，同一条记录重复写入时保留第一次写入的内容。

客户端传入的 `X-Request-ID` 单独存为 `client_request_id`，仅用于关联查询，允许重复。仅接受单个符合 `[A-Za-z0-9._:-]{1,128}` 的值，缺失、重复传头或格式不合法时存为 NULL。客户端重试会产生新的网关请求记录。

## 5. 5 个设计问题

1. 流式代理怎么做到不缓冲？ 网关从上游收到一个 token，多快能转发给客户端？中间哪些环节可能会攒批？

网关按 SSE 事件转发。若一个事件跨越多个 chunk，网关会暂存已收到的字节，直到读到事件结尾的空行，再立即转发该事件的原始字节，不重新编码。

HTTP chunk 的边界与 SSE 事件的边界可能不同。按完整事件转发，可以避免上游在事件传到一半时超时，导致网关补发的错误事件与已转发的半截数据拼在一起，客户端无法解析。网关也能在转发前识别有效输出、用量和引擎错误，及时更新超时计时器和请求记录。

代价是跨 chunk 的事件要等到最后一段到达才能开始转发。但 SSE 客户端本身也需要收到空行才能分发事件。网关按事件立即转发，不额外攒批。

中间可能赞批的环节有：
- vLLM engine 到 vLLM API Server 间通过 queue 来传输 token
- vLLM API Server 对 token 进行解码
- Gateway upstream client 从 vLLM API Server 读取回复的过程
- Gateway upstream client 从收到回复到写入客户端的处理过程

2. 怎么检测客户端断开？ 检测到之后，怎么取消发往 vLLM 的上游请求？用什么方式验证 vLLM 那边真的中止了请求？

如果客户端是主动断开，Starlette 框架能够监听到客户端的 http.disconnect，知道客户端已断开。
如果客户端是突然中断，gateway httpserver 可以通过发送 heart beat 信号，看能否正常写入，判断客户端是否还在线。

监测到之后，关闭发往 vLLM 的上游请求。通过 vLLM 的日志查看请求是否中止。

3. 配额状态放在哪里？ 单进程时放内存就够了。但如果你为了绕开 GIL 起多个 worker，或者网关部署多个副本，配额状态要怎么共享？TPM 限流还有一个特殊的难点：请求发出时，你并不知道它最终会生成多少 token，怎么办？

单进程时，配额状态放在内存。如果起了多个 worker 或者网关部署了多个版本，配额状态放在 Usage Store（SQLite 中）。

TPM 按逻辑 Input + Output Tokens 计量，如果 request 中指定了 max_tokens 参数，output tokens 按照 max_tokens 预估，如果没有指定，我们在这里约定 output tokens 按照 8192 来计算。之后拿到真实输出后，再进行返还或补扣。


4. 在哪一层计量？ 计量数据以谁为准？流式请求中途断开时怎么计费？

在 gateway 中计量，每个请求在收到上游回复后，会调用 SSE Parser 来解析 vLLM API 的输出，找到其中的 Continuous Usage 和 Final Usage，更新请求的 Usage state，在请求结束/中断/取消时，对之前的预留配额进行结算。

流失请求中途断开时，因为不知道引擎真实生成 token 数量，所以按照之前预留配额结算。

5. 连接池怎么配置？ 上游连接池的大小、超时（连接超时、首 token 超时、两个 token 之间的超时）分别设多少？为什么 LLM 服务不能只设一个总超时？

连接池通过 httpx.AsyncClient() 来配置。

关于连接池的大小：可以根据 Little Law 估计连接池容量：

平均连接占用数量 = 请求速率 * 平均请求耗时 = 请求速率 * (TTFT + (输出长度 - 1) * TPOT)

连接池大小 = 平均连接占用数量 * alpha， alpha=1.5，是流量余量系数，应对正常的流量波动

网关连接上游的超时为 3 秒。其余超时按以下默认值执行。

| 超时 | 默认值 | 执行位置与计时范围 |
|---|---|---|
| 首 token | 30 秒 | `StreamTimeout` 从发起上游请求开始计时，包含等待响应头的时间，直到收到首次有效输出。 |
| token 间隔 | 5 秒 | `StreamTimeout` 在每次有效输出后重置期限。两种输出超时都扣除向下游转发数据的耗时。 |
| 请求总时长 | 300 秒 | `RequestLifecycleMiddleware` 限制整个请求处理过程，包括等待下游接收数据的时间。 |
| 排空上游 | 1 秒 | `drain_upstream()` 在转发 `[DONE]` 后短暂等待读完 HTTP 响应，仍受请求总时长限制。 |

首 token 和 token 间隔按有效输出事件计时。首个输出还需等待上游排队和处理输入，因此默认给它留出比后续输出更长的时间。可通过 `TTFT_TIMEOUT_SECONDS` 调整，详见[超时实验](../experiments/004-gateway-timeouts.md)。

## 6. 限流算法选择

RPM/TPM 使用独立 Token Bucket + Lazy Refill，速率分别为 RPM/60 和 TPM/60，Capacity 独立配置，初始满桶作为默认建议。

同时满足 RPM 和 TPM 的请求才会被接受。

结算方案：先根据当前时间完成 Lazy Refill，再返还额度，并保证余额不超过 Capacity。超出预留时记录异常并补扣，允许负余额债务由 refill 偿还。延迟返还会改变标准 Token Bucket 的 B+rT 上界，可以接受。

T_new = min(B, T_refilled + R - C)

其中 R 为预留量，C 为实际消耗量。

场景	RPM 处理	TPM 处理
请求被限流拒绝	无	无
接纳后尚未发送给 vLLM 就取消	无	返还全部预留量
请求正常完成	无	返还未使用额度
客户端提前断开，未拿到 FINAL Usage	无	无
实际消耗超过预留量	无	补扣差额，记录异常，必要时形成 Debt
请求跨越时间窗口后完成	无 无，Token Bucket 算法，不存在窗口过期问题

注意：客户端不带 include_usage 时，记录里的 usage 是 UNKNOWN，TPM 按预留量扣除，不返还。这样设计在这里是为了简化网关的实现，但这样的设计可能会导致计费记录不完整，特此记录。


## 7. 其他

1. 每个请求要不要单独拆 Reader 和 Writer 任务？

当前所用 Starlette 版本（ASGI Spec version 2.3）的 StreamingResponse，在监听到 http.disconnect 后，会取消从上游读取并发送的任务，不一定会关闭 self.body_iterator（如果取消发生时，代码正停在 send 那里等待，此时 generator 正挂起在 yield 处，异常不会传进 generator 内部，它的 finally 就不会执行。要等到 generator 被垃圾回收时，它才会被关闭），需要在 stream_response() 的 finally 中显式关闭 body iterator。 

可以不拆分 Reader 和 Writer 任务，使用 StreamingResponse 加 generator 即可，SSE Parser 可以放在同一个 generator 中


2. 准入时，输入 token 数怎么得到？

gateway 自己加载一个 tokenizer，当前版本只支持单模型，加载该模型的 tokenizer 和 chat template。tokenizer 放到线程池中执行。

3. 默认的 output tokens 为 8192，只用来算预留，还是真的会注入到上游请求里？

在这版实现中会注入到上游请求里，但这有可能会影响模型效果，生产环境中不一定采用。

## 8. 模块实现

### 8.1 鉴权

![鉴权流程](authorization.svg)

- 为什么 API Key 用 SHA-256 就够了，不需要 bcrypt？

API Key 通过密码学安全的随机数生成器生成， 使用了 32 bytes 的随机信息，本身具有足够高的熵，使得穷举原始密钥的成本非常高。

相比于 bcrypt, SHA-256 的计算速度快，因此不会给网关的鉴权热路径引入明显的计算开销。

bcrypt 设计目标为密码存储，对用户密码进行哈希，计算速度故意较慢，防的是哈希文件泄露之后的离线暴力破解。用户密码的熵很低，攻击者拿到哈希值后可以逐个尝试；bcrypt 让每次尝试都变慢，破解成本就上去了。

- 用哈希值去字典里查找时，还需不需要 compare_digest？

使用 compare_digest 可以减少单次比较的时间侧信道风险，但是用哈希值在字典里查找时，
字典中查找的是摘要，而攻击者只能控制 API Key，SHA-256 的雪崩效应使得攻击者难以利用摘要的前缀匹配信息逐字符推断 API Key，
所以无需额外调用 compare_digest。

即使攻击者拿到了完整的摘要，也还要找到它的原像，而上面已经论证过这是不可能的。

### 8.2 RPM/TPM 令牌桶

