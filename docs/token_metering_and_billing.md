## 4. Token Metering & Billing

设计约束：
- 单 Worker、单 Event Loop，支持多租户。
- 保持 SSE 原始 Body Bytes 透传，不重新编码响应。
- 尽可能降低 Gateway 对 TTFT 和 ITL 的影响。
- 使用最大值预留，实际消耗未知时不返还额度。
- 支持正常结束、网络异常、客户端提前断开。
- 限流额度与实际计量分离。
- 暂不要求实现完整的生产级持久化计费、支付或分布式对账系统。

### 4.1 Token Accounting & Source of Truth
- Input Tokens: gateway 对 input message apply chat template and tokenize 得到 tokens，统计数量
- Output Tokens：
    - 使用 vLLM API Usage
    - 使用 include_usage and continuous_usage_stats
- 如果 Gateway 本地统计与 Engine Final Usage 不一致，以 Engine Final Usage 为准
- Engine Metrics 统计的是引擎启动之后全部 request 的一些汇总指标（如 Engine Aggregate Tokens），可以用来和 gateway 的数据进行对比，来观测 gateway 计量数据的准确性

### 4.2 Streaming Metering Architecture
Gateway 在转发路径中同步解析 SSE。每次收到新数据时，最多回看上一次缓冲区末尾的 3 字节，以识别跨块的 LF 或 CRLF 空行。完整事件按原始字节转发，未完成的事件留在当前请求的缓冲区。

- `MAX_SSE_EVENT_BYTES` 默认 262144 字节，包含事件末尾空行。每个事件独立计数，同一个 HTTP 块可以包含多条合法事件。
- 完整事件中的 JSON 无效时，增加解析错误计数，继续转发和解析后续事件。事件超过字节上限时，丢弃未完成事件并关闭上游响应，向下游发送 `sse_event_too_large` 错误并正常结束 HTTP 响应。没有 Final Usage 时保留预扣。
- 转发 `[DONE]` 后停止解析和计量，丢弃后续字节。为复用 HTTP 连接，最多排空 1 秒（`DRAIN_TIMEOUT_SECONDS`），累计达到 65536 字节（`MAX_DRAIN_BYTES`）时停止继续读取。同块尾部也计入预算。排空失败不改变已记录的业务结果。

### 4.3 Usage State & Record

```
RequestContext:
    request_id
    tenant_id
    model_id
    admission_time
    finish_time
    upstream_outcome
    downstream_outcome

UsageRecord:
    request_id
    usage_status # FINAL / PARTIAL / UNKNOWN
    usage_source # FINAL_API / CONTINUOUS_API / NONE
    prompt_tokens # int | None, 0 表示已知消耗为零，None 表示实际消耗未知
    completion_tokens # int | None
    metering_error

ReservationRecord:
    request_id
    reservation_status # RESERVED / SETTLED
    reserved_tokens
    refund_tokens
    additional_charge_tokens
```

- completion_tokens 和 prompt_tokens 都是 API 返回的 usage，用新到的 completion_tokens 直接覆盖，不用累加

组件	职责
Reader / Usage Parser	提取并更新请求级累计 Usage
Coordinator	管理 Usage State 生命周期，确定最终记录
Quota Manager	管理 Reservation State 和额度结算
Usage Store	保存计量记录，保证写入幂等性

### 4.4 Abnormal Termination & Settlement

场景	Usage State	计量依据	TPM 处理
正常完成，取得 Final Usage	FINAL	Final API Usage	按实际消耗结算
提前断开，仅取得 Continuous Usage	PARTIAL	最新可信累计值	不返还
提前断开，无可信 Usage	UNKNOWN	无	不返还
上游完成，下游转发期间断开	FINAL	Final API Usage	按实际消耗结算
确定从未提交给 vLLM	FINAL	已知消耗为 0	全额返还
Parser 发生异常	保留已有状态	此前可信 Usage	有 FINAL 则正常结算，否则不返还

- Request Lifecycle Coordinator 负责生成最终 Usage Record 和触发 TPM Settlement
- Request Lifecycle Coordinator 根据 Usage State 和 Reservation State 防止重复记录 Usage 和 重复返还额度；对于确认 Usage Record 已经成功写入 SQLite，可以直接使用 request_id 作为唯一键，使用幂等的 Insert / Upsert 策略。

### 4.5 Consistency & Observability
- Usage Record 存储在 sql lite db 中，如果直接在 Event Loop 线程中执行同步数据库写入，就可能影响其他正在运行的 Streaming Request，可以考虑使用 aiosqlite 或专门的数据库执行线程
- 如果 Settlement 成功，但 Usage Record 写入失败，重试写入 Usage Record
- 第一版先不保证进程崩溃后的计量恢复
- 关于 Gateway metering，可以计算如下指标：Final Usage Coverage、Reservation Utilization、Metering Discrepancy、Metering Error Rate，需要 Gateway 暴露以下基础 Counter 和 Gauge： FINAL 请求数、结束请求数、已确认实际消耗、对应预留总量、发生计量异常的请求数、请求总数。