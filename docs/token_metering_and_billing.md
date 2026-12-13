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
- 选择 Inline Parsing。因为在单 Worker、单 Event Loop情况下， Independent Metering Task 并不能实现 CPU 并行处理，同时实现复杂，需要考虑 queue 满的情况以及产生背压的情况。
```python
async for chunk in response.aiter_raw():
    if metering_enabled:
        try:
            usage_parser.feed(chunk)
        except MeteringError:
            metering_enabled = False
            record_metering_error()
            usage_parser.clear()
    await response_queue.put(chunk)
```
- Parser 需要攒包
- Parser 如果还没有等到完整 Event，只攒包，然后直接返回
- Parser Buffer 容量设置最大字节数，当 Parser 收到完整 Event 后，应当及时移除已经处理的数据
- 继续转发，按最大值预留计算 usage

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