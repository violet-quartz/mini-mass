## 3. Tenant Quota & Rate Limiting

### 3.1 Quota Policy

RPM
- 统计的是成功接纳的请求
- 不要求任意连续 60 秒内严格不超过配额，允许一定程度的瞬时突发；给客户一定弹性，适当的并发处理能够增加引擎的吞吐。


TPM：
- 包含 Input Tokens 和 Output Tokens
- 按照 Admission-time 进行统计。无论是根据 Admission-time、Consumption-time 还是 Completion-time 进行统计在请求到来时都无法知道真实的 token 量是多少，根据 Consumption-time 统计虽然能比较准确的反映真实消耗时间，但是实现复杂，使用 Completion-time 进行判断很容易会超过额度，因此是用 Admission-time 来统计 TPM。
- 不要求任意连续 60 秒内严格不超过配额，允许一定程度的瞬时突发，保持弹性，适当的并发处理能够增加引擎的吞吐。

总结：
- RPM 统计 Gateway 成功接纳的请求。
- TPM 包含 Input Tokens 和 Output Tokens，消耗记录按 Admission-time 归属。
- RPM 和 TPM 均以长期平均速率作为基础配置，允许有限突发，不提供严格的滚动 60 秒配额保证。

### 3.2 Rate Limiting Algorithm

假设要求任意连续 60 秒内严格不超过配额，可以选用的限流算法有 Sliding Window 算法，如果没有任意连续 60 秒内严格不超过配额要求还可以选用：Fixed Window，Token Bucket，Queue-based Leaky Bucket 和 Leaky Bucket Meter 算法，其中，Token Bucket/Leaky Bucket Meter 允许一定程度的瞬时突发，且长远能保证平均速率稳定，Queue-based Leaky Bucket允许一定程度的瞬时突发且能保证速率稳定但其单租户状态空间复杂度 O(N)维护成本高、且会给Gateway引入额外的排队延迟和排队期间的客户端断开与超时处理，所以选择 Token Bucket 或者 Leaky Bucket Meter 都行。

- RPM 选择 Token Bucket 算法
- TPM 选择 Token Bucket 算法
- 超过额度时，立即拒绝。第一版先以简单为主。
- 允许一定程度的突发流量，有可能对 vLLM Continuous Batching 和资源利用率起到正面影响，不一定是负面影响。

总结：
- RPM 和 TPM 均采用 Token Bucket，通过 Lazy Refill 更新额度。
- Refill Rate 分别为 RPM / 60 和 TPM / 60，Bucket Capacity 独立配置。
- 额度不足时立即返回 HTTP 429，不引入 Admission Queue。
- TPM 支持额度预留与返还，因此属于标准 Token Bucket 的扩展，不保证原始 Token Bucket 流量上界。

### 3.3 Admission Control

- Input Tokens：根据输入 apply chat template、tokenize 之后统计
- Output Tokens：使用增量扣除的方式，在实现上会比较复杂。在生产环境中，为了提高额度利用率，我会选择估算预留，但是在当前版本中，由于我们没有可参考的历史数据，这里选择最大值预留。如果请求没有指定 max_tokens，按照模型默认的 max_tokens 处理，如果模型没有，Gateway 与后端约定一个有效的默认生成上限。
- 如果单个请求的预留量超过了租户配额，按照最大值预留的算法，会拒绝这个请求。防止资源被多消耗。
- 将下列步骤作为一个整体进行操作：检查 RPM 和 TPM 都可以接纳后，接受请求、更新 RPM 和 TPM 的余额。

### 3.4 State Management

```python

class BucketState:
    available_tokens: float
    last_refill_time: float
    capacity: int
    refill_rate: float


def try_acquire(cost, now, bucket):
    elapsed = now - last_refill_time
    available_tokens = min(bucket.capacity, bucket.available_tokens + elapsed * bucket.refill_rate)
    bucket.available_tokens = available_tokens
    bucket.last_refill_time = now
    if available_tokens < cost:
        return REJECT
    bucket.availabel_tokens -= cost
    return ALLOW
```

另外 Gateway 应该在一个更大的临界区中完成 RPM 和 TPM 的联合接纳判断。

- 每个租户需要维护的状态

```python
TenantQuotaState:
    rpm_bucket: BucketState
    tpm_bucket: BucketState
```

还需要维护每个已接纳请求对应的状态：

```python
Reservation:
    request_id
    tenant_id
    admission_time
    reserved_input_tokens
    reserved_output_tokens
    settlement_status
```


- 单进程版本
限流状态存储在内存中；
如果读取、Refill、判断、扣除及预留记录创建之间没有挂起点，单 event loop 间每个请求调用这个函数，能保证原子性，可以不加锁。

- 扩展到多个 Worker 或 Replica 后
状态通过 redis 共享

利用 redis lua script 保证原子性，利用 redis 服务器的时间保证时间一致性，保存已处理的 request id 来保证重试幂等性


### 3.5 Settlement

带有 Reservation Refound 的 Token Bucket 扩展：

先根据当前时间完成 Lazy Refill，再返还额度，并保证余额不超过 Capacity

T_new = min(B, T_refilled + R - C)

其中 R 为预留量，C 为实际消耗量。


场景	RPM 处理	TPM 处理
请求被限流拒绝	无	无
接纳后尚未发送给 vLLM 就取消	无	返还全部预留量
请求正常完成	无	返还未使用额度
客户端提前断开，实际消耗已知	无	返还未使用额度
客户端提前断开，实际消耗未知	无	无
实际消耗超过预留量	无	补扣差额，记录异常，必要时形成 Debt
请求跨越时间窗口后完成	无 无，Token Bucket 算法，不存在窗口过期问题
重复触发结算	只处理一次	只处理一次

Request Lifecycle Coordinator 统一触发结算，Quota Manager 负责原子性与幂等性。

限流额度记录与实际 Token 计量、计费记录分离。