# Mock Engine

Mock Engine 的新增需求：

| 需求 | 目的 |
|---|---|
| 独立的模拟推理 Task | 将推理执行与 HTTP 输出消费解耦 |
| 唯一 Request ID | 关联请求、取消事件和资源状态 |
| Waiting / Running / Finished 状态 | 模拟 Engine 请求生命周期 |
| Abort 机制 | 模拟停止后续推理计算 |
| 模拟资源分配与释放 | 验证取消后的资源回收 |
| 可控制是否传播取消 | 验证取消成功和取消失效两种行为 |
| 请求级状态与聚合 Metrics | 支持取消正确性验证 |
| 可配置 Prefill 和 Decode 时间 | 覆盖不同阶段的取消场景 |