# 实验目录

建议按编号顺序阅读。除非另有说明，命令均从仓库根目录执行。

| 实验 | 验证内容 |
|---|---|
| [实验 000 · Mock Engine 流式输出与指标](000-mock-engine.md) | 直连引擎，观察用量统计、断连、故障和 Prometheus 指标。 |
| [实验 001 · Gateway 流式转发与异常处理](001-gateway-basic.md) | 对比直连和网关转发，检查慢读、断流和上游超时。 |
| [实验 002 · Gateway 鉴权与并发限制](002-gateway-auth-and-concurrency.md) | 验证 API Key 鉴权，观察三个并发请求的响应和运行中请求数。 |
