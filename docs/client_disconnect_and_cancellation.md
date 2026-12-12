## 2. Client Disconnect & Cancellation

### 2.1 Disconnect Detection

客户端断开有三种情况：
- 客户端正常关闭，Gateway 可以收到 FIN，感知到对端关闭发送方向
- 客户端通过 RST 中止链接，Gateway 收到 RST，可以感知连接重制
- Client 突然断电、断网，Gateway 没有收到任何通知
    - TCP 可以通过重传，如果发现连续失败，则怀疑客户端断开，但这需要在 gateway 需要有新的响应数据发送的前提下成立，如果在 vllm 排队或者 Prefill 阶段，没有新的响应数据，就无法通过重传感知客户端断联。
    - 可以采用 TCP Keepalive，发送探测报文，并根据后续响应情况判断连接是否仍然可用
    - 也可以使用 Application-level Heartbeat 来探测客户端是否断联，如 SSE 的 Comment heartbeat
    - 考虑 Application-level Timeout，作为资源占用时间的兜底限制

Gateway Disconnect Listener 负责消费 ASGI receive() 事件， Request Body Reader 和 Disconnect Listener 之间也需要协调。

### 2.2 Task Lifecycle Management

假设一个 Request 有 Reader、Writer 和 Disconnect Listener 三个逻辑角色，

当 Reader/Writer 发生异常、Listener 感知提前断开、Queue 持续满触发超时，需要取消其他 task、cacel propagation、关闭连接。

需要一个 Request Lifecycle Coordinator 来协调这些角色。

### 2.3 Cancellation Propagation & Resource Cleanup

Gateway 本地取消后，Reader task 取消，上游连接关闭，vllm 感受到取消。

Async Client 和 Connection Pool 不用被取消。

### 2.4 Race Condition & Idempotency

需要回答：
- 如何防止多条路径重复发起取消？
- 如何避免正在进行的异步清理被再次取消打断？
- 如何保证 Request 的最终状态正确？
- 如果上游已经正常完成，随后才感知客户端断开，应该如何区分上游和下游的结束状态？

Reader、Writer 和 Listener 只负责报告事件，而由 Coordinator 统一决定是否进入取消流程。

Coordinator 看当前 Request 是否仍然 ACTIVE，如果是更改状态为 cancelling，然后取消相关 Task；如果不是，不重复启动清理。

Coordinator 只启动一次取消流程。

### 2.5 Cancellation Verification

vLLM 停止推理，首先 Gateway 不再收到新的 response，
另外可以通过 vllm 的日志来看，关注请求级别的相关 Metrics。
vllm 的 Running Requests 和 KV Cache Usage 可能都没有下降，一个是可能有新的 request，另外 KV Cache 可能有其他 request 通过共同前缀复用、或释放的被新的 request 占用