# 网关设计文档

## 设计前需要想清楚的问题

1. 流式代理怎么做到不缓冲？ 网关从上游收到一个 token，多快能转发给客户端？中间哪些环节可能会攒批？
2. 怎么检测客户端断开？ 检测到之后，怎么取消发往 vLLM 的上游请求？用什么方式验证 vLLM 那边真的中止了请求？
3. 配额状态放在哪里？ 单进程时放内存就够了。但如果你为了绕开 GIL 起多个 worker，或者网关部署多个副本，配额状态要怎么共享？TPM 限流还有一个特殊的难点：请求发出时，你并不知道它最终会生成多少 token，怎么办？
4. 在哪一层计量？ 计量数据以谁为准？流式请求中途断开时怎么计费？
5. 连接池怎么配置？ 上游连接池的大小、超时（连接超时、首 token 超时、两个 token 之间的超时）分别设多少？为什么 LLM 服务不能只设一个总超时？


## 架构图

## 接口清单

## 限流算法

## 流式代理怎么做到不缓冲？网关从上游收到一个 Token，多快能转发给客户端？中间哪些环节可能会攒批

### 设计目标

这里的不缓冲

流失代理做到不缓冲。这里的 “不缓冲”，不包括 TCP 传输、HTTP Paser、UTF-8 Incremental Decoder、SSE Parser 中自带的缓冲，是说在这之外的应用层上不做其他缓冲。将从上游收到的 token 尽快转给客户端。

### 条件限定

单个 Gateway 进程。
单个 vLLM 后端。
上游和下游均使用 HTTP/1.1 + SSE。
Gateway 不需要修改模型生成的内容。
暂不考虑鉴权、限流、计费、请求取消和异常重试。
需要考虑多个并发请求以及慢速客户端。

### 设计方案

我理解这里的“不缓冲” 意为在应用层不做可以避免的攒包，拿到 chunk data 后尽快转发。

数据转发粒度： 不进行 SSE 层的编解码，将已获取的 HTTP 层数据尽快转发，转发粒度是 HTTP 层数据包

考虑到慢速客户端，添加 queue，防止慢速客户端背压影响 vllm server，forward 逻辑

```python
queue = asyncio.Queue()

async def reader():
    async for chunk in upstream:
        await queue.put(chunk)

async def writer():
    while True:
        chunk = await queue.get()
        await downstream.send(chunk)
```

每个 TCP 连接对应一个 Queue，存在一个连接池，

每个并发请求，首先从 连接池中找到空闲 TCP 连接进行使用，如果连接池用尽，新建连接（在符合最大连接数的条件下）。

中间可能攒包的缓解，TCP 传输、HTTP Paser 不可避免的攒包，asyncio 调度产生的攒包
