# 实验 006 · K8s 部署

## 1. 准备环境

申请一台 4 核 内存为 8GB 的 Ubuntu 机器

```shell
root:~# nproc && free -h && df -h / && cat /etc/os-release
4
               total        used        free      shared  buff/cache   available
Mem:           7.4Gi       494Mi       6.6Gi       2.6Mi       467Mi       6.9Gi
Swap:             0B          0B          0B
Filesystem      Size  Used Avail Use% Mounted on
/dev/vda3        40G  2.2G   36G   6% /
PRETTY_NAME="Ubuntu 24.04.5 LTS"
NAME="Ubuntu"
VERSION_ID="24.04"
VERSION="24.04.5 LTS (Noble Numbat)"
VERSION_CODENAME=noble
ID=ubuntu
ID_LIKE=debian
HOME_URL="https://www.ubuntu.com/"
SUPPORT_URL="https://help.ubuntu.com/"
BUG_REPORT_URL="https://bugs.launchpad.net/ubuntu/"
PRIVACY_POLICY_URL="https://www.ubuntu.com/legal/terms-and-policies/privacy-policy"
UBUNTU_CODENAME=noble
LOGO=ubuntu-logo
```

安装 Docker 和 k3s
```shell
curl -fsSL https://get.docker.com | sh
curl -sfL https://get.k3s.io | sh -
```

## 2. 部署架构

![k8s_deployment](k8s.svg)

## 3. 实验

代码 commit：87e81a41882bda3ba6281839cfa9cfea89e48b49

### 3.1 构建 Docker 镜像

在 Ubuntu 服务器的项目根目录执行。命令末尾的 `.` 将整个项目目录作为构建上下文。

```shell
sudo docker build -f deploy/docker/mock-engine.Dockerfile -t mini-mass/mock-engine:v1 .
sudo docker build -f deploy/docker/gateway.Dockerfile -t mini-mass/gateway:v1 .
sudo docker image ls 'mini-mass/*'
```

### 3.2 将镜像导入 K3s

默认安装的 K3s 使用独立的 containerd 镜像存储。单节点实验可以直接从 Docker 导入两个镜像，无需推送到镜像仓库。

```shell
sudo docker save mini-mass/mock-engine:v1 mini-mass/gateway:v1 | sudo k3s ctr images import -
sudo k3s crictl images | grep 'mini-mass/'
```

### 3.3 部署服务

```shell
sudo kubectl apply -f deploy/k8s/mock-engine.yaml
sudo kubectl apply -f deploy/k8s/gateway.yaml
```

```shell
root:~/mini-mass# sudo kubectl get svc
NAME              TYPE        CLUSTER-IP      EXTERNAL-IP   PORT(S)    AGE
engine-service    ClusterIP   10.43.225.20    <none>        8002/TCP   5m23s
gateway-service   ClusterIP   10.43.112.237   <none>        8003/TCP   5m12s
kubernetes        ClusterIP   10.43.0.1       <none>        443/TCP    2d3h
```

### 3.4 验证流式请求能通
```shell
python test_client.py --url http://10.43.112.237:8003/v1/chat/completions basic

[basic] client_request_id=basic-42fc5fc3d534409498fa35816ffb74ea
[basic] request_id=931b421f827149a58640f4058d33cc25
timestamp: 11144461255114, ttft = 1223346900 ns, content=data: {"id":"931b421f827149a58640f4058d33cc25","object":"chat.completion.chunk","created":1798875112,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],"usage":null}
timestamp: 11144461490134, tpot = 235020 ns, content=data: {"id":"931b421f827149a58640f4058d33cc25","object":"chat.completion.chunk","created":1798875112,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
...
timestamp: 11144840696572, tpot = 20634823 ns, content=data: {"id":"931b421f827149a58640f4058d33cc25","object":"chat.completion.chunk","created":1798875112,"model":"Qwen3-8B","choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}],"usage":null}
timestamp: 11144840972889, tpot = 276317 ns, content=data: {"id":"931b421f827149a58640f4058d33cc25","object":"chat.completion.chunk","created":1798875112,"model":"Qwen3-8B","choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":null}
timestamp: 11144841030164, tpot = 57275 ns, content=data: [DONE]
```

### 3.5 自愈实验，删掉引擎 pod 后，是否会自愈补充

```
sudo kubectl get pods -o wide -w # 持续观察 Pod 状态
sudo kubectl get deployments -w # 持续观察 Deployments 状态
```
输出：
```
NAME                       READY   STATUS    RESTARTS   AGE   IP           NODE                      NOMINATED NODE   READINESS GATES
engine-d9d4d76d6-hjwrb     1/1     Running   0          33m   10.42.0.17   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-v7v5m     1/1     Running   0          33m   10.42.0.16   izj6cbs3nutam9qpewd4f1z   <none>           <none>
gateway-5665cfc456-dhddh   1/1     Running   0          33m   10.42.0.18   izj6cbs3nutam9qpewd4f1z   <none>           <none>

NAME      READY   UP-TO-DATE   AVAILABLE   AGE
engine    2/2     2            2           38m
gateway   1/1     1            1           38m
```

删除一个 engine pod
```
sudo kubectl delete pod engine-d9d4d76d6-hjwrb
```

pods 的状态：
```
NAME                       READY   STATUS    RESTARTS   AGE   IP           NODE                      NOMINATED NODE   READINESS GATES
engine-d9d4d76d6-hjwrb     1/1     Running   0          33m   10.42.0.17   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-v7v5m     1/1     Running   0          33m   10.42.0.16   izj6cbs3nutam9qpewd4f1z   <none>           <none>
gateway-5665cfc456-dhddh   1/1     Running   0          33m   10.42.0.18   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-hjwrb     1/1     Terminating   0          42m   10.42.0.17   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-wm2hr     0/1     Pending       0          0s    <none>       <none>                    <none>           <none>
engine-d9d4d76d6-wm2hr     0/1     Pending       0          0s    <none>       izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-hjwrb     1/1     Terminating   0          42m   10.42.0.17   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-wm2hr     0/1     ContainerCreating   0          0s    <none>       izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-wm2hr     0/1     ContainerCreating   0          0s    <none>       izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-wm2hr     0/1     Running             0          0s    10.42.0.19   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-hjwrb     0/1     Completed           0          42m   10.42.0.17   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-hjwrb     0/1     Completed           0          42m   10.42.0.17   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-hjwrb     0/1     Completed           0          42m   10.42.0.17   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-wm2hr     0/1     Running             0          5s    10.42.0.19   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-wm2hr     0/1     Running             0          40s   10.42.0.19   izj6cbs3nutam9qpewd4f1z   <none>           <none>
engine-d9d4d76d6-wm2hr     1/1     Running             0          40s   10.42.0.19   izj6cbs3nutam9qpewd4f1z   <none>           <none>
```

deployments 的状态：
```
NAME      READY   UP-TO-DATE   AVAILABLE   AGE
engine    2/2     2            2           38m
gateway   1/1     1            1           38m
engine    1/2     1            1           42m
engine    1/2     2            1           42m
engine    1/2     2            1           42m
engine    2/2     2            2           43m
```

### 3.5 Pod 启动过程中的流量承接情况

使用下面的命令持续压测网关，再这个过程中删除引擎 pod，

```
python -m benchmarks.benchmark \
    --concurrency 2 \
    --num-requests 400 \
    --url http://10.43.112.237:8003/v1/chat/completions
```

启动压测后，删除其中一个 engine-pod，

查看 engine-service 的可用地址
```
sudo kubectl get endpointslice \
  -l kubernetes.io/service-name=engine-service \
  -o custom-columns='IP:.endpoints[*].addresses[*],READY:.endpoints[*].conditions.ready' \
  -w
```

输出：
```
IP                      READY
10.42.0.16,10.42.0.21   true,true
10.42.0.16,10.42.0.21   false,true
10.42.0.16,10.42.0.21,10.42.0.22   false,true,false
10.42.0.21,10.42.0.22              true,false
10.42.0.21,10.42.0.22              true,true
```

查看日志
```
sudo kubectl logs -l app=engine -f --prefix --timestamps
```

```
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:24.834993162+08:00 INFO:     10.42.0.1:42828 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:29.834298402+08:00 INFO:     10.42.0.1:42832 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:19:27.131574434+08:00 Request_id=4e7d9f7951f440c99ddcd79ef7f0ebb0, Engine quit generating after 1.580999999998312 seconds with 30 tokens generated.
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:19:27.140907227+08:00 INFO:     10.42.0.18:56880 - "POST /v1/chat/completions HTTP/1.1" 200 OK
...
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:04.068836006+08:00 INFO:     10.42.0.18:56896 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:24:04.838019332+08:00 INFO:     10.42.0.1:55848 - "GET /health HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:05.645010990+08:00 Request_id=e7120c27f5fd47e3975e6d3bedaaef92, Engine quit generating after 1.5800000000017462 seconds with 30 tokens generated.
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:05.650099239+08:00 Request_id=abdcdfe9e8724f9b8b95efc64b47d685, Engine quit generating after 1.5799999999981083 seconds with 30 tokens generated.
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:05.657103101+08:00 INFO:     10.42.0.18:49148 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:05.662367368+08:00 INFO:     10.42.0.18:49164 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:07.236986402+08:00 Request_id=11a87a8325f34946ba14186c0a985003, Engine quit generating after 1.580999999998312 seconds with 30 tokens generated.
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:07.245101102+08:00 Request_id=951bbbad993640bfa62b74e083830d4b, Engine quit generating after 1.5799999999981083 seconds with 30 tokens generated.
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:07.251926855+08:00 INFO:     10.42.0.18:56880 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T17:24:07.257628383+08:00 INFO:     10.42.0.18:56896 - "POST /v1/chat/completions HTTP/1.1" 200 OK
...
```

查看新 pod 的日志 `sudo kubectl logs engine-d9d4d76d6-mqcj2 --prefix --timestamps`

```
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:12.711143807+08:00 INFO:     Started server process [1]
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:12.711195009+08:00 INFO:     Waiting for application startup.
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:14.854772644+08:00 [transformers] PyTorch was not found. Models won't be available and only tokenizers, configuration and file/data utilities can be used.
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:16.692178822+08:00 INFO:     Application startup complete.
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:16.708109407+08:00 INFO:     Uvicorn running on http://0.0.0.0:8002 (Press CTRL+C to quit)
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:19.835608204+08:00 INFO:     10.42.0.1:45454 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:24.834993162+08:00 INFO:     10.42.0.1:42828 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:29.834298402+08:00 INFO:     10.42.0.1:42832 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:34.834393264+08:00 INFO:     10.42.0.1:38124 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:39.834427591+08:00 INFO:     10.42.0.1:38128 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:44.834329071+08:00 INFO:     10.42.0.1:46424 - "GET /health HTTP/1.1" 503 Service Unavailable
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:49.835091089+08:00 INFO:     10.42.0.1:46426 - "GET /health HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:49.836947574+08:00 INFO:     10.42.0.1:46436 - "GET /health HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:54.837939201+08:00 INFO:     10.42.0.1:60952 - "GET /health HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T17:19:59.834647201+08:00 INFO:     10.42.0.1:60958 - "GET /health HTTP/1.1" 200 OK
...
```

压测的请求全部成功，但是新起来的 engine pod 并没有处理请求，删除 engine pod 后请求完全由另外一个 engine pod 处理。

过一段时间后，重新发起压测，两个 engine pod 都有请求在处理。

```
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T18:30:22.854808593+08:00 INFO:     10.42.0.1:38504 - "GET /health HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T18:30:23.993435082+08:00 Request_id=63b1d0369e2e46ecabdb7b0eaa024f13, Engine quit generating after 1.580999999998312 seconds with 30 tokens generated.
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T18:30:23.997677307+08:00 Request_id=d5899b25ab1d414aa625e0036770334f, Engine quit generating after 1.5800000000017462 seconds with 30 tokens generated.
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:30:24.008344873+08:00 INFO:     10.42.0.18:39168 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-sj4n7/engine] 2027-01-02T18:30:24.013615816+08:00 INFO:     10.42.0.18:39184 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:30:24.838285447+08:00 INFO:     10.42.0.1:45412 - "GET /health HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:30:25.589625424+08:00 Request_id=3ce69bc04d6d428e88c7502bd50b8f11, Engine quit generating after 1.5800000000017462 seconds with 30 tokens generated.
```

查看新 pod 接收的 POST 请求：`sudo kubectl logs engine-d9d4d76d6-mqcj2 --prefix --timestamps | grep POST`，可以看出新 pod 在第二次压测时，才开始处理请求。
```
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:28:58.001107110+08:00 INFO:     10.42.0.18:39168 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:29:01.102612128+08:00 INFO:     10.42.0.18:39168 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:29:04.285057736+08:00 INFO:     10.42.0.18:39168 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:29:07.551181593+08:00 INFO:     10.42.0.18:39168 - "POST /v1/chat/completions HTTP/1.1" 200 OK
[pod/engine-d9d4d76d6-mqcj2/engine] 2027-01-02T18:29:10.740108154+08:00 INFO:     10.42.0.18:39168 - "POST /v1/chat/completions HTTP/1.1" 200 OK
...
```

这个情况符合预期，因为 request 会优先复用 connection，在并发量没有变大的情况下，请求不会来到新的 engine pod 上。