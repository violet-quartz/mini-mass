
## 准备环境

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

## 部署架构
