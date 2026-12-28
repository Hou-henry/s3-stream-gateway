# S3 Stream Gateway — 高可用故障演练与零停机热更新验收报告

> **验收状态**：✅ **6 项高可用混沌演练通过（v3.0） + 2 轮零停机滚动热更新通过（v3.0 → v3.1 → v3.2） + GitHub Actions CI 全绿（Go 1.27.5 / 0 漏洞）**  
> **原有业务零影响确认**：`10.19.1.93:7000`（现有 SeaweedFS S3 LB）与 `10.19.1.93:8080`（旧版 `s3-stream-media`）全程运行正常、未受干扰；`keepalived` / VIP `10.19.1.99` 已于验收后按要求关闭。

## 1. 测试集群高可用拓扑与入口

| 层级 | 实例 / 地址 | 角色与配置 | 状态 |
| :--- | :--- | :--- | :--- |
| **统一 VIP 入口** | **`http://10.19.1.99:8088`**（文档 `/docs`） | Keepalived 单播 VRRP (`vrid=88`) | ✅ active（主：`mdwmongodbtest02`） |
| **主 Nginx** | `10.19.1.92:8088` (`mdwmongodbtest02`) | Keepalived MASTER (`priority 110`)，1s 探活 `:8088/nginx-stream-health` | ✅ active |
| **备 Nginx** | `10.19.1.93:8088` (`mdwmongodbtest03`) | Keepalived BACKUP (`priority 100`)，零侵入现有 `:7000` | ✅ active |
| **无状态网关-1** | `10.19.1.93:8090` (`api-93`) | `--role=api` (`s3-stream-gateway.service`) | ✅ active |
| **无状态网关-2** | `10.19.1.92:8090` (`api-92`) | `--role=api` (`s3-stream-gateway-api.service`) | ✅ active |
| **弹性 Worker-1** | `10.19.1.93:8095/healthz` (`worker-93`) | `--role=worker`，`CPUQuota=200%`，`MemoryLimit=2G`，`KillMode=mixed` | ✅ active |
| **弹性 Worker-2** | `10.19.1.92:8095/healthz` (`worker-92`) | `--role=worker`，`CPUQuota=200%`，`MemoryLimit=1536M`，`KillMode=mixed` | ✅ active |

## 2. 自动化 6 场景故障演练实测结果（[scripts/ha_chaos_test.mjs](../scripts/ha_chaos_test.mjs)）

| 场景 | 故障注入 | 实测结果 | 结论 |
| :--- | :--- | :--- | :--- |
| ① VIP 双活基线 | 10 次健康探测 + 经 VIP 拉取 CMAF `.mpd`/`.m4s` | `10/10 HTTP 200`，自动轮询 `.92:8090` 与 `.93:8090`，`MPD=200`、`init.m4s=200` | ✅ PASS |
| ② 网关突发宕机 | 高频拉流期间停止 `api-93` 5 秒后恢复 | `24/24` 请求 **0 报错（0.0%）**，Nginx 透明切至 `.92:8090`，AES 令牌无缝续播；恢复后自动回池 | ✅ PASS |
| ③ 主 Nginx 宕机切备 | 停止 `.92` Nginx（不动 `.93:7000`） | **`6.23s`** 自动切至 `.93` 备机并保持 `200`；恢复后 **`4.89s`** 自动回切 `.92` | ✅ PASS |
| ④ Worker 优雅排空 | `worker-93` 转码途中 `systemctl restart --no-block` | `/healthz` 返回 `503 (draining=true)`，`ffmpeg` 不中断，耗时 `28.6s` 跑完上传后重启 | ✅ PASS |
| ⑤ Worker `SIGKILL` 自愈 | `worker-92`（脚本动态识别的当前持锁节点）转码至 `1%` 时直接 `kill -9` 并保持离线 | `+60s`（45s 租约 + ≤15s 巡检周期）PG 租约超时重入队 → **`+62.3s`** `worker-93` 自动接管 → `26.93s` 完结且 VIP 播片 `200` | ✅ PASS |
| ⑥ 清理与基线复检 | 清理 25 个测试产物 + 复检 7 端点 | VIP、GW1、GW2、WK1、WK2、S3-LB `:7000`、旧 `:8080` **7/7 全部健康** | ✅ PASS |

## 3. 演练暴露并顺带修复的 3 项生产级隐患

1. **`KillMode=mixed`**：避免 systemd 默认 `control-group` 在发版 `SIGTERM` 时直接杀死子进程 `ffmpeg`。
2. **`MemoryLimit=`（CentOS 7 cgroup v1）**：替换不生效的 `MemoryMax=`，并给 `.92` 分配 `1536M` 避免 4K 解码换页抖动。
3. **输入 `-threads` 限核 + `nice -n 10`**：防止 `ffmpeg` 在同一 cgroup 内饿死 Go 心跳协程，且让 `.92` 4K→360p 转码耗时从 `88s` 降至 `19.4s`。

---

## 4. 零停机滚动热更新实测记录（2026-12-28，经 Nginx LB `10.19.1.92:8088`）

在保留两台 `keepalived` 关闭的前提下，先后执行了两轮真实并发流量下的全集群滚动热更新（依次滚动 `api-92` → `api-93` → 空闲 Worker → 正在跑 `ffmpeg` 的繁忙 Worker）：

| 热更新批次 | 业务并发流量与实测结果 | Worker 优雅排空 | 升级后实测项 |
| :--- | :--- | :--- | :--- |
| **`v3.0 → v3.1`**（两阶段 `v1 → v2` HKDF 令牌切换，历时 71s） | 老播放器 `v1` 令牌 `Range 206` **`152/152`（0 报错）**；新起播 + 跨节点 MPD **`83/83`（0 报错）**；健康轮询 **`109/109`（0 报错）**；捕获 Nginx `X-Gateway-Upstream` 毫秒级透明重放 | `worker-92` 软编途中返回 `503 (draining=true)`，`19.9s` 跑完上传后优雅切入 `v3.1` | `v2.` HKDF 令牌、版本化子目录 `r_59fa87dbdb37`、`.html` XSS 阻断 `404`、70KB 请求体 `413`、健康接口脱敏全部通过 |
| **`v3.1 → v3.2`**（单阶段直接滚动，历时 80s） | 在播 `v3.1` 令牌 `Range 206` **`40/40`（0 报错，最大 181ms）**；新起播 + 跨节点 MPD **`22/22`（0 报错，最大 201ms）**；健康轮询 **`30/30`（0 报错）** | `worker-92` 转码零失败完成后平滑切入 `v3.2` | FFmpeg 白名单转码发布至 `r_bf2cb1a3c2d3`、API/Worker `/metrics` 200、脱敏访问日志 `/api/p/[redacted]/`、`MAX_PLAY_TTL=4h` 封顶全部通过 |

## 5. CI 自动化验证基线（GitHub Actions）

- **最新全绿流水线**：[Run 52245865495](https://github.com/Hou-henry/s3-stream-gateway/actions/runs/52245865495)（commit `41f4ca5`，Go `1.27.5`）
- **通过项**：`go vet` ✅ · 真实 PostgreSQL 16 分布式队列与 25 组 `-race -cover` 单测（含 3 项第三方审查 PoC 回归用例）✅ · `staticcheck`（0 问题）✅ · `govulncheck`（**0 漏洞、0 告警**）✅ · `CGO_ENABLED=0` 静态 Linux amd64 构建（17 MB）✅
