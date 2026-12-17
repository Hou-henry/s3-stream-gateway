# S3 Stream Gateway 接入需求与高可用架构文档（v3.0 HA 解耦版）

| 文档属性 | 内容 |
| :--- | :--- |
| **文档版本** | **v3.0**（无状态 API 网关 + 弹性 Worker 解耦 · PostgreSQL 分布式队列 · H.264/H.265/Remux · 自定义分辨率） |
| **核心定位** | 在现有 SeaweedFS S3 之上旁路部署高可用流媒体服务（单一 Go 二进制 `--role=api\|worker\|all`） |
| **已有系统改动量** | **自研控制台前端 0 改动、自研控制台后端 0 改动、SeaweedFS 存储内核 0 改动** |
| **外部依赖** | 复用现有 **PostgreSQL**（仅 3 张小表兼作元数据与分布式队列）；**零 Redis、零 RabbitMQ/Kafka、零外网 CDN** |
| **权限与安全模型** | 管理接口由业务方后端带自有 S3 `AK/SK` 直调（SeaweedFS IAM 校验桶权限）；终端播放用 Presigned GET 或无状态 **AES-256-GCM 令牌**；异步任务凭据用独立 AAD 加密暂存，**完结即擦除**，全程零明文落盘 |
| **高可用与扩展性** | API 网关彻底无状态（多活任意扩）；Worker 持久层无状态（`FOR UPDATE SKIP LOCKED` 抢单 + 10s 心跳/45s 租约故障转移 + `SIGTERM` 优雅排空，8→16 台 40C 物理机线性扩展） |
| **视频流路径** | **原画直通 (`direct_url`) 直连 SeaweedFS `:8333`（不过网关）**；**CMAF 流 (`dash_url / hls_url`) 经任意无状态网关 `/api/p/{token}/*` 代理转发**（1 年强缓存） |

> 交互式可视化架构图见同目录 [architecture.html](architecture.html)。

---

## 1. 高可用解耦架构（v3.0）

```mermaid
flowchart LR
    BizApp["业务方后端 + 终端播放器"]
    LB["高可用入口 LB\n(Nginx / HAProxy + VIP)\n探活 GET /api/health"]
    subgraph API["无状态网关集群 --role=api (2~N 台，共享 PLAY_TOKEN_SECRET)"]
        GW1["Gateway-1 (:8090)\n管理 API + /docs + /api/p/{token}/*"]
        GW2["Gateway-2 (:8090)\n管理 API + /docs + /api/p/{token}/*"]
    end
    PG["PostgreSQL 共享底座\nmedia_items · watch_progress\ntranscode_jobs (SKIP LOCKED)"]
    subgraph WK["弹性转码集群 --role=worker (2~16 台 40C 物理机)"]
        W1["Worker-1 (:8095 /healthz)\n10s 心跳 · 限核 ffmpeg"]
        W2["Worker-2..N (:8095 /healthz)\n超时自动接管 · 优雅排空"]
    end
    S3["现有 SeaweedFS S3 集群 :8333\n(IAM 门禁 + 业务方自有 Bucket)"]

    BizApp -->|HTTPS| LB
    LB --> GW1
    LB --> GW2
    GW1 --> PG
    GW2 --> PG
    GW1 -->|IAM 校验 / 代理 CMAF| S3
    GW2 -->|IAM 校验 / 代理 CMAF| S3
    PG -->|FOR UPDATE SKIP LOCKED| W1
    PG -->|FOR UPDATE SKIP LOCKED| W2
    W1 -->|拉源 & 回写 .stream-media/| S3
    W2 -->|拉源 & 回写 .stream-media/| S3
    BizApp -.->|原画直通 direct_url (206 直连，不过网关)| S3
```

### 1.1 高可用关键机制
1. **API 网关彻底无状态（`--role=api`）**
   - 所有网关节点共享同一把 `PLAY_TOKEN_SECRET`（32 字节），AES-256-GCM 播放令牌全集群互认，无需任何 Session 粘性。
   - 不存本地磁盘状态、不跑 `ffmpeg`，`GET /api/health` 实时检查 PostgreSQL 连通性（异常自动返回 `503` 通知 LB 摘流）。
2. **PostgreSQL 分布式任务队列（零 Redis / 零 MQ）**
   - **原子防重**：`transcode_jobs` 上建立局部唯一索引 `uq_gw_jobs_active_key (active_key) WHERE active_key IS NOT NULL`，同一 `(bucket, etag, mode)` 并发入队严格只建 1 条活跃任务；任务完结将 `active_key` 置 `NULL` 保留审计历史且不阻塞后续重转。
   - **并发原子抢单**：Worker 使用单条 `WITH ... SELECT ... FOR UPDATE SKIP LOCKED UPDATE ... RETURNING` CTE 抢单，多台 Worker 并发拉取零锁竞争、零重复执行。
   - **心跳租约 + Fencing 防脑裂**：Worker 每 `10s` 刷新 `lease_until = NOW() + 45s` 并附带 `WHERE id = $1 AND worker_id = $2 AND status = 'running'`；若因网络分区失去租约或被 `DELETE /api/derived` 取消，心跳返回 `owned=false` 后立即中止本机 `ffmpeg`。
   - **宕机自动故障转移**：存活 Worker 每 15s 巡检 `status='running' AND lease_until < NOW()`，未超最大重试次数（默认 3 次）自动重置为 `queued` 由健康节点接管重跑；超过上限标为 `failed` 并擦除凭据。
   - **多编码并发写入保护**：`PGStore.UpdateStreamState` 采用行级 `SELECT ... FOR UPDATE` 事务，确保不同 Worker 同时转码同一视频的 `h264` 与 `h265` 时不会覆盖彼此的 `streams_json`。
3. **凭据零明文落盘（域分离 AES-256-GCM）**
   - `POST /api/transcode` 用独立 AAD（`s3gw-job-cred-v1`）加密 `{ak, sk, bucket, exp}` 写入 `transcode_jobs.cred_cipher`（不能冒充 Play Token 使用）。
   - Worker 仅在内存解密，任务完成或最终失败时立即将 `cred_cipher` 置空擦除。
4. **发版零中断（优雅排空）**
   - API 节点：LB 逐台摘流滚动重启，业务零感知。
   - Worker 节点：收到 `SIGTERM` 立即停止抢新单，等待正在运行的 `ffmpeg` 完成后再退出（配合 systemd `TimeoutStopSec=1800`）。

---

## 2. 多编码与自定义分辨率策略

| `mode` | 编码器（纯 CPU） | 桶内目录 | 特征 |
| :--- | :--- | :--- | :--- |
| **`h264`**（默认） | `libx264`（`veryfast`, High） | `.stream-media/{etag}/cmaf/` | 全端兼容 |
| **`h265`** | `libx265`（`veryfast`, `pools=N`） | `.stream-media/{etag}/cmaf_h265/` | 省 ~35% 码率，写 `-tag:v hvc1` 并规范化 `hvc1.1.6.L120.90` |
| **`remux`** | `-c:v copy`（零重编） | `.stream-media/{etag}/cmaf_remux/` | 仅支持 `original` 原画，秒级无损封装 |

- **自选分辨率**：`{original(原画), 1080p, 720p, 360p}` 任选 1~4 档，自动防上采样、自动同高度去重；更换组合无需传 `force` 自动覆盖重编。
- **播放决策（`POST /api/play`）**：业务方直接指定 `codec: "h264" | "h265" | "remux"` 精准匹配；省略时有已就绪转码流优先走 `cmaf`，否则源片可播走 `direct` 原画直通。

---

## 3. 核心接口一览（`/docs` & `/openapi.json`）

管理接口由**业务方后端**调用，Header 携带 `X-S3-Access-Key`、`X-S3-Secret-Key`：

| 方法与路径 | 说明 | 核心入参 / 响应 |
| :--- | :--- | :--- |
| `GET /docs` | 分接口独立 Tab 调试台（每接口独立响应面板 + 内置本地 Shaka Player） | HTML |
| `GET /openapi.json` | OpenAPI 3.0.3 规范 | JSON |
| `GET /api/health` | API 节点探活（DB 异常返 `503`），含 `role`、`node_id`、`db_backend`、`queue` | JSON |
| `GET /healthz`（Worker 端口） | Worker 节点探活（排空或 DB 异常返 `503`），含 `active_jobs`、`draining` | JSON |
| `POST /api/play` | 懒探测 + 播放地址签发（直接指定 `codec`） | 入：`{ bucket, object_key, codec?, viewer_id?, ttl_sec? }`<br>出：`{ mode, active_codec, direct_url, dash_url, hls_url, streams, thumb_url, subtitles, media, progress }` |
| `POST /api/transcode` | 写入 PG 分布式队列（`active_key` 防重） | 入：`{ bucket, object_key, mode?, resolutions?, force? }`<br>出：`202` + `{ id, job_id, mode, status, resolved_resolutions, renditions }` |
| `POST /api/transcode/status` | 查询实时进度与执行中 `worker_id` + 全量 `streams` | 入：`{ bucket, object_key, mode? }` |
| `DELETE /api/derived` | 清理 `.stream-media/{etag}/`（全清或按编码）并取消进行中的活跃任务 | 入：`{ bucket, object_key?, etag?, mode?: "all"\|"h264"\|"h265"\|"remux" }` |
| `POST /api/progress` | 按 `viewer_id` 保存观看断点 | 入：`{ bucket, object_key, viewer_id?, position, duration }` |
| `GET /api/p/{token}/{path...}` | 终端无状态 CMAF / 字幕 / 封面代理数据面（全网关节点通用） | HTTP 200/206 + 1 年强缓存 |

---

## 4. 部署拓扑与隔离说明

### 4.1 测试集群高可用部署（旧服务 `:8080` 与 `:7000` 保持完全不动）
- **旧服务（不动）**：`10.19.1.93:8080`（`/opt/s3-stream-media`）、`10.19.1.93:7000`（现有 SeaweedFS S3 LB）
- **主备 Nginx + Keepalived 统一 VIP 入口**：**`http://10.19.1.99:8088`**（`/docs` 在线文档；`10.19.1.92:8088` 主 priority 110 / `10.19.1.93:8088` 备 priority 100，单播 VRRP）
- **共享 PostgreSQL**：`10.19.1.91:5432`（库名 `vod`）
- **双活无状态网关（`--role=api`）**：
  - `Gateway-1`：`10.19.1.93:8090`（`s3-stream-gateway.service`）
  - `Gateway-2`：`10.19.1.92:8090`（`s3-stream-gateway-api.service`）
- **双节点弹性 Worker（`--role=worker`）**：
  - `Worker-1`：`10.19.1.93`（`s3-stream-gateway-worker.service`，健康探针 `:8095/healthz`）
  - `Worker-2`：`10.19.1.92`（`s3-stream-gateway-worker.service`，健康探针 `:8095/healthz`）
- **高可用演练验收报告**：详见 [HA-ACCEPTANCE-REPORT.md](HA-ACCEPTANCE-REPORT.md) 与自动化演练脚本 [scripts/ha_chaos_test.mjs](../scripts/ha_chaos_test.mjs)（全部 6 项故障演练已通过）。

### 4.2 生产集群建议（40C / 126GB × 8→16 物理机）
- **网关层**：任选 2~3 台部署 `--role=api`，前端挂 Nginx / HAProxy VIP 探活 `/api/health`。
- **Worker 层**：在 8→16 台物理机上部署 `--role=worker`，每台配置 `CPUQuota=1600%`、`MemoryMax=16G`、`TRANSCODE_CONCURRENCY=2`、`FFMPEG_THREADS=6`、`TRANSCODE_TMP_DIR=/dev/shm/s3cmaf`，线性提供 **16→32 路并发转码**。
