# S3 Stream Gateway 接入需求与高可用架构文档（v3.2 HA 生产加固版）

| 文档属性 | 内容 |
| :--- | :--- |
| **文档版本** | **v3.2**（Go `1.27.5` · 无状态 API + 弹性 Worker 解耦 · PostgreSQL 分布式队列 · H.264/H.265/Remux · 纵深安全与 Prometheus 可观测性） |
| **核心定位** | 在现有 SeaweedFS S3 之上旁路部署高可用流媒体服务（单一零 CGO Go 二进制 `--role=api\|worker\|all`，约 17 MB） |
| **已有系统改动量** | **自研控制台前端 0 改动、自研控制台后端 0 改动、SeaweedFS 存储内核 0 改动** |
| **外部依赖** | 复用现有 **PostgreSQL 12+**（仅 3 张小表兼作元数据与分布式队列）；**零 Redis、零 RabbitMQ/Kafka、零外网 CDN** |
| **权限与安全模型** | 管理接口由业务方后端带自有 S3 `AK/SK` 直调（写/删操作先校验 S3 写权限再改 DB/入队）；播放令牌与任务凭据采用 **HKDF-SHA256 双子密钥 + 双 AAD** AES-256-GCM 隔离，支持 `PLAY_TOKEN_SECRETS` 多 `kid` 零停机轮换与 `MAX_PLAY_TTL`（默认 4h）封顶；FFmpeg/ffprobe 强制协议与容器白名单防 SSRF；数据面后缀白名单 + `nosniff` + 禁脚本 CSP（`default-src 'none'; media-src 'self'...`）防存储型 XSS |
| **高可用与扩展性** | API 网关彻底无状态（多活任意扩）；Worker 持久层无状态（`FOR UPDATE SKIP LOCKED` 抢单 + `(id, worker_id, attempt, status='running')` 强 fencing + 心跳失联自我熔断 + `SIGTERM` 优雅排空，8→16 台 40C 物理机线性扩展） |
| **视频流路径** | **原画直通 (`direct_url`) 直连 S3 LB（HTTP 206，不过网关）**；**CMAF 流 (`dash_url / hls_url`) 经任意无状态网关 `/api/p/{token}/*` 代理转发**（不可变分片 1 年 `immutable` + 版本化子目录，清单 `max-age=300`） |

> 交互式可视化架构图见同目录 [architecture.html](architecture.html)；完整技术白皮书与现有 S3 嫁接指南见 [TECHNICAL-OVERVIEW.md](TECHNICAL-OVERVIEW.md)。

---

## 1. 高可用解耦架构（v3.2）

```mermaid
flowchart LR
    BizApp["业务方后端 + 终端播放器"]
    LB["高可用 HTTPS LB (SLB / Nginx, /api/p/ 禁写访问日志)"]
    subgraph API["无状态网关集群 --role=api (2~N 台, 共享 PLAY_TOKEN_SECRETS)"]
        GW1["Gateway-1 (:8090, /metrics, 限流 + ffprobe 负缓存)"]
        GW2["Gateway-2 (:8090, /metrics, 限流 + ffprobe 负缓存)"]
    end
    PG["PostgreSQL 共享底座 (3 张表: media_items / watch_progress / transcode_jobs)"]
    subgraph WK["弹性转码集群 --role=worker (2~16 台 40C 物理机)"]
        W1["Worker-1 (:8095 /healthz & /metrics, 白名单限核 ffmpeg)"]
        W2["Worker-2..N (:8095 /healthz & /metrics, 延迟 GC & 优雅排空)"]
    end
    S3["现有 SeaweedFS S3 集群 :8333 (IAM 门禁 + 业务方自有 Bucket)"]

    BizApp -->|HTTPS| LB
    LB --> GW1
    LB --> GW2
    GW1 --> PG
    GW2 --> PG
    GW1 -->|IAM 校验 / 代理 CMAF| S3
    GW2 -->|IAM 校验 / 代理 CMAF| S3
    PG -->|FOR UPDATE SKIP LOCKED| W1
    PG -->|FOR UPDATE SKIP LOCKED| W2
    W1 -->|拉源校验 ETag & 原子发布 r_rev| S3
    W2 -->|拉源校验 ETag & 原子发布 r_rev| S3
    BizApp -.->|原画直通 direct_url (206 直连, 不过网关)| S3
```

### 1.1 高可用与安全关键机制
1. **API 网关彻底无状态（`--role=api`）**
   - 全集群共享 `PLAY_TOKEN_SECRET`（≥32 字符）或 `PLAY_TOKEN_SECRETS="k2:...,k1:..."` 多密钥环，支持零停机密钥轮换与 `v1/v2` 热升级平滑过渡，无需 Session 粘性。
   - 内置 64KB 请求体限制、按 AK 令牌桶限流（`RATE_LIMIT_RPS/BURST`）、`ffprobe` 并发信号量（`PROBE_CONCURRENCY=4`）+ 60s 失败负缓存、后台抽帧并发限流与去重、全局 panic 恢复。
   - `GET /api/health` 实时检查 PostgreSQL 连通性（异常自动返回 `503`），默认不回显内网 S3 Endpoint；`GET /metrics` 暴露 Prometheus 指标；结构化 JSON 访问日志自动脱敏 `/api/p/[redacted]/...` 与 AK 原文。
2. **PostgreSQL 分布式任务队列（零 Redis / 零 MQ）**
   - **原子防重与租户配额**：`transcode_jobs` 建立局部唯一索引 `uq_gw_jobs_active_key` 保证同一 `(bucket, etag, mode)` 最多 1 条活跃任务；单租户桶受 `TENANT_MAX_ACTIVE_JOBS`（默认 4）配额保护，防单租户打满集群。
   - **并发原子抢单**：Worker 使用 `WITH ... SELECT ... FOR UPDATE SKIP LOCKED UPDATE ... RETURNING` CTE 原子抢单，多台 Worker 并发零阻塞、零双领。
   - **`attempt` 级强 Fencing + 断网自熔断**：`HeartbeatJob`、`CompleteJob`、`FailJob` 全部以 `WHERE id = $1 AND worker_id = $2 AND attempt = $3 AND status = 'running'` 为条件，彻底杜绝同节点多槽位失锁覆盖；心跳持续 DB 报错超过 `JobLeaseDuration`（45s）自动自我熔断中止 `ffmpeg`。
   - **宕机自动故障转移**：存活 Worker 每 15s 巡检 `status='running' AND (lease_until IS NULL OR lease_until < NOW())`，未超重试上限（默认 3 次）自动重入队由同伴接管；超限标 `failed` 并擦除 `cred_cipher`。
   - **多编码并发写入保护**：`UpdateStreamState` 采用事务内 `SELECT ... FOR UPDATE` 行锁合并，并发完成 `h264` 与 `h265` 互不覆盖。
3. **版本化原子发布与延迟 GC**
   - 转码前后校验源对象 ETag 一致性，防止排队期间同名覆盖造成内容错配。
   - 产物写入全新不可变版本子目录 `.stream-media/{etag}/{mode}/r_<rev>/`，先传 `.m4s` 分片、最后传 `.mpd/.m3u8` 清单；待 `CompleteJob` 与 DB 指针切换成功后，再延迟 `OLD_REV_GC_DELAY=10m`（2 倍 300s 清单缓存 TTL）异步回收旧版本，确保在播观众零 404 且彻底消除与 1 年 `immutable` 缓存的冲突。
4. **凭据加密隔离与防 SSRF**
   - HKDF-SHA256 从主密钥派生两套相互独立的 256-bit AES 子密钥并叠加不同 GCM AAD（`s3gw-play-token-v2` / `s3gw-job-cred-v2`）；`cred_cipher` 仅在 Worker 内存解密，任务终态立即 SQL 置空。
   - `ffprobe`、`ffmpeg` 转码、抽帧及单遍多轨字幕抽取全部强制 `-protocol_whitelist http,https,tcp,tls` 与主流容器 `-format_whitelist`，彻底阻断恶意 HLS/concat 内网 SSRF。
5. **发版零中断（优雅排空）**
   - API 节点：LB 逐台滚动重启，实测业务 0 报错（`proxy_next_upstream` 毫秒级透明切流）。
   - Worker 节点：systemd 配置 `KillMode=mixed` + `TimeoutStopSec=1800`，收到 `SIGTERM` 立即停止抢新单、`/healthz` 返回 `503 (draining=true)`，等手头 `ffmpeg` 完结后再退出（单任务执行超时 `JOB_EXEC_TIMEOUT=4h` 与 `DRAIN_TIMEOUT=30m` 独立解耦）。

---

## 2. 多编码与自定义分辨率策略

| `mode` | 编码器（纯 CPU） | 桶内目录 | 特征 |
| :--- | :--- | :--- | :--- |
| **`h264`**（默认） | `libx264`（`veryfast`, High） | `.stream-media/{etag}/cmaf/r_<rev>/` | 全端兼容 |
| **`h265`** | `libx265`（`veryfast`, `pools=N`） | `.stream-media/{etag}/cmaf_h265/r_<rev>/` | 省 ~35% 码率，写 `-tag:v hvc1` 并规范化 `hvc1.1.6.L120.90` |
| **`remux`** | `-c:v copy`（零重编） | `.stream-media/{etag}/cmaf_remux/r_<rev>/` | 仅支持 `original` 原画，秒级无损封装 |

- **自选分辨率**：`{original(原画), 1080p, 720p, 360p}` 任选 1~4 档，自动防上采样、自动同高度去重；更换组合或 `force: true` 时发布至全新 `r_<rev>/` 目录。
- **播放决策（`POST /api/play`）**：业务方直接指定 `codec: "h264" | "h265" | "remux"` 精准匹配；省略时有已就绪转码流优先走 `cmaf`，否则源片可播走 `direct` 原画直通。

---

## 3. 核心接口一览（`/docs` & `/openapi.json`）

管理接口由**业务方后端**调用，Header 携带 `X-S3-Access-Key`、`X-S3-Secret-Key`：

| 方法与路径 | 说明 | 核心入参 / 响应 |
| :--- | :--- | :--- |
| `GET /docs` | 分接口独立 Tab 调试台（内置本地 Shaka Player，生产可设 `DOCS_ENABLED=false` 关闭） | HTML |
| `GET /openapi.json` | OpenAPI 3.2.0 规范 | JSON |
| `GET /api/health` | API 节点探活（DB 异常返 `503`），默认脱敏内网 S3 地址 | JSON |
| `GET /metrics` | Prometheus / OpenMetrics 指标（API `:8090/metrics`、Worker `:8095/metrics`） | `text/plain` |
| `GET /healthz`（Worker 端口） | Worker 节点探活（排空或 DB 异常返 `503`），含 `active_jobs`、`draining` | JSON |
| `POST /api/play` | 懒探测 + 播放地址签发（`ttl_sec` 受 `MAX_PLAY_TTL` 封顶） | 入：`{ bucket, object_key, codec?, viewer_id?, ttl_sec? }`<br>出：`{ mode, active_codec, direct_url, dash_url, hls_url, streams, thumb_url, subtitles, media, progress }` |
| `POST /api/transcode` | 先验 S3 写权限与租户配额，再写入 PG 分布式队列（`active_key` 防重） | 入：`{ bucket, object_key, mode?, resolutions?, force? }`<br>出：`202` + `{ id, job_id, mode, status, resolved_resolutions, renditions }` |
| `POST /api/transcode/status` | 查询实时进度与执行中 `worker_id` + 全量 `streams` | 入：`{ bucket, object_key, mode? }` |
| `DELETE /api/derived` | 先验 S3 删除/写权限再改 DB：清理 `.stream-media/{etag}/` 并取消活跃任务 | 入：`{ bucket, object_key?, etag?, mode?: "all"\|"h264"\|"h265"\|"remux" }` |
| `POST /api/progress` | 按 `viewer_id` 保存观看断点 | 入：`{ bucket, object_key, viewer_id?, position, duration }` |
| `GET/HEAD /api/p/{token}/{path...}` | 终端无状态 CMAF / 字幕 / 封面数据面（后缀白名单 + `nosniff` + 禁脚本 CSP） | 分片 `1y immutable`、清单 `300s` |

---

## 4. 跨浏览器支持矩阵与前端接入规范

本服务一次 CMAF 转码同时产出 `dash_url`（`manifest.mpd`）与 `hls_url`（`master.m3u8`），共用同一组 fMP4 `.m4s` 分片（代理层统一返回 `Content-Type: video/mp4`），并在转码发布前自动对 HLS 清单执行 Apple RFC 8216 规范化（`master.m3u8` 补齐 `#EXT-X-INDEPENDENT-SEGMENTS` 与 `AUTOSELECT=YES`；含 `#EXT-X-MAP` 的 `media_*.m3u8` 升级至 `#EXT-X-VERSION:7` 并声明 `#EXT-X-PLAYLIST-TYPE:VOD`）。

| 终端 / 浏览器 | 推荐协议与播放器 | H.264 | H.265 (HEVC) | 接入与兼容注意事项 |
| :--- | :--- | :--- | :--- | :--- |
| **Chrome / Edge**（Chromium） | `dash_url`（Shaka Player / `dash.js`）或 `hls_url`（`hls.js`） | 完全支持 | Chrome 107+ / Edge（需系统硬件解码支持） | **不能**在地址栏或原生 `<video src>` 直接打开 `.mpd` / `.m3u8`，必须由前端 MSE 播放器加载；未检测到 HEVC 硬解时回退 `h264`。 |
| **Firefox** | `dash_url`（Shaka Player / `dash.js`）或 `hls_url`（`hls.js`） | 完全支持 | 多数环境不支持 | 同样不支持原生播放 `.mpd` / `.m3u8`，必须使用 MSE 播放器，且业务侧需始终保留 **H.264 兜底**。 |
| **macOS Safari** | `hls_url`（原生 `<video src>`）或 Shaka DASH | 完全支持 | 完全支持（`hvc1` 硬解） | 原生支持 fMP4 HLS；若前端需要手动锁分辨率可切 Shaka DASH，否则直接 `<video src={hls_url}>` 最稳。 |
| **iOS / iPadOS Safari** | `hls_url`（原生 `<video src>`） | 完全支持 | 完全支持（`hvc1` 硬解） | 必须走 `hls_url` 原生播放，并在 `<video>` 标签添加 `playsinline webkit-playsinline` 避免被系统强制弹出全屏。 |
| **360 浏览器**（极速 X / 安全浏览器） | `dash_url`（Shaka）或 `hls_url`（`hls.js`） | 完全支持（必留兜底） | 极速 X 新核视硬解支持；老版安全浏览器 Chromium 86 不支持 | 1）内网 IP 访问易回退 IE/Trident 兼容核，业务页 `<head>` 顶部须声明强制极速核 `<meta>`（见下方）；<br>2）`<video>` 建议添加 `disablePictureInPicture controlsList="nodownload"` 避免 360 视频悬浮窗/嗅探抢占控制栏；<br>3）前端脚本保持 ES2020 语法兼容，避免破坏安全浏览器 Chromium 86。 |
| **Android / iOS 原生 App** | Android：`ExoPlayer / Media3`（DASH / HLS）<br>iOS：`AVPlayer`（`hls_url`） | 完全支持 | 支持（依赖设备硬解） | 直接透传 `POST /api/play` 返回的短期 `dash_url` / `hls_url` / `direct_url`，端侧无需保存 S3 AK/SK。 |

### 4.1 业务页 360 极速模式与 `<video>` 推荐声明

```html
<!-- 置于业务页面 <head> 顶部，防止 360 浏览器访问内网 IP 时回退 IE/Trident 内核 -->
<meta name="renderer" content="webkit" />
<meta name="force-rendering" content="webkit" />
<meta http-equiv="X-UA-Compatible" content="IE=edge,chrome=1" />

<!-- 播放器元素推荐属性（兼容 iOS 内联播放、微信 X5 及抑制 360 悬浮嗅探干扰） -->
<video controls playsinline webkit-playsinline x5-playsinline disablePictureInPicture controlsList="nodownload"></video>
```

> **存量历史视频说明**：网关 `/api/p/{token}/*` 保持纯二进制透传。`.m4s` 的 `Content-Type: video/mp4` 在代理层统一覆写，对存量对象**立即生效**；历史已转码的 `.m3u8` 若在 Safari 下因旧版 `#EXT-X-VERSION:6` 出现异常，可对该对象带 `"force": true` 重新调用一次 `POST /api/transcode` 刷新清单。

---

## 5. 部署拓扑与生产建议

### 5.1 测试集群高可用部署（全节点已滚动热更新至 `v3.2`，旧服务不动）
- **旧服务（不动）**：`10.19.1.93:8080`（`/opt/s3-stream-media`）、`10.19.1.93:7000`（现有 SeaweedFS S3 LB）
- **Nginx LB 入口**：`10.19.1.92:8088`、`10.19.1.93:8088`（`keepalived` / VIP `10.19.1.99` 已按要求关闭停用）
- **共享 PostgreSQL**：`10.19.1.91:5432`（库名 `vod`）
- **双活无状态网关（`--role=api`，`v3.2`）**：`10.19.1.92:8090`（`api-92`）、`10.19.1.93:8090`（`api-93`）
- **双节点弹性 Worker（`--role=worker`，`v3.2`）**：`10.19.1.92:8095`（`worker-92`）、`10.19.1.93:8095`（`worker-93`）
- **高可用与热更新验收报告**：详见 [HA-ACCEPTANCE-REPORT.md](HA-ACCEPTANCE-REPORT.md) 与 [scripts/ha_chaos_test.mjs](../scripts/ha_chaos_test.mjs)。

### 5.2 生产集群建议（40C / 126GB × 8→16 物理机）
- **入口层**：通过企业 HTTPS SLB / Nginx（TLS 1.2+，对 `/api/p/` 关闭访问日志、限制 `/metrics` 仅监控网段拉取、配置 `limit_req/limit_conn`）转发至无状态 API 集群。
- **网关层**：2~3 台 `--role=api`（生产配置 `DOCS_ENABLED=false`、明确 `CORS_ALLOWED_ORIGINS`、`PUBLIC_BASE_URL=https://...`、PG 启用 `sslmode=verify-full`）。
- **Worker 层**：8→16 台 `--role=worker`，每台 `CPUQuota=1600%`、`MemoryMax=16G`（EL8+）/ `MemoryLimit=16G`（EL7）、`TRANSCODE_CONCURRENCY=2`、`FFMPEG_THREADS=6`；**注意**：`/dev/shm` tmpfs 计入 cgroup 内存限额，若存在 >1h 的 4K 长视频转码，建议将 `TRANSCODE_TMP_DIR` 指向本地高速 NVMe 盘而非 `/dev/shm`。
