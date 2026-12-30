# S3 Stream Gateway (v3.2 HA)

面向 **多租户 SeaweedFS S3 生产集群** 的高可用、可横向扩展流媒体伴生网关（零 CGO 单二进制、零 Redis、零 MQ、零控制台改造）。

同一份 Go 二进制支持 **`--role=api | worker | all`** 三种角色：
- **`--role=api`（无状态网关集群）**：任意多活、共用 `PLAY_TOKEN_SECRET` / `PLAY_TOKEN_SECRETS`、挂 LB 自动探活摘流；
- **`--role=worker`（弹性转码集群）**：在 8→16 台 40C 物理机上横向扩展，通过 PostgreSQL `FOR UPDATE SKIP LOCKED` 原子抢单、10s 心跳续租、宕机自动故障转移、发版优雅排空；
- **`--role=all`（单机模式）**：兼容本地零依赖 SQLite 快速验证。

## 核心特性

- **高可用与横向扩展（零 Redis / 零 MQ）**：
  - 复用现有高可用 **PostgreSQL**（仅 3 张极简表：`media_items`、`watch_progress`、`transcode_jobs`）同时承载媒体元数据与分布式任务队列。
  - **并发防重**：`transcode_jobs` 局部唯一索引 `active_key` 从数据库内核层面保证同一 `(bucket, etag, mode)` 最多 1 条活跃任务。
  - **心跳租约 + Fencing 防脑裂**：Worker 每 10s 续期租约（默认 45s），心跳持续 DB 失联超租约时自动熔断自停；`HeartbeatJob` / `CompleteJob` / `FailJob` 全部以 `(id, worker_id, attempt, status='running')` 强条件更新，彻底杜绝同节点多槽位失锁误写；源对象转码前后校验 ETag 防同名覆盖错配。
  - **零中断滚动发版与版本化延迟 GC**：API 节点 LB 摘流滚动升级；Worker 收到 `SIGTERM` 优雅排空（`JOB_EXEC_TIMEOUT=4h` 与 `DRAIN_TIMEOUT=30m` 解耦）；产物写入不可变版本子目录 `{mode}/{rev}/`，先传分片后传清单，切换 DB 指向后再延迟 `OLD_REV_GC_DELAY=10m`（2 倍清单缓存）异步回收旧版。
  - **纵深安全、防 SSRF 与多密钥轮换**：主密钥强制 ≥32 字符并经 **HKDF-SHA256** 派生双独立子密钥 + 双 AAD；支持 `PLAY_TOKEN_SECRETS=k2:...,k1:...` 多密钥环零停机轮换与 `MAX_PLAY_TTL` 上限；`ffprobe` / `ffmpeg` 强制协议与容器白名单（防恶意 HLS/concat SSRF）；`DELETE /api/derived` 与 `POST /api/transcode` 先校验 S3 写/删权限再操作 DB/队列；数据面扩展名白名单 + 强制 MIME + `nosniff` + 禁脚本 CSP（`default-src 'none'; media-src 'self'...`）；内置按 AK 限流、单租户转码配额、`ffprobe` 并发上限与 60s 负缓存。
  - **内置可观测性与 CI**：零依赖 Prometheus `/metrics`（API & Worker 均支持）、自动脱敏 `/api/p/[redacted]/...` 的结构化 JSON 访问日志与 `X-Request-ID`，配套 GitHub Actions CI（Go `1.27.5`、真实 Postgres 16 队列并发测试、`-race`、`staticcheck`、`govulncheck` 0 漏洞）。
- **多编码共存 + 自由分辨率选择**：
  - 支持 **`h264`**、**`h265`**（省 ~35% 码率 + RFC 6381 `hvc1.1.6.L120.90`）与 **`remux`**（无损封装，仅原画）分目录共存（`cmaf/`、`cmaf_h265/`、`cmaf_remux/`）。
  - 支持自由选择 **`{original(原画), 1080p, 720p, 360p}`** 任意 1~4 档，自动防上采样与去重。
  - `POST /api/play` 由业务方直接指定 `codec: {h264, h265, remux}`（省略时有转码优先、否则原画直通）。
- **双路径数据面**：
  - **原画直通（`direct_url`）**：终端持短期 S3 Presigned GET 直连 SeaweedFS `:8333`（HTTP 206，不过网关）。
  - **CMAF 流（`dash_url` / `hls_url`）**：无状态 AES-256-GCM 令牌 `/api/p/{token}/*` 经任意网关节点代理拉流，全节点互认、AK/SK 吊销秒失效；不可变分片（`.m4s/.jpg/.vtt`）1 年 `immutable` 强缓存（版本化子目录防冲突），清单（`.mpd/.m3u8`）`max-age=300`。
- **内置离线文档与分接口调试台**：`/docs`（内置本地 `shaka-player.compiled.js`、6 个接口独立 Tab 配置与独立响应面板、多编码卡片含 `worker_id`、清晰度 ABR/锁档试播）与 `/openapi.json`。

---

## 快速启动

### 1. 高可用解耦部署（生产 / 多节点推荐）
所有 `api` 与 `worker` 节点共用同一份 PostgreSQL 与同一把 `PLAY_TOKEN_SECRET`：

```bash
export DATABASE_URL="postgres://<user>:<password>@<pg-host>:5432/vod?sslmode=verify-full"
export PLAY_TOKEN_SECRET="<openssl rand -hex 32 生成的全集群共享密钥（>=32 字符）>"
# 或启用多密钥环平滑轮换：export PLAY_TOKEN_SECRETS="k2:<new64hex>,k1:<old64hex>"
export S3_ENDPOINTS="http://<s3-node-1>:8333,http://<s3-node-2>:8333"
export S3_PUBLIC_ENDPOINT="https://<your-s3-public-lb>"
export PUBLIC_BASE_URL="https://<your-stream-gateway-domain>"
export DOCS_ENABLED="false" # 生产环境建议关闭在线调试台

# 在 2~N 台网关节点启动无状态 API
./s3-stream-gateway --role=api

# 在 2~16 台计算节点启动弹性 Worker（带独立 /healthz 与 /metrics 探针）
WORKER_HEALTH_ADDR=:8095 TRANSCODE_CONCURRENCY=2 FFMPEG_THREADS=6 ./s3-stream-gateway --role=worker
```

systemd 与主备 Nginx / Keepalived 模板见 [deploy/s3-stream-gateway-api.service](deploy/s3-stream-gateway-api.service)、[deploy/s3-stream-gateway-worker.service](deploy/s3-stream-gateway-worker.service) 与 [deploy/nginx-ha/](deploy/nginx-ha/)；自动化高可用故障演练见 [scripts/ha_chaos_test.mjs](scripts/ha_chaos_test.mjs) 与 [docs/HA-ACCEPTANCE-REPORT.md](docs/HA-ACCEPTANCE-REPORT.md)。

### 2. 单机快速启动（本地开发 / SQLite 零依赖）
```bash
cp .env.example .env
go run ./cmd/gateway --role=all
```

### 3. 交叉编译 Linux x86_64 单二进制（零 CGO）
```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/s3-stream-gateway ./cmd/gateway
```

---

## 核心 API 与文档

- **技术白皮书与 S3 嫁接指南**：[docs/TECHNICAL-OVERVIEW.md](docs/TECHNICAL-OVERVIEW.md)
- **架构图与详细说明**：[docs/architecture.html](docs/architecture.html) · [docs/PRD-seaweedfs-multitenant-integration.md](docs/PRD-seaweedfs-multitenant-integration.md)
- **在线文档与调试台**：`http://<gateway-host>:8090/docs` · `http://<gateway-host>:8090/openapi.json`
- **健康检查与指标探针**：API 节点 `GET /api/health` 与 `GET /metrics`；Worker 节点 `GET http://<worker-host>:8095/healthz` 与 `GET http://<worker-host>:8095/metrics`。

| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /api/health` | LB 探活接口（DB 异常返回 `503`），默认隐藏内网 S3 地址，返回角色、数据库状态与队列积压 |
| `GET /metrics` | Prometheus / OpenMetrics 指标（请求量/延迟直方图、队列深度、探测计数、S3 错误与切备、限流拒绝） |
| `POST /api/play` | 懒探测（信号量限流 + 60s 负缓存）+ 播放地址签发：指定 `codec`（`h264` / `h265` / `remux`），`ttl_sec` 受 `MAX_PLAY_TTL` 封顶 |
| `POST /api/transcode` | 先校验写权限与租户活跃任务配额，再原子写入 PG 分布式队列（`active_key` 防重，返回 `job_id` 与 `renditions`） |
| `POST /api/transcode/status` | 查询转码进度（任何网关节点可读实时进度与执行中的 `worker_id`） |
| `DELETE /api/derived` | 先验证 S3 删除/写权限再操作 DB：清理 `{bucket}/.stream-media/{etag}/`（`all` 或单一编码）并取消该编码活跃任务 |
| `POST /api/progress` | 按 `viewer_id` 保存终端用户观看断点 |
| `GET/HEAD /api/p/{token}/{path...}` | 无状态 CMAF / 字幕 / 封面数据面（后缀白名单 + 强制 MIME + `nosniff` + 禁脚本 CSP，全网关节点通用） |
