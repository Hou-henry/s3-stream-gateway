# S3 Stream Gateway (v3.2 HA) 技术架构与现有 S3 嫁接指南

> 本文档面向平台架构师、运维工程师与业务接入研发，系统介绍 **S3 Stream Gateway (v3.2)** 的底层技术栈与全部依赖、高可用解耦架构、纵深安全与可观测性设计、核心业务与容灾流程，以及如何以**零数据迁移、零控制台改造、零 Redis/MQ 依赖**的方式将其嫁接到任意现有标准 S3 对象存储集群上。

---

## 1. 项目定位与核心设计哲学

**S3 Stream Gateway** 是一个面向多租户 S3 对象存储（如 SeaweedFS S3、MinIO、Ceph RGW、AWS S3 等）的**旁路伴生流媒体网关**。它不接管原始对象的上传、列桶、计费与 IAM 体系，而是直接贴在现有 S3 集群旁边，为桶内视频对象赋予现代化流媒体点播能力：

- **零迁移、同桶存储**：原视频位置与上传链路完全不变；所有转码分片、字幕、封面统一写入原桶隐藏前缀 `{bucket}/.stream-media/{etag}/`，自然沿用原有容量统计与水位线告警体系。
- **零凭据池、纯透传鉴权**：网关不保存租户主账号、不建独立权限表；管理接口随请求透传租户 `X-S3-Access-Key` / `X-S3-Secret-Key` 由底层 S3 IAM 实时校验，且写/删管理接口（`POST /api/transcode`、`DELETE /api/derived`）先验证 S3 写/删权限再操作数据库或入队。
- **单份二进制、三角色解耦**：同一份零 CGO Go 可执行文件（约 17 MB）通过 `--role=api | worker | all` 按需启动，兼顾单机 5 分钟验证与多节点弹性高可用。
- **极简中间件栈**：生产高可用仅复用一套共享 **PostgreSQL**（仅 3 张小表），同时承载媒体索引与分布式任务队列，彻底省去 Redis 与 Kafka/RabbitMQ 的部署维护成本。

---

## 2. 底层技术栈与完整依赖清单

### 2.1 编译与运行基座

| 层级 | 技术选型 | 关键说明 |
| :--- | :--- | :--- |
| 开发语言 | **Go 1.27.5**（`go.mod` / `Dockerfile` / CI 三处统一对齐） | 编译期启用 `CGO_ENABLED=0` + `-trimpath -ldflags="-s -w"`，产出约 **17 MB** 静态单二进制，零动态链接库依赖，通过 `govulncheck` **0 漏洞**校验 |
| Web 框架与路由 | **Go 标准库 `net/http`**（方法与路径参数路由） | 零第三方 Web 框架；内置 64KB `MaxBytesReader`、全局 panic 恢复、按 AK 令牌桶限流、Prometheus `/metrics` 与脱敏 JSON 访问日志 |
| 加密与安全原语 | **Go 标准库 `crypto/aes`、`crypto/cipher`、`crypto/hmac`、`crypto/sha256`** | 实现标准 **RFC 5869 HKDF-SHA256** 双独立子密钥派生 + 双 AAD **AES-256-GCM** 认证加密，支持多 `kid` 密钥环零停机轮换 |
| 静态资源内嵌 | **Go 标准库 `embed`（`//go:embed`）** | 将在线接口文档 `/docs`、OpenAPI 3.2.0 与 `shaka-player.compiled.js` 直接打进二进制，纯内网离线环境零外网 CDN 依赖（生产可设 `DOCS_ENABLED=false` 关闭） |

### 2.2 Go 直接依赖清单（来源：[go.mod](../go.mod)）

全部为纯 Go 实现（零 CGO），已升级至最新无已知漏洞版本：

| Go 模块 | 版本 | 承担职责 | 工程细节 |
| :--- | :--- | :--- | :--- |
| `github.com/aws/aws-sdk-go-v2`（含 `credentials`、`service/s3`、`smithy-go`） | `v1.51.2` / `s3 v1.119.3` / `smithy-go v1.33.0` | 标准 S3 客户端与 SigV4 预签名 | 复用全局 `http.Transport` 连接池（`MaxIdleConns=128`、`ResponseHeaderTimeout=30s`），内存中直接构造并按凭证哈希短缓存 5 分钟（零磁盘读取）；连续 3 次真传输故障自动切备并定时回切（排除客户端取消）；关闭强制校验和（`WhenRequired`）以兼容 SeaweedFS / MinIO / Ceph |
| `github.com/jackc/pgx/v5`（`stdlib` 驱动） | `v5.14.1` | 生产高可用 PostgreSQL 驱动 | 通过 `database/sql` 接入（`MaxOpenConns=25`、`MaxIdleConns=10`），支撑 `FOR UPDATE SKIP LOCKED` 原子抢单、行锁合并与 `attempt` 级 fencing |
| `modernc.org/sqlite` | `v1.64.0` | 单机开发/测试模式嵌入式数据库 | 纯 Go 转译版 SQLite（WAL 模式，重启自动重入队运行中任务），让 `--role=all` 零外部依赖秒启 |

### 2.3 外部运行时二进制依赖

| 组件 | 依赖节点角色 | 作用与核心参数 |
| :--- | :--- | :--- |
| **`ffprobe`** | `api`、`all` | 对 S3 内部短期 Presigned GET 发起 **HTTP Range 懒探测**（35s 超时），强制 `-protocol_whitelist http,https,tcp,tls` 与主流容器 `-format_whitelist` 防 SSRF；受并发信号量（`PROBE_CONCURRENCY=4`）与 60s 失败负缓存保护 |
| **`ffmpeg`** | `worker`、`all`（`api` 节点仅受限流异步抽帧使用） | **单遍双清单 CMAF 封装引擎**：`-f dash -hls_playlist 1 -hls_master_name master.m3u8`，同时产出 DASH 与 HLS 共用的 `.m4s` 分片；多轨字幕单遍抽取；全部命令强制协议与格式白名单；`nice -n 10` + `-threads` + 64KB 环形 stderr 缓冲避免压垮 cgroup 心跳或 OOM |
| **Linux `nice`**（可选） | `worker`、`all` | 以低调度优先级（`nice +10`）拉起 `ffmpeg`，保障高负载软编时 Go Worker 心跳与 `/healthz` 协程不被饿死 |

### 2.4 内置调试台、可观测性与生产基础设施栈

| 组件 | 作用 |
| :--- | :--- |
| **Shaka Player & `/docs`** | 内嵌 `shaka-player.compiled.js`（772 KB，Apache 2.0，归属声明见 [NOTICE](../NOTICE)）与零框架调试台 [docs.html](../internal/gateway/docs.html) |
| **Prometheus `/metrics` & JSON 访问日志** | 零外部依赖，API（`:8090/metrics`）与 Worker（`:8095/metrics`）原生暴露请求量/延迟直方图/队列深度/探测计数/S3 切备/限流拒绝指标；结构化 JSON 访问日志自动脱敏 `/api/p/[redacted]/...` 与 AK 原文并透传 `X-Request-ID` |
| **PostgreSQL 12+** | 复用高可用 PG 集群（生产推荐启用 `sslmode=verify-full`），仅 3 张表 |
| **HTTPS LB（Nginx / SLB / Ingress）** | 终止 TLS 1.2+，关闭 `proxy_buffering`，对 `/api/p/` 强制 `access_log off`（防令牌落盘），限制 `/metrics` 仅内网拉取，配置 `limit_req` / `limit_conn` |
| **systemd & GitHub Actions CI** | Worker 单元启用 `KillMode=mixed`、`TimeoutStopSec=1800`、`PrivateTmp=true`、`ProtectSystem=full`、`ProtectHome=true`；[ci.yml](../.github/workflows/ci.yml) 在每次提交自动跑 Postgres 16 队列 `-race` 测试、`staticcheck`、`govulncheck` 与静态编译 |

---

## 3. 系统架构详解

### 3.1 总体分层与高可用解耦架构

```mermaid
flowchart TB
    subgraph Clients["接入层 (业务方与终端播放器)"]
        Biz["业务方后端 (原有上传/列桶/删源走 S3)"]
        Player["终端播放器 (Browser Shaka / Safari HLS / 原生 video / App)"]
    end

    subgraph Edge["高可用 HTTPS 入口层 (SLB / Nginx LB)"]
        LB["HTTPS 负载均衡器 (TLS 1.2+, /api/p/ 禁日志, limit_req, proxy_buffering off)"]
    end

    subgraph APILayer["无状态 API 网关集群 (--role=api, 可任意横向多活)"]
        API1["API Node 1 (:8090, /metrics, 限流 & 探测负缓存)"]
        API2["API Node 2 (:8090, /metrics, 限流 & 探测负缓存)"]
    end

    subgraph StateLayer["共享状态层 (复用现有基础设施, 零 Redis/MQ)"]
        PG[("共享高可用 PostgreSQL - media_items / watch_progress / transcode_jobs")]
        S3[("现有 S3 对象存储集群 - 原视频 + 同桶 .stream-media 派生产物")]
    end

    subgraph WorkerLayer["弹性转码 Worker 集群 (--role=worker, 按算力横向扩展)"]
        W1["Worker 1 (白名单 ffmpeg + nice +10, :8095 /healthz & /metrics)"]
        W2["Worker 2..N (40C 物理机可扩展至 16 台, 延迟 GC)"]
    end

    Biz -->|"HTTPS 管理接口 (带租户 AK/SK 头)"| LB
    Player -->|"HTTPS CMAF 切片 GET /api/p/{token}/*"| LB
    Player -.->|"原画直通 HTTP 206 (直连 S3 LB, 不过网关)"| S3

    LB --> API1 & API2

    API1 & API2 <-->|"元数据读写 / 配额检查 / 原子入队"| PG
    API1 & API2 <-->|"IAM 写验权 / Range 代理 / Delimiter 列目录"| S3

    W1 & W2 <-->|"SKIP LOCKED 抢单 / attempt 级 Fencing / 租约回收"| PG
    W1 & W2 <-->|"校验 ETag 拉源 + 版本化原子发布 r_rev"| S3
```

### 3.2 三种运行角色与状态分布

| 运行角色 | 定位 | 强制依赖 | 是否有状态 | 扩缩容与容灾特征 |
| :--- | :--- | :--- | :--- | :--- |
| **`--role=api`** | 面向业务与终端的无状态 HTTP 网关 | `DATABASE_URL` + `S3_ENDPOINTS` + 共享密钥（≥32 字符） | **完全无状态** | 任意多活与滚动零中断升级；多 `kid` 密钥环全节点互认；LB 探活 `GET /api/health` |
| **`--role=worker`** | 后台异步转码计算节点 | `DATABASE_URL` + `S3_ENDPOINTS` + 共享密钥 + `ffmpeg` | **进程外无持久状态** | 独立 `:8095/healthz` 与 `/metrics`；`SIGTERM` 优雅排空手头任务；硬宕机 45s 租约超时由同伴接管 |
| **`--role=all`** | 单机合设（开发 / PoC 验证） | 无（默认自动生成本地 SQLite 与随机 64 位密钥） | 单机本盘状态 | 5 分钟快速联调，重启自动重入队未完成任务 |

### 3.3 双路径数据面与防 XSS 边界

1. **原画直通路径（`direct_url`，不过网关）**：
   - 满足原生播放条件的 MP4（8-bit `h264` + `aac/mp3/opus`）或 WebM（`vp8/vp9/av1` + `opus/vorbis`）在未指定转码流时，返回 `S3_PUBLIC_ENDPOINT` 签发的短期 Presigned GET，终端 `<video>` 直连 S3（HTTP `206`），零视频带宽消耗网关。
2. **CMAF 自适应码率路径（`dash_url` / `hls_url`，经无状态网关代理）**：
   - 网关签发无状态令牌路径 `/api/p/{token}/{mode}/r_<rev>/manifest.mpd`，任意 API 节点内存解密后直接拉取内网 S3 分片并 `io.Copy` 转发（`HEAD` 走轻量的 `HeadObject`）。
   - **纵深安全边界**：严格放行白名单后缀（`.mpd/.m3u8/.m4s/.mp4/.vtt/.jpg/.jpeg`，其余直接返回 `404` 不触 S3），**绝不信任 S3 对象 `Content-Type`**，强制下发网关 MIME + `X-Content-Type-Options: nosniff` + 禁脚本 CSP（`default-src 'none'; media-src 'self'; img-src 'self'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'`），既彻底阻断同源存储型 XSS，又避免 `sandbox` 破坏浏览器直接打开 `video/mp4` / `master.m3u8` 媒体页。
   - **分层缓存策略**：不可变分片（`.m4s/.jpg/.vtt`）下发 `Cache-Control: public, max-age=31536000, immutable`（配合独立版本子目录 `r_<rev>/` 彻底无缓存冲突），清单（`.mpd/.m3u8`）下发 `Cache-Control: public, max-age=300`。

### 3.4 HKDF-SHA256 多密钥环 + AAD 域分离安全模型（[token.go](../internal/gateway/token.go)）

全集群强制配置长度 **≥32 字符** 的主密钥，支持单密钥（`PLAY_TOKEN_SECRET`）或**多密钥环零停机轮换**（`PLAY_TOKEN_SECRETS="k2:<new>,k1:<old>"`，首个 `kid` 签发新令牌、所有 `kid` 均可并行解密）：

| 密文用途 | 格式与字段 | 子密钥与 GCM AAD | 安全特性 |
| :--- | :--- | :--- | :--- |
| **播放令牌**（`PlayTokenPayload`） | `v2.<kid>.<b64>` + `{a: AK, s: SK, b: Bucket, e: ETag, x: Exp}` | `play-token-aes256gcm` / `"s3gw-play-token-v2"` | 默认 2h，受 `MAX_PLAY_TTL`（默认 4h）封顶，长度上限 4096B；支持热升级期间兼容读取 `v1` 旧令牌；网关访问日志自动擦除为 `/api/p/[redacted]/...` |
| **转码任务凭据**（`JobCredPayload`） | `v2.<kid>.<b64>` + `{a: AK, s: SK, b: Bucket, x: Exp}` | `job-cred-aes256gcm` / `"s3gw-job-cred-v2"` | 默认 6h（`JOB_CRED_TTL`）；独立子密钥 + 独立 AAD 彻底杜绝跨场景重放；任务完结、终态失败或被取消瞬间 SQL 置空擦除 `cred_cipher = ''` |

### 3.5 数据库模型（仅 3 张极简表，启动自动初始化）

```mermaid
erDiagram
    media_items {
        TEXT id PK "sha256(bucket + object_key)"
        TEXT bucket "租户桶名"
        TEXT object_key "原视频对象路径"
        TEXT etag "源对象 ETag (版本锚点)"
        BIGINT size_bytes "原视频字节数"
        DOUBLE duration "时长 (秒)"
        INT width "宽"
        INT height "高"
        TEXT video_codec "h264 / hevc / vp9 等"
        TEXT audio_codec "aac / mp3 / opus 等"
        BOOLEAN can_direct_play "是否支持浏览器原画直通"
        TEXT streams_json "JSON: h264/h265/remux 三路状态与 rev 版本号"
        TIMESTAMPTZ updated_at "更新时间"
    }

    watch_progress {
        TEXT media_id PK "FK -> media_items.id (级联删除)"
        TEXT viewer_id PK "业务方终端用户 ID"
        DOUBLE position "上次播放秒数"
        DOUBLE duration "总时长"
        TIMESTAMPTZ updated_at "更新时间"
    }

    transcode_jobs {
        TEXT id PK "job_xxxx"
        TEXT bucket "租户桶名"
        TEXT object_key "源对象路径"
        TEXT etag "源对象 ETag"
        TEXT mode "h264 | h265 | remux"
        TEXT resolutions_json "用户所选分辨率列表"
        TEXT renditions_json "解析后的目标梯队(高/码率)"
        TEXT status "queued | running | ready | failed"
        INT progress "0~100 实时进度"
        TEXT worker_id "当前持锁执行节点 ID"
        INT attempt "领取序号 (与 worker_id 联合 Fencing)"
        TEXT cred_cipher "AES-256-GCM 短效凭据 (终态置空)"
        TEXT active_key "局部唯一索引: bucket:etag:mode (终态置NULL)"
        TIMESTAMPTZ lease_until "租约到期时间 (每10s续期45s)"
        TIMESTAMPTZ next_run_at "下次可调度时间 (退避重试)"
    }

    media_items ||--o{ watch_progress : "1对多断点记录"
    media_items ||--o{ transcode_jobs : "按 (bucket, etag, mode) 关联任务"
```

### 3.6 同桶隐藏目录存储布局

```text
{tenant-bucket}/
├── path/to/video.mp4                           # 业务方原始视频（完全不动）
└── .stream-media/                              # 可由 DERIVED_PREFIX 自定义
    └── {source_etag}/                          # 以 ETag 隔离版本：源覆盖自动重建新目录
        ├── thumb.jpg                           # 640px 宽 JPEG 封面图（限流去重异步生成）
        ├── subs/
        │   └── sub_0.vtt                       # 单遍多轨抽取的 WebVTT 字幕
        ├── cmaf/                               # H.264 (AVC) 多码率 CMAF 产物
        │   └── r_<rev>/                        # 不可变版本子目录：蓝绿原子发布 + 延迟 10m 清理旧版
        │       ├── init-stream0.m4s            # 初始化分片 (DASH & HLS 共用)
        │       ├── chunk-stream0-00001.m4s     # 2s fMP4 分片 (1 年 immutable)
        │       ├── manifest.mpd                # MPEG-DASH 清单 (最后上传，300s 缓存)
        │       └── master.m3u8                 # HLS 主清单
        ├── cmaf_h265/r_<rev>/                  # H.265 (HEVC, -tag:v hvc1, 省 ~35% 码率)
        └── cmaf_remux/r_<rev>/                 # 无损重封装 (仅原画，秒级完成)
```

---

## 4. 核心业务与高可用流程

### 4.1 首次播放与懒探测决策（`POST /api/play`）

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务方后端
    participant API as 任意无状态 API 节点
    participant S3 as 现有 S3 集群
    participant PG as PostgreSQL
    participant Probe as 受限流白名单 ffprobe

    Biz->>API: POST /api/play (AK/SK, bucket, object_key, codec?, viewer_id?, ttl_sec?)
    API->>API: 按 AK 令牌桶限流 + 64KB 请求体检查
    API->>S3: HeadObject (实时校验租户桶读权限)
    alt 凭据错误或无权限
        S3-->>API: 403 AccessDenied
        API-->>Biz: HTTP 403
    end
    S3-->>API: 200 OK (ETag, Size, ContentType)

    API->>PG: 查询 media_items (bucket, object_key)
    alt 缓存未命中 或 ETag/Size 变化
        API->>API: 查 60s 负缓存 & 获取 probe 信号量 (上限 4)
        API->>S3: 生成 15m 内网 Presigned GET
        API->>Probe: 白名单 ffprobe Range 探测 (35s 超时)
        Probe-->>API: 分辨率/编码/码率/字幕/可直通标记 (失败写入 60s 负缓存且不固化入库)
        API->>S3: Delimiter="/" 轻量探测已有 r_rev/manifest.mpd
        API->>PG: 探测成功则 Upsert media_items
        API-->>S3: 受限流去重后台抽帧 thumb.jpg
    end

    API->>API: 按 codec 决策 mode + 将 ttl_sec 封顶在 MAX_PLAY_TTL (4h)
    API->>API: 签发 direct_url + HKDF v2.<kid> 播放令牌
    API-->>Biz: 返回 {mode, active_codec, direct_url, dash_url, hls_url, streams, progress}
```

### 4.2 异步多编码转码与分布式执行（`POST /api/transcode`）

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务方后端
    participant API as 任意 API 节点
    participant PG as PostgreSQL (transcode_jobs)
    participant W as 任意空闲 Worker 节点
    participant S3 as 现有 S3 集群

    Biz->>API: POST /api/transcode (mode, resolutions, force?)
    API->>PG: 检查单租户活跃任务配额 (TENANT_MAX_ACTIVE_JOBS)
    API->>S3: CheckWritePermission (先验写权限, 只读凭据直接 403)
    API->>PG: INSERT transcode_jobs (active_key 局部唯一索引防重 + HKDF 加密 cred_cipher)
    API-->>Biz: HTTP 202 Accepted ({job_id, status: queued, renditions})

    loop Worker 后台轮询 (1.5s)
        W->>PG: CTE + FOR UPDATE SKIP LOCKED 原子抢单 (attempt+1, 租约 +45s)
    end
    W->>S3: HeadObject 校验源对象 ETag 未被覆盖
    par 每 10s 心跳续租 + attempt 级 Fencing + 断网自熔断
        loop 每 10s
            W->>PG: HeartbeatJob (WHERE id & worker_id & attempt & status='running')
            Note over W,PG: 失锁或连续 DB 报错超 45s 租约，立即自我熔断中止 ffmpeg
        end
    and 白名单单遍转码 + 版本化原子发布
        W->>W: nice +10 白名单 ffmpeg + 64KB 环形 stderr 产出 fMP4/MPD/M3U8
        W->>S3: 再次校验源 ETag 一致 -> 先传分片后传清单至 {mode}/r_<newRev>/
    end
    W->>PG: CompleteJob (强校验 RowsAffected & 擦除 cred_cipher)
    W->>PG: FOR UPDATE 行锁合并更新 media_items.streams_json 指向 newRev
    W-->>S3: 延迟 OLD_REV_GC_DELAY (10m) 后异步回收 oldRev (在播观众零 404)
```

### 4.3 高可用故障自愈与零停机热更新

```mermaid
flowchart LR
    subgraph GWHA["API 滚动热更新 / 宕机"]
        G1["请求到达 LB"] --> G2["目标 API 重启/拒连"]
        G2 --> G3["Nginx proxy_next_upstream 同请求透明重放存活节点"]
        G3 --> G4["存活节点共享密钥环正常响应 (实测 0 报错)"]
    end

    subgraph WKDrain["Worker 优雅发版 (SIGTERM)"]
        D1["systemctl restart worker"] --> D2["KillMode=mixed 仅通知 Go 主进程, 不杀 ffmpeg"]
        D2 --> D3["停止抢新单 + /healthz 返回 503 draining"]
        D3 --> D4["等手头转码跑完写库后再退出 (独立 JOB_EXEC_TIMEOUT=4h)"]
    end

    subgraph WKCrash["Worker 硬件断电 / SIGKILL"]
        C1["Worker-1 猝死停止心跳"] --> C2["45s 租约过期 (+<=15s 巡检)"]
        C2 --> C3["存活同伴 ReclaimExpiredJobs 原子重入队 (attempt+1)"]
        C3 --> C4["旧槽位即使复活也会被 attempt 级 Fencing 拦截"]
    end
```

### 4.4 衍生产物清理与授权保护（`DELETE /api/derived`）

- 严格执行**先 S3 删/写验权，再改数据库**：无论选择按编码清理（`mode: "h264"|"h265"|"remux"`）还是全量清理（`mode: "all"`），都会先用调用方凭据完成 S3 `DeletePrefix` / `CheckWritePermission`；若 S3 返回 `403`，直接返回 `403` 且 `media_items`、`watch_progress`、`transcode_jobs` **毫发无损**。
- 调用方手传原始 `etag` 时，额外校验该 `etag` 在当前桶内有对应已索引记录，防止误删。

---

## 5. 如何嫁接到现有的 S3 对象存储上

### 5.1 主流 S3 实现适配对照表

| 现有 S3 类型 | `S3_USE_PATH_STYLE` | `S3_REGION` | 特别注意事项 |
| :--- | :--- | :--- | :--- |
| **SeaweedFS S3**（生产实测目标） | `true` | `us-east-1` | SDK 校验和已设为 `WhenRequired` 避免报错；`S3_ENDPOINTS` 填多台 `:8333` 或前置 S3 LB |
| **MinIO** | `true` | `us-east-1` | `S3_ENDPOINTS` 指向 `:9000` 或 LB；确保业务租户具备桶内读写删列权限 |
| **Ceph RGW** | `true`（未配泛域名） | 按 Zonegroup 配置 | 指向 RGW 前置 HAProxy/LVS；按需开启桶 CORS 供直通播放 |
| **AWS S3 / 阿里云 OSS / 腾讯云 COS** | `false` | 真实 Region | `S3_ENDPOINTS` 填内网 Endpoint 省流量，`S3_PUBLIC_ENDPOINT` 填外网/CDN 域名 |

### 5.2 两阶段部署路径

1. **阶段一（单机 5 分钟 PoC 验证）**：编译 `CGO_ENABLED=0` 二进制（确认本机有 `ffmpeg/ffprobe`）→ 填 `.env` 中 `S3_ENDPOINTS` 与 `S3_PUBLIC_ENDPOINT` → 运行 `./s3-stream-gateway --role=all` → 访问 `/docs` 端到端联调。
2. **阶段二（生产高可用解耦集群）**：
   - 准备外部高可用 PostgreSQL（推荐启用 `sslmode=verify-full`，空库自动初始化 3 张表）与强随机 `PLAY_TOKEN_SECRET` / `PLAY_TOKEN_SECRETS`（文件权限 `0600`）。
   - 部署 2~N 台 `--role=api`（[s3-stream-gateway-api.service](../deploy/s3-stream-gateway-api.service)），前挂 HTTPS LB（参考 [s3-stream-gateway-lb.conf](../deploy/nginx-ha/s3-stream-gateway-lb.conf)：**关闭 `/api/p/` 访问日志**、关闭 `proxy_buffering`、限制 `/metrics` 仅监控网段）。
   - 部署 2~16 台 `--role=worker`（[s3-stream-gateway-worker.service](../deploy/s3-stream-gateway-worker.service)，启用 `KillMode=mixed`、限核；>1h 4K 长视频建议将 `TRANSCODE_TMP_DIR` 指向本地 NVMe 而非 `/dev/shm`）。

### 5.3 业务方接入清单（约 20 行后端代码 + 标准播放器）

- **原有 S3 SDK 代码不变**：上传与权限逻辑零修改；仅在列桶展示时过滤 `.stream-media/` 前缀、删源视频后顺手调一次 `DELETE /api/derived`。
- **后端播放集成**：业务方后端携带租户 `AK/SK` 调 `POST /api/play`（严禁将 `AK/SK` 下发前端），透传 `direct_url` / `dash_url` / `hls_url` 给前端；按需调 `POST /api/transcode` 与 `POST /api/transcode/status`。
- **终端播放器选型**：Web（Chrome/Edge/Firefox）用 Shaka Player / `dash.js` 播 `dash_url`；Safari / iOS / 微信小程序原生播 `hls_url`；Android 用 ExoPlayer / Media3；`mode == "direct"` 原生 `<video>` 零改动。

### 5.4 生产上线前检查清单（Checklist）

- [ ] **全链路 TLS**：入口 LB 已启用 HTTPS（TLS 1.2+ + HSTS），`PUBLIC_BASE_URL=https://...`、`S3_PUBLIC_ENDPOINT=https://...`；PG 启用 TLS 或位于隔离专网。
- [ ] **密钥与日志脱敏**：全集群配置统一强密钥（≥32 字符，支持 `PLAY_TOKEN_SECRETS` 轮换），`.env` 权限 `0600`；Nginx 对 `/api/p/` 已配置 `access_log off`；`MAX_PLAY_TTL` 保持 ≤ `4h`。
- [ ] **暴露面收口**：生产设置 `DOCS_ENABLED=false`、`HEALTH_EXPOSE_DETAILS=false`、明确 `CORS_ALLOWED_ORIGINS` 白名单；Nginx 与网关双层限流生效。
- [ ] **监控与告警**：Prometheus 已采集 API `:8090/metrics` 与 Worker `:8095/metrics`（关注 `s3gw_queue_queued`、`s3gw_http_requests_total`、`s3gw_s3_failovers_total`、`s3gw_probe_total`），JSON 访问日志接入日志平台。
- [ ] **CI 与压测基线**：确认 [GitHub Actions CI](../.github/workflows/ci.yml) 全绿且 `govulncheck` 0 漏洞；在目标生产机型完成一轮并发压测与容灾复演。

---

## 6. 延伸参考

- 仓库总览：[README.md](../README.md) · CI 流水线：[ci.yml](../.github/workflows/ci.yml)
- 需求与高可用架构规范：[PRD-seaweedfs-multitenant-integration.md](PRD-seaweedfs-multitenant-integration.md) · [architecture.html](architecture.html)
- 故障演练与零停机热更新验收报告：[HA-ACCEPTANCE-REPORT.md](HA-ACCEPTANCE-REPORT.md) · [ha_chaos_test.mjs](../scripts/ha_chaos_test.mjs)
