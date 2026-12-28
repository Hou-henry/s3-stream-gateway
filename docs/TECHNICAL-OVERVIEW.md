# S3 Stream Gateway (v3.1 HA) 技术架构与现有 S3 嫁接指南

> 本文档面向平台架构师、运维工程师与业务接入研发，系统介绍 **S3 Stream Gateway** 的底层技术栈与全部依赖、高可用解耦架构、核心业务与容灾流程，以及如何以**零数据迁移、零控制台改造、零 Redis/MQ 依赖**的方式将其嫁接到任意现有标准 S3 对象存储集群上。

---

## 1. 项目定位与核心设计哲学

**S3 Stream Gateway** 是一个面向多租户 S3 对象存储（如 SeaweedFS S3、MinIO、Ceph RGW、AWS S3 等）的**旁路伴生流媒体网关**。它不接管原始对象的上传、列桶、计费与 IAM 体系，而是直接“贴”在现有 S3 集群旁边，为桶内视频对象赋予现代化流媒体点播能力：

- **零迁移、同桶存储**：原视频位置与上传链路完全不变；所有转码分片、字幕、封面统一写入原桶隐藏前缀 `{bucket}/.stream-media/{etag}/`，自然沿用原有容量统计与水位线告警体系。
- **零凭据池、纯透传鉴权**：网关不保存租户主账号、不建独立权限表；管理接口随请求透传租户 `X-S3-Access-Key` / `X-S3-Secret-Key`，直接由底层 S3 IAM 校验桶权限，越权实时返回 `403`。
- **单份二进制、三角色解耦**：同一份零 CGO Go 可执行文件通过 `--role=api | worker | all` 按需启动，兼顾单机 5 分钟验证与多节点弹性高可用。
- **极简中间件栈**：生产高可用仅复用一套共享 **PostgreSQL**（仅 3 张小表），即可同时承载媒体索引与分布式任务队列，彻底省去 Redis 与 Kafka/RabbitMQ 的部署维护成本。

---

## 2. 底层技术栈与完整依赖清单

### 2.1 编译与运行基座

| 层级 | 技术选型 | 关键说明 |
| :--- | :--- | :--- |
| 开发语言 | **Go 1.23.0**（Docker 构建使用 `golang:1.24-alpine`） | 编译期启用 `CGO_ENABLED=0` + `-trimpath -ldflags="-s -w"`，产出约 ~19 MB 静态单二进制，零动态链接库依赖，可直接拷贝至 CentOS 7 / Rocky / Ubuntu / Alpine 运行 |
| Web 框架与路由 | **Go 标准库 `net/http`**（Go 1.22+ 方法与路径参数路由） | 零第三方 Web 框架依赖；原生 `io.Copy` 零拷贝流式转发分片、支持 HTTP `206 Partial Content`、`HEAD` 与全链路 CORS |
| 加密与安全原语 | **Go 标准库 `crypto/aes`、`crypto/cipher`、`crypto/sha256`** | 实现域分离（Domain-Separated）的 **AES-256-GCM** 认证加密，用于无状态播放令牌与入队临时凭据保护 |
| 静态资源内嵌 | **Go 标准库 `embed`（`//go:embed`）** | 将在线接口文档 `/docs`、OpenAPI 规范与 `shaka-player.compiled.js` 直接打进二进制，纯内网离线环境零外部 CDN 依赖 |

### 2.2 Go 直接依赖清单（来源：[go.mod](../go.mod)）

本项目刻意控制第三方依赖数量，核心直接依赖仅 **3 组**，全部为纯 Go 实现（零 CGO）：

| Go 模块 | 版本 | 承担职责 | 工程细节 |
| :--- | :--- | :--- | :--- |
| `github.com/aws/aws-sdk-go-v2`（含 `credentials`、`service/s3`、`smithy-go`） | `v1.36.3` / `s3 v1.78.2` / `smithy-go v1.22.2` | 标准 S3 客户端与 SigV4 预签名 | 复用全局 `http.Transport` 连接池（`MaxIdleConns=128`、`ResponseHeaderTimeout=30s`），内存中直接构造并按凭证哈希短缓存客户端（零磁盘配置读取）；支持启动探活与运行期传输异常切备；关闭默认强制校验和（`WhenRequired`）以确保 SeaweedFS / MinIO / Ceph 完全兼容 |
| `github.com/jackc/pgx/v5`（`stdlib` 驱动） | `v5.7.2` | 生产高可用 PostgreSQL 驱动 | 通过 `database/sql` 标准接口接入（`MaxOpenConns=25`、`MaxIdleConns=10`），支撑 `FOR UPDATE SKIP LOCKED` 原子抢单、行锁合并与租约续期 |
| `modernc.org/sqlite` | `v1.36.1` | 单机开发/测试模式嵌入式数据库 | 纯 Go 转译版 SQLite（开启 WAL 模式），让 `--role=all` 模式零外部数据库即可秒启验证 |

### 2.3 外部运行时二进制依赖

| 组件 | 依赖节点角色 | 作用与核心参数 |
| :--- | :--- | :--- |
| **`ffprobe`** | `api`、`all` | 对 S3 内部短期 Presigned GET 发起 **HTTP Range 懒探测**（`-print_format json -show_format -show_streams`，35s 超时），只读取文件头尾元数据（KB 级），绝不下载整片即可获取分辨率、码率、音视频编码、`pix_fmt` 与内嵌字幕轨 |
| **`ffmpeg`** | `worker`、`all`（`api` 节点仅异步抽帧封面需要，可选） | **单遍双清单 CMAF 封装引擎**：`-f dash -hls_playlist 1 -hls_master_name master.m3u8`，一次转码同时生成 MPEG-DASH 与 HLS 共享的 fMP4 分片（`.m4s`）；自动探测并按优先级选用硬件或 CPU 编码器（`nvenc` → `videotoolbox` → `vaapi` → `qsv` → `libx264` / `libx265`）；通过 `nice -n 10` + `-threads` + `x265-params pools=` 避免压垮 cgroup 心跳线程 |
| **Linux `nice`**（可选） | `worker`、`all` | 以低调度优先级（`nice +10`）拉起 `ffmpeg`，确保高负载软编时 Go Worker 的 10s 数据库心跳与 `/healthz` 协程不被 CPU 饿死 |

### 2.4 内置前端播放器与在线调试台

| 组件 | 位置与大小 | 说明 |
| :--- | :--- | :--- |
| **Shaka Player** | 内嵌于 [docs.go](../internal/gateway/docs.go)（`shaka-player.compiled.js`，772 KB，Apache 2.0） | 通过 `GET /docs/shaka-player.compiled.js`（`Cache-Control: public, max-age=86400`）离线提供，支持 DASH/HLS 多编码播放、ABR 自适应码率与手动锁档 |
| **内置调试台 `/docs`** | 内嵌于 [docs.html](../internal/gateway/docs.html) | 零前端构建框架（原生 HTML/CSS/JS），提供 6 个独立接口 Tab、独立响应展示区、多编码卡片状态（含 `worker_id`）、原地试播与实时码率/缓存遥测 |

### 2.5 生产高可用基础设施栈（可选，按需引入）

| 组件 | 最低要求 | 作用 |
| :--- | :--- | :--- |
| **PostgreSQL** | 12+（推荐主备 HA，如 Patroni / Keepalived / 云 RDS） | 存储 `media_items`、`watch_progress`、`transcode_jobs` 3 张表，充当元数据中心与分布式队列 |
| **Nginx**（或企业已有 L4/L7 SLB / K8s Ingress） | 1.20+ | 对无状态 `--role=api` 集群做负载均衡与被动摘流；核心参数 `proxy_buffering off`（流式透传分片零落盘）+ `proxy_next_upstream ... non_idempotent`（单台网关宕机请求无感切流） |
| **Keepalived**（自建双机 LB 时可选） | 1.3+ | 单播 VRRP + `/nginx-stream-health` 探活脚本，为双机 Nginx 提供漂移 VIP；若已有硬件 F5/SLB 或 K8s Service 则无需部署 |
| **systemd**（裸机/虚机部署时） | EL7+ / Ubuntu 18+ | Worker 单元必须设置 `KillMode=mixed` + `TimeoutStopSec=1800`，确保 `SIGTERM` 仅发给 Go 主进程而不会误杀正在运行的子进程 `ffmpeg` |

---

## 3. 系统架构详解

### 3.1 总体分层与高可用解耦架构

生产环境下，网关计算层与转码计算层完全解耦，状态统一收口到 **现有 S3 集群**（视频与分片数据）与 **共享 PostgreSQL**（元数据与任务队列）：

```mermaid
flowchart TB
    subgraph Clients["接入层 (业务方与终端播放器)"]
        Biz["业务方后端 (原有上传/列桶/删源走S3)"]
        Player["终端播放器 (Browser Shaka / Safari HLS / 原生 video / App)"]
    end

    subgraph Edge["高可用入口层 (SLB / Nginx LB)"]
        LB["负载均衡器 (Nginx / SLB / Ingress, proxy_buffering off)"]
    end

    subgraph APILayer["无状态 API 网关集群 (--role=api, 可任意横向多活)"]
        API1["API Node 1 (:8090)"]
        API2["API Node 2 (:8090)"]
        APIN["API Node N (:8090)"]
    end

    subgraph StateLayer["共享状态层 (复用现有基础设施, 零 Redis/MQ)"]
        PG[("共享高可用 PostgreSQL - media_items / watch_progress / transcode_jobs")]
        S3[("现有 S3 对象存储集群 - 原视频 + 同桶 .stream-media 派生产物")]
    end

    subgraph WorkerLayer["弹性转码 Worker 集群 (--role=worker, 按算力横向扩展)"]
        W1["Worker 1 (ffmpeg + nice +10, :8095/healthz)"]
        W2["Worker 2 (ffmpeg + nice +10, :8095/healthz)"]
        WN["Worker N (40C物理机可扩展至16台)"]
    end

    Biz -->|"管理接口 (带租户 AK/SK 头)"| LB
    Player -->|"CMAF 切片 GET /api/p/{token}/*"| LB
    Player -.->|"原画直通 HTTP 206 (直连 S3, 不过网关)"| S3

    LB --> API1 & API2 & APIN

    API1 & API2 & APIN <-->|"元数据读写 / 原子入队"| PG
    API1 & API2 & APIN <-->|"HeadObject / Range 代理 / 懒探测"| S3

    W1 & W2 & WN <-->|"SKIP LOCKED 抢单 / 10s 心跳 / 租约回收"| PG
    W1 & W2 & WN <-->|"内网拉源转码 + 原子上传分片与清单"| S3
```

### 3.2 三种运行角色与状态分布

通过单一可执行文件 [main.go](../cmd/gateway/main.go) 的 `--role` 参数，可在不同阶段切换部署拓扑：

| 运行角色 | 定位 | 强制依赖 | 是否有状态 | 扩缩容与容灾特征 |
| :--- | :--- | :--- | :--- | :--- |
| **`--role=api`** | 面向业务与终端的无状态 HTTP 网关 | `DATABASE_URL`（PG）+ 全集群一致的 `PLAY_TOKEN_SECRET` | **完全无状态** | 任意节点可随时增减或重启；AES-GCM 令牌全节点互认；LB 探活 `GET /api/health`（DB 断连返回 `503`）自动摘流 |
| **`--role=worker`** | 后台异步转码计算节点（不暴露业务端口） | `DATABASE_URL`（PG）+ 全集群一致的 `PLAY_TOKEN_SECRET` + `ffmpeg` | **进程外无持久状态**（仅内存/tmpfs 暂存转码中的分片） | 独立 `:8095/healthz` 监控探针；`SIGTERM` 优雅排空手头任务；硬宕机 45s 租约超时后由存活同伴自动接管 |
| **`--role=all`** | 单机合设（开发 / PoC 验证） | 无（默认自动生成本地 SQLite 与密钥文件） | 单机本盘状态 | 适合 5 分钟本地联调或小型单节点验证，不用于生产多活 |

### 3.3 双路径数据面设计（流量按需分流）

播放数据面并非“所有流量一刀切过网关”，而是根据媒体格式与播放策略智能分流：

1. **原画直通路径（`direct_url`，不过网关）**：
   - 当视频本身已满足浏览器原生直播条件（如 `.mp4/.m4v/.mov` 的 8-bit `h264` + `aac/mp3/opus`，或 `.webm` 的 `vp8/vp9/av1` + `opus/vorbis`，规则见 [ffprobe.go](../internal/probe/ffprobe.go)）且未指定 CMAF 转码流时，`POST /api/play` 返回 `mode: "direct"` 与短期 S3 Presigned GET（使用 `S3_PUBLIC_ENDPOINT` 签名）。
   - 终端 `<video>` 持预签名 URL 直连 S3（HTTP `206 Range`），**零视频流量经过流媒体网关**，极大节省网关带宽。
2. **CMAF 自适应码率路径（`dash_url` / `hls_url`，经无状态网关代理）**：
   - DASH/HLS 播放需要连续请求几十至上千个相对路径分片（`manifest.mpd` → `init-stream0.m4s` → `chunk-stream0-00001.m4s`），而 S3 原生 Presigned URL 仅能签单个对象，无法覆盖整个相对路径树。
   - 网关签发无状态令牌路径 `/api/p/{token}/cmaf/manifest.mpd`（或 `cmaf_h265/`、`cmaf_remux/`），播放器自动以同前缀解析后续所有 `.m4s` 分片、`.vtt` 字幕与 `thumb.jpg` 封面；任意 API 节点解密令牌后直接用租户凭据向内网 S3 发起 `GetObject`（透传 `Range` 头）并流式转发给播放器。
   - 对不可变分片（`.m4s`、`.jpg`、`.vtt`）下发 `Cache-Control: public, max-age=31536000, immutable`（配合每次转码生成的独立版本子目录 `{rev}`，重编换档位零缓存冲突），对清单（`.mpd`、`.m3u8`）下发 `Cache-Control: public, max-age=300`；数据面强制后缀白名单 + 网关 MIME + `X-Content-Type-Options: nosniff` + `Content-Security-Policy: sandbox` 彻底阻断存储型 XSS。

### 3.4 HKDF-SHA256 独立子密钥 + AAD 域分离 AES-256-GCM 安全模型（[token.go](../internal/gateway/token.go)）

全集群共享一把强制 **≥32 字符**的 `PLAY_TOKEN_SECRET`，经标准 **RFC 5869 HKDF-SHA256** 先派生主密钥，再分别派生两把相互独立的 256-bit AES 子密钥，并叠加不同的 **GCM AAD** 与 `v2.` 版本前缀，实现双层加密隔离：

| 密文用途 | 结构与字段 | 子密钥与 GCM AAD | 生命周期与安全特性 |
| :--- | :--- | :--- | :--- |
| **播放令牌**（`PlayTokenPayload`） | `v2.` + `{a: AK, s: SK, b: Bucket, e: ETag, x: Exp}` | `play-token-aes256gcm` / `"s3gw-play-token-v2"` | 默认 2 小时（`S3_PRESIGN_TTL`），长度限制 ≤4096B；带随机 96-bit Nonce + 128-bit 认证标签，**篡改任一字节立即 `401`**；路径锁死在 `{bucket}/.stream-media/{etag}/` 内且仅放行音视频/字幕/封面后缀；租户 S3 AK/SK 一旦吊销，底层 S3 秒级返回 `403` |
| **转码任务凭据**（`JobCredPayload`） | `v2.` + `{a: AK, s: SK, b: Bucket, x: Exp}` | `job-cred-aes256gcm` / `"s3gw-job-cred-v2"` | 默认 6 小时（`JOB_CRED_TTL`）；写入 `transcode_jobs.cred_cipher` 列，**数据库零明文 AK/SK**；因独立子密钥 + 不同 AAD，密文绝不可跨场景重放；任务完成、最终失败或被取消瞬间，SQL 立即执行 `cred_cipher = ''` 彻底擦除 |

### 3.5 数据库模型（仅 3 张极简表，启动自动初始化）

所有表结构由服务启动时幂等执行 `CREATE TABLE IF NOT EXISTS` 自动创建（源码见 [postgres.go](../internal/gateway/postgres.go)）：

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
        TEXT streams_json "JSON: h264/h265/remux 三路独立状态与档位"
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
        TEXT status "queued | running | ready | failed | cancelled"
        INT progress "0~100 实时进度"
        TEXT worker_id "当前持锁执行节点 ID"
        INT attempt "已重试次数 (默认上限 3)"
        TEXT cred_cipher "AES-256-GCM 短效凭据 (完结置空)"
        TEXT active_key "局部唯一索引: bucket|etag|mode (终态置NULL)"
        TIMESTAMPTZ lease_until "租约到期时间 (每10s续期45s)"
        TIMESTAMPTZ next_run_at "下次可调度时间 (退避重试)"
    }

    media_items ||--o{ watch_progress : "1对多断点记录"
    media_items ||--o{ transcode_jobs : "按 (bucket, etag, mode) 关联任务"
```

> **三个关键并发原语**：
> 1. **零重复入队**：`CREATE UNIQUE INDEX uq_gw_jobs_active_key ON transcode_jobs(active_key) WHERE active_key IS NOT NULL`，从数据库内核保证同一视频同编码同一时刻最多只有 1 条活跃任务。
> 2. **无锁并发抢单**：Worker 使用 `SELECT ... WHERE status='queued' AND next_run_at <= NOW() ORDER BY priority DESC, created_at ASC LIMIT 1 FOR UPDATE SKIP LOCKED` 嵌套 `UPDATE ... RETURNING`，16 台 Worker 高并发轮询零阻塞、零重复消费。
> 3. **多编码状态防覆盖**：更新 `media_items.streams_json` 时采用事务内 `SELECT streams_json ... FOR UPDATE` 行锁合并，避免同一视频并发跑完 `h264` 与 `h265` 时相互覆盖状态。

### 3.6 同桶隐藏目录存储布局

```text
{tenant-bucket}/
├── path/to/video.mp4                           # 业务方原始视频（完全不动）
└── .stream-media/                              # 可由 DERIVED_PREFIX 自定义
    └── {source_etag}/                          # 以 ETag 隔离版本：同名覆盖自动重建新版本，互不污染
        ├── thumb.jpg                           # 640px 宽 JPEG 封面图（懒探测时异步生成）
        ├── subs/
        │   └── sub_0.vtt                       # 自动抽取的 WebVTT 字幕轨
        ├── cmaf/                               # H.264 (AVC) 多码率 CMAF 产物
        │   └── r_<rev>/                        # 不可变版本子目录：蓝绿原子发布 + 零 immutable 缓存冲突
        │       ├── init-stream0.m4s            # 初始化分片 (视频/音频)
        │       ├── chunk-stream0-00001.m4s     # 2s fMP4 媒体分片 (DASH & HLS 共用一份存储!)
        │       ├── manifest.mpd                # MPEG-DASH 清单 (最后上传，标志原子就绪)
        │       └── master.m3u8                 # HLS 主清单 + 分清晰度 m3u8
        ├── cmaf_h265/r_<rev>/                  # H.265 (HEVC, -tag:v hvc1, 省 ~35% 码率)
        └── cmaf_remux/r_<rev>/                 # 无损重封装 (仅原画，零转码损耗，毫秒~秒级完成)
```

---

## 4. 核心业务与高可用流程

### 4.1 流程一：首次播放与智能决策（`POST /api/play`）

业务方无需预先扫描或同步全桶视频，采用**按需懒探测（Lazy Probe）**机制：

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务方后端
    participant API as 任意无状态 API 节点
    participant S3 as 现有 S3 集群
    participant PG as PostgreSQL
    participant Probe as 本地 ffprobe

    Biz->>API: POST /api/play (Header: AK/SK, Body: bucket, object_key, codec?, viewer_id?)
    API->>S3: HeadObject (用透传 AK/SK 实时校验租户桶权限)
    alt 凭据错误或无桶权限
        S3-->>API: 403 AccessDenied
        API-->>Biz: HTTP 403 (拒绝访问)
    end
    S3-->>API: 200 OK (ETag, Size, ContentType)

    API->>PG: 查询 media_items (bucket, object_key)
    alt 缓存未命中 或 ETag/Size 变化
        API->>S3: 生成 15 分钟内网 Presigned GET
        API->>Probe: ffprobe Range 探测 (仅读文件头尾, 35s 超时)
        Probe-->>API: 分辨率/编码/码率/字幕/可直通标记
        API->>S3: 检查 .stream-media/{etag}/{cmaf|cmaf_h265|cmaf_remux}/manifest.mpd 是否已存在
        API->>PG: Upsert media_items
        API-->>S3: 后台异步抽取 thumb.jpg (不阻塞主响应)
    end

    API->>API: 根据 codec={h264,h265,remux} 或省略时的默认策略决策 mode
    API->>API: 签发 2h S3 Public Presigned GET (direct_url) + AES-256-GCM Play Token
    API->>PG: 读取 watch_progress (若传 viewer_id)
    API-->>Biz: 返回 {mode, codec, direct_url, dash_url, hls_url, streams, media, progress}
```

**播放决策规则（[server.go](../internal/gateway/server.go)）**：
- 若业务方**显式指定 `codec`**（`h264` / `h265` / `remux`）：若该编码已 `ready` 则返回对应 `mode: "cmaf"` 与该编码的 `dash_url`/`hls_url`；若尚未转码则自动优雅降级为 `direct`（源支持直播）或 `needs_transcode`（提示先触发转码）。
- 若业务方**省略 `codec`**：自动优先返回已就绪的转码流（顺序 `h264` → `h265` → `remux`），若均未转码且源支持直播则返回 `direct`，否则返回 `needs_transcode`。

---

### 4.2 流程二：多编码、自选分辨率异步转码与分布式执行（`POST /api/transcode`）

支持业务方自由组合 **编码模式**（`h264` / `h265` / `remux`）与 **分辨率集合**（`original`、`1080p`、`720p`、`360p` 任意 1~4 档，系统自动防上采样、自动去重相同高度，H.265 码率自动按 H.264 基准的 `0.65x` 缩放）：

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务方后端
    participant API as 任意 API 节点
    participant PG as PostgreSQL (transcode_jobs)
    participant W as 任意空闲 Worker 节点
    participant S3 as 现有 S3 集群

    Biz->>API: POST /api/transcode (mode: h264|h265|remux, resolutions: [original,720p,...])
    API->>S3: ensureIndexed (HeadObject 鉴权 + 懒探测)
    API->>API: BuildCustomLadder (算梯队/防上采样/去重) + AES-GCM(AAD) 加密 AK/SK
    API->>PG: INSERT transcode_jobs (active_key = bucket|etag|mode)
    Note over PG: 局部唯一索引防重：若已存在活跃任务直接返回原 job_id
    API-->>Biz: HTTP 202 Accepted ({job_id, status: queued, renditions})

    loop Worker 后台轮询 (1.5s)
        W->>PG: CTE + FOR UPDATE SKIP LOCKED 原子抢单 (租约 +45s)
    end
    W->>W: 内存中用共享密钥 + AAD 解密 AK/SK
    W->>S3: 生成 4h 内网 Presigned GET

    par 每 10s 心跳续租 + Fencing 检测
        loop 每 10s
            W->>PG: HeartbeatJob (续期 lease_until + 上报实时 progress)
            Note over W,PG: 若 RowsAffected=0 (租约丢失或被 DELETE 取消), 立即 cancel 杀掉 ffmpeg!
        end
    and 单遍转码 + 原子上传
        W->>W: nice -n 10 ffmpeg -threads N 单遍产出 fMP4 + MPD + M3U8
        Note over W: 若为 H.265，自动修正 RFC 6381 codecs="hvc1.1.6.L120.90"
        W->>S3: 1) 先上传全部 .m4s 分片与 .vtt 字幕 (进度 85%~98%)
        W->>S3: 2) 最后上传 manifest.mpd 与 master.m3u8 (保证原子就绪!)
    end

    W->>PG: CompleteJob (status='ready', cred_cipher='', active_key=NULL)
    W->>PG: FOR UPDATE 行锁合并更新 media_items.streams_json
```

> **为什么必须“先传分片、最后传清单”？**
> 这样确保了任何并发请求只要探测到 `manifest.mpd` 或 `master.m3u8` 存在，其引用的所有 `.m4s` 分片必然已经完整落盘在 S3 上，彻底杜绝播放器拿到“半成品清单”报 `404`。

---

### 4.3 流程三：高可用故障自愈与零中断发版

```mermaid
flowchart LR
    subgraph GWHA["场景 A: API 网关单节点宕机 / 发版"]
        G1["请求到达 Nginx LB"] --> G2["转发至 API-1 失败 (连接拒绝/502/503)"]
        G2 --> G3["Nginx proxy_next_upstream 同请求透明重放至 API-2"]
        G3 --> G4["API-2 用相同 PLAY_TOKEN_SECRET 正常响应 (业务 0 报错)"]
    end

    subgraph WKDrain["场景 B: Worker 优雅发版 (SIGTERM)"]
        D1["systemctl stop/restart worker"] --> D2["KillMode=mixed 仅通知 Go 主进程, 不杀子 ffmpeg"]
        D2 --> D3["停止抢新单 + /healthz 返回 503 draining"]
        D3 --> D4["等待手头转码跑完并写库后优雅退出 (默认上限 30m)"]
    end

    subgraph WKCrash["场景 C: Worker 硬件断电 / SIGKILL"]
        C1["Worker-1 进程猝死, 停止心跳"] --> C2["45s 后 transcode_jobs.lease_until 过期"]
        C2 --> C3["存活 Worker-2 后台 reclaimLoop (15s 巡检) 发现超时"]
        C3 --> C4["ReclaimExpiredJobs 原子重入队 (attempt+1 <= 3)"]
        C4 --> C5["Worker-2 抢单接管并覆盖上传, 任务自动恢复 ready"]
    end
```

### 4.4 流程四：衍生产物清理与 GC（`DELETE /api/derived`）

支持两种清理粒度（[server.go](../internal/gateway/server.go)）：
- **按编码定向清理**（传 `mode: "h264" | "h265" | "remux"`）：先取消 PG 中该编码的活跃任务（通过 Fencing 迫使正在跑的 Worker 立即中止并放弃回写），再按每批 500 个对象调用 S3 `DeleteObjects` 清空 `.stream-media/{etag}/{subdir}/`，并从 `streams_json` 移除该路状态，不影响其他编码与源索引。
- **全量清理**（传 `mode: "all"` 或省略，典型场景为**业务方删除源视频后触发**）：取消全部活跃任务 → 删除 `media_items` 索引行（级联清理 `watch_progress`）→ 检查同桶同 ETag 引用计数归零后，批量删除整个 `.stream-media/{etag}/` 前缀（含多路转码、字幕、封面），彻底释放桶计费空间。

---

## 5. 如何嫁接到现有的 S3 对象存储上

### 5.1 前置兼容性检查

只要现有对象存储满足以下 4 条标准 S3 能力，即可无缝嫁接，**无需修改存储引擎本身一行代码**：

1. **标准 S3 API 兼容**：支持 SigV4 签名与 `HeadBucket`、`HeadObject`、`GetObject`（含 `Range`）、`PutObject`、`ListObjectsV2`、`DeleteObjects`、`PresignGetObject`。
2. **多租户桶级权限**：每个业务方拥有独立 `AK/SK`，底层 S3 IAM 对越权桶访问返回 `403 Forbidden`（网关完全信任并透传此鉴权）。
3. **网络连通性**：
   - `S3_ENDPOINTS`（内网入口）：API 与 Worker 节点可内网高速访问（支持逗号分隔多节点自动探活）。
   - `S3_PUBLIC_ENDPOINT`（对外直通入口）：若需使用 `direct_url` 原画直通，终端浏览器需能访问该地址（**生产环境强烈建议填 S3 集群的统一 LB 域名/VIP**，避免写死单个存储节点 IP）。
4. **桶级 CORS（仅使用原画直通或跨源播放时需要）**：
   - 走网关 `/api/p/{token}/*` 的 CMAF 播放已由网关内置全量 CORS 头；
   - 若前端直接用 `direct_url` 访问 S3 并涉及 Canvas 截帧 / WebAudio / Fetch Range，建议在 S3 入口统一放行 `GET, HEAD, OPTIONS` 并暴露 `Content-Range, Accept-Ranges, Content-Length, ETag`。

### 5.2 主流 S3 实现适配参数对照表

| 现有 S3 类型 | `S3_USE_PATH_STYLE` | `S3_REGION` | 特别注意事项 |
| :--- | :--- | :--- | :--- |
| **SeaweedFS S3**（本项目生产验证目标） | `true` | `us-east-1`（任意非空即可） | 代码已将 AWS SDK v2 Checksum 设为 `WhenRequired`，避开 SeaweedFS 不识别 `x-amz-checksum-crc32` 导致 `PutObject` 报错的问题；`S3_ENDPOINTS` 可填多台 `:8333` 或前置 S3 LB |
| **MinIO** | `true` | `us-east-1`（或集群配置 Region） | `S3_ENDPOINTS` 指向 MinIO API 端口（如 `:9000`）或 LB；确保租户 Policy 对本桶具备 `s3:GetObject`、`s3:PutObject`、`s3:DeleteObject`、`s3:ListBucket` |
| **Ceph RGW** | `true`（未配泛域名时） | 按 RGW Zonegroup 配置 | 建议将 `S3_ENDPOINTS` 指向 RGW 前置 HAProxy/LVS；开启 RGW 桶 CORS 供直通播放 |
| **AWS S3 / 阿里云 OSS / 腾讯云 COS** | `false`（云厂商通常要求 Virtual-Host-Style） | 填真实 Region（如 `cn-hangzhou`） | `S3_ENDPOINTS` 与 `S3_PUBLIC_ENDPOINT` 填对应地域 Endpoint；若走云上内网 Endpoint 供 Worker 免费拉流，则 `S3_ENDPOINTS` 填内网域名、`S3_PUBLIC_ENDPOINT` 填外网/CDN 域名 |

### 5.3 存储侧与控制台的极小约定（零改造落地）

- **对象存储侧**：**零改动、零迁移、零新建派生桶**。
- **自研控制台侧**：**可暂时不做任何改造**；后续若控制台自带“对象文件浏览器”列表，只需在前端展示时忽略 `.stream-media/` 前缀目录即可（类似于 `.git/` 或 `.trash/` 隐藏目录）。
- **容量与水位线告警**：因派生分片落在租户自己桶内，现有 80%/90% 桶容量水位线告警自动覆盖转码占用，无需额外开发独立计费模块。

---

### 5.4 服务端分步部署方案（从小到大平滑演进）

#### 阶段一：单机 5 分钟 PoC 验证（`--role=all` + SQLite）

适合先在测试环境对接现有 S3 验证端到端效果，无需提前准备 PostgreSQL 或 Nginx：

```bash
# 1. 编译静态单二进制（零 CGO）
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" \
  -o bin/s3-stream-gateway ./cmd/gateway

# 2. 准备目标机环境：确认 ffmpeg 与 ffprobe 已在 PATH 中
ffmpeg -version && ffprobe -version

# 3. 编写 .env 并启动单机合设模式
cat > .env <<'EOF'
GATEWAY_ROLE=all
LISTEN_ADDR=:8090
S3_ENDPOINTS=http://<your-s3-internal-lb>:8333
S3_PUBLIC_ENDPOINT=https://<your-s3-public-domain>
S3_USE_PATH_STYLE=true
TRANSCODE_CONCURRENCY=1
FFMPEG_THREADS=2
EOF

./s3-stream-gateway --role=all
```

启动后浏览器访问 `http://<host>:8090/docs`，填入任意测试租户的 `AK/SK`、`bucket`、`object_key`，即可原地完成 `POST /api/play` → `POST /api/transcode` → 多清晰度试播 → `DELETE /api/derived` 全链路验证。

#### 阶段二：生产高可用解耦集群部署（`--role=api` + `--role=worker`）

1. **准备共享依赖（全集群仅需 2 项）**：
   - 在现有高可用 PostgreSQL 中创建一个空库与专用账号（如 `vod`），服务启动会自动建 3 张表。
   - 生成一把全集群统一密钥：`openssl rand -hex 32` 作为 `PLAY_TOKEN_SECRET`。

2. **部署无状态 API 节点（2~N 台，低配 2C/4G 即可扛高并发）**：
   - 使用 [s3-stream-gateway-api.service](../deploy/s3-stream-gateway-api.service) 启动 `--role=api`，配置 `DATABASE_URL`、`PLAY_TOKEN_SECRET`、`PUBLIC_BASE_URL`、`S3_ENDPOINTS`、`S3_PUBLIC_ENDPOINT`。
   - 将 API 节点挂入现有企业 SLB / Ingress（配置主动探活 `GET /api/health` 期望 HTTP `200`）或开源 Nginx LB（参考 [s3-stream-gateway-lb.conf](../deploy/nginx-ha/s3-stream-gateway-lb.conf)，采用被动 `max_fails` + `proxy_next_upstream` 摘流；Keepalived 探活本机 `:8088/nginx-stream-health`），务必关闭 `proxy_buffering`。

3. **部署弹性转码 Worker 节点（2~16 台，可与存储/计算节点混部限核）**：
   - 使用 [s3-stream-gateway-worker.service](../deploy/s3-stream-gateway-worker.service) 启动 `--role=worker`。
   - **生产 40C / 126GB 物理机推荐参数**（与 SeaweedFS 混部留足余量）：
     - `TRANSCODE_CONCURRENCY=2`、`FFMPEG_THREADS=6`
     - `TRANSCODE_TMP_DIR=/dev/shm/s3cmaf`（利用内存盘避免写放大损伤存储盘 IOPS）
     - `WORKER_HEALTH_ADDR=:8095`（接入 Prometheus/告警监控 `/healthz`）
     - systemd 配置 `KillMode=mixed`、`TimeoutStopSec=1800`、`CPUQuota=1600%`、`MemoryLimit=16G`（EL7）或 `MemoryMax=16G`（EL8+）。

---

### 5.5 业务方接入清单（约 20 行后端代码 + 标准播放器）

业务方原有 S3 SDK 上传、下载、权限管理代码**一行不改**，仅需在需要视频播放的业务接口中新增对网关的 HTTP 调用：

| 业务动作 | 调用目标 | 关键要点 |
| :--- | :--- | :--- |
| 1. 上传视频 | **原有 S3 SDK** | 完全不变 |
| 2. 展示桶内文件列表 | **原有 S3 SDK** | 过滤 `Key.startsWith(".stream-media/")` 隐藏目录 |
| 3. 获取播放地址 | `POST /api/play` | 服务端代填 `X-S3-Access-Key` / `X-S3-Secret-Key`（**严禁暴露给前端**）；按需指定 `codec`（`h264` / `h265` / `remux`）或省略走默认策略；把返回的 `mode`、`direct_url` / `dash_url` / `hls_url` 透传给前端 |
| 4. 触发多码率转码 | `POST /api/transcode` + 轮询 `POST /api/transcode/status` | 可在上传回调后自动触发，也可由用户按需点击；自由指定 `mode` 与 `resolutions: ["original","720p","360p"]` |
| 5. 保存/续播断点 | `POST /api/progress` | 传 `viewer_id` 与当前秒数，下次调 `/api/play` 带同 `viewer_id` 自动带回断点 |
| 6. 删除源视频时回收衍生存储 | `DELETE /api/derived` | 业务方删除 S3 源对象后顺手调用一次（传 `bucket`、`object_key`），自动清空 `.stream-media/{etag}/` 与索引 |

**业务后端最小接入伪代码（Node.js / Go / Java / Python 通用逻辑）**：

```javascript
// 1) 获取播放信息（在业务方后端调用，租户 AK/SK 绝不下发给终端浏览器）
const playRes = await fetch(`${STREAM_GATEWAY_URL}/api/play`, {
  method: "POST",
  headers: {
    "Content-Type": "application/json",
    "X-S3-Access-Key": tenantAK,
    "X-S3-Secret-Key": tenantSK,
  },
  body: JSON.stringify({
    bucket: "my-bucket",
    object_key: "videos/demo.mp4",
    codec: "h264",       // 可选: "h264" | "h265" | "remux"，省略走默认策略
    viewer_id: currentUserId,
  }),
}).then(r => r.json());

// 2) 若需要多码率/指定编码且尚未转码，异步触发转码
if (playRes.mode === "needs_transcode") {
  await fetch(`${STREAM_GATEWAY_URL}/api/transcode`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-S3-Access-Key": tenantAK,
      "X-S3-Secret-Key": tenantSK,
    },
    body: JSON.stringify({
      bucket: "my-bucket",
      object_key: "videos/demo.mp4",
      mode: "h264",
      resolutions: ["original", "720p", "360p"],
    }),
  });
}
// 3) 将 playRes 中的 direct_url / dash_url / hls_url / thumb_url 返回给前端播放器
```

**终端播放器选型矩阵**：

| 终端环境 | `mode == "direct"` | `mode == "cmaf"` 推荐接入方式 |
| :--- | :--- | :--- |
| **Web（Chrome / Edge / Firefox）** | 原生 `<video src={direct_url}>` | **Shaka Player** 或 `dash.js` 播放 `dash_url`（支持 H.264 / H.265 硬件解码与 ABR） |
| **Safari / macOS / iOS / 微信小程序** | 原生 `<video src={direct_url}>` | 原生 `<video>` 或 `AVPlayer` 直接播放 `hls_url`（`master.m3u8` 兼容 Apple `hvc1` 规范） |
| **Android App** | `ExoPlayer` / `Media3` | `ExoPlayer` / `Media3` 直接播放 `dash_url` 或 `hls_url` |

---

### 5.6 生产上线前检查清单（Checklist）

- [ ] **统一密钥**：所有 `api` 与 `worker` 节点的 `PLAY_TOKEN_SECRET` 完全一致（64 位随机十六进制），且开启配置文件权限 `0600`。
- [ ] **对外域名配置**：`PUBLIC_BASE_URL` 配置为对外流媒体 HTTPS 域名；`S3_PUBLIC_ENDPOINT` 配置为 S3 集群统一 LB 域名而非单机 IP。
- [ ] **高可用 PostgreSQL**：`DATABASE_URL` 指向主备高可用 PG 实例（非单点测试库），连接池充足（每个 API/Worker 进程默认上限 25 连接）。
- [ ] **入口 LB 调优**：Nginx / SLB 已关闭缓冲（`proxy_buffering off`）、开启 `proxy_next_upstream` 故障重放、并对 `/api/health` 配置主动探活。
- [ ] **Worker 隔离与优雅停机**：systemd 已启用 `KillMode=mixed`、`TimeoutStopSec=1800`、`CPUQuota` 与内存限制，且 `TRANSCODE_TMP_DIR` 指向充足空间的 `tmpfs` 或独立高速盘。
- [ ] **监控告警接入**：采集 API `GET /api/health` 中的 `queue.queued` / `queue.running` / `db_ok`，以及各 Worker `:8095/healthz` 的 `active_jobs` / `draining` 状态，在队列积压持续上升时横向扩增 Worker 节点。

---

## 6. 延伸参考

- 仓库总览与快速启动：[README.md](../README.md)
- 交互式分层架构图：[architecture.html](architecture.html)
- 6 场景高可用混沌演练验收报告：[HA-ACCEPTANCE-REPORT.md](HA-ACCEPTANCE-REPORT.md)
- 自动化高可用测试脚本：[ha_chaos_test.mjs](../scripts/ha_chaos_test.mjs)
