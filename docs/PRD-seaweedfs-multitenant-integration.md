# S3 Stream Gateway 接入需求与当前架构文档（v2.2 零控制台改动版）

| 文档属性 | 内容 |
| :--- | :--- |
| **文档版本** | **v2.2**（控制台零改动 · H.264 / H.265 / Remux · 自定义分辨率 · 分接口离线调试台） |
| **核心定位** | 在现有 SeaweedFS S3 之上旁路部署单个 Go 流媒体伴生服务，直接面向已有 S3 业务方开放 |
| **已有系统改动量** | **自研控制台前端 0 改动、自研控制台后端 0 改动、SeaweedFS 存储内核 0 改动** |
| **外部依赖增量** | **零新增中间件**（无 Redis、无 PostgreSQL、无租户凭证池、无外网 CDN 依赖） |
| **权限与安全模型** | 管理接口由业务方后端带自有 S3 `AK/SK` 直调（由 SeaweedFS S3 IAM 校验桶权限）；终端播放使用短期 Presigned GET 或无状态 **AES-256-GCM 加密令牌**，终端永不接触明文 `AK/SK` |
| **部署与数据面形态** | 当前为 **API 网关 + 转码 Worker 同进程合设**；**原画直通 (`direct_url`) 直连 S3 不过网关**，**CMAF 分片流目前经网关 `/api/p/{token}/*` 代理** |
| **算力与容量策略** | 纯 CPU 物理机（生产 40C/126GB × 8→16 节点，`-threads` + `x265 pools` 限核）；派生文件写入业务方自有桶 `.stream-media/{etag}/`，沿用现有 80%/90% 水位线告警 |

> 可视化交互架构图见同目录 [architecture.html](architecture.html)。

---

## 1. 当前系统架构与双路径数据流

```mermaid
flowchart LR
    BizApp["业务方前端 / App（video / Shaka / Safari / AVPlayer / ExoPlayer）"]
    BizSvr["业务方后端（持有自有 S3 AK/SK）"]
    subgraph GW["新增 · s3-stream-gateway :8090（当前单进程合设）"]
        API["管理 API + /docs 分Tab调试台\n（内置 Shaka Player · OpenAPI 3.0）"]
        PROXY["AES-256-GCM 播放代理\n/api/p/{token}/*（1年强缓存）"]
        WORKER["进程内转码 Worker + SQLite WAL\n（H.264 / H.265 / Remux · 内存队列限核）"]
    end
    S3["现有 SeaweedFS S3 集群 :8333\n（IAM 门禁 + 业务方自有 Bucket）"]

    BizSvr -->|1. 上传视频（原 S3 SDK 零改动）| S3
    BizSvr -->|2. POST /api/play 或 /api/transcode（带 AK/SK）| API
    API -->|3. IAM 校验 / Range ffprobe 懒探测| S3
    API --> WORKER
    WORKER -->|4. 读写 .stream-media/{etag}/{cmaf,cmaf_h265,cmaf_remux}/| S3
    API -->|5. 返回 direct_url 或加密 dash_url / hls_url| BizSvr
    BizSvr -->|6. 透传播放地址给终端（零密钥泄露）| BizApp
    BizApp -.->|7a. 原画直通：Presigned GET 206 直连 S3（不过网关）| S3
    BizApp -->|7b. CMAF 流：GET /api/p/{token}/*（经网关代理）| PROXY
    PROXY -->|8. 解密令牌 GetObject 流式转发| S3
```

### 1.1 关键架构事实（透明说明）
1. **视频流是否过网关？**
   - **原画直通（`direct_url`）不过网关**：终端持短期 S3 Presigned GET URL 直接连接 SeaweedFS `:8333` 走 HTTP 206 Range 拖拽秒播，网关零视频流量开销。
   - **CMAF 流（`dash_url` / `hls_url`，即 H.264 / H.265 / Remux）当前会过网关**：由于私有桶要求每个 `.m4s` 分片独立带 AWS SigV4 签名，当前由 `/api/p/{token}/*` 解密 AES-256-GCM 令牌后向 SeaweedFS `GetObject` 并 `io.Copy` 转发，同时补齐 CORS 与 `Cache-Control: public, max-age=31536000, immutable`。
2. **网关与转码 Worker 是否耦合？**
   - **当前同进程合设**：HTTP 服务、本地 SQLite WAL 和内存 `chan transcodeJob` Worker 池在同一进程内运行，通过 `TRANSCODE_CONCURRENCY`、`FFMPEG_THREADS` 与 systemd `CPUQuota / MemoryMax` 限制资源争抢。重启进程会中断进行中的转码任务（启动时自动重置残留状态）。
3. **跨租户隔离与零密钥落盘**
   - 租户 A 用自己的 `AK/SK` 尝试访问租户 B 的 Bucket 时，SeaweedFS S3 IAM 直接返回 `403`。
   - `AK/SK` 仅在单次请求或转码协程运行期驻留内存，绝不写入 SQLite 或日志（错误输出自动脱敏 Presigned URL 查询参数）。

---

## 2. 多编码与自定义分辨率策略（v2.2）

### 2.1 三种编码模式与同桶目录隔离
同一源对象可同时保留多套编码产物，按子目录物理隔离在业务方自有桶中：

| `mode` | 编码器（纯 CPU） | 存储目录 | 码率与兼容性特征 |
| :--- | :--- | :--- | :--- |
| **`h264`**（默认） | `libx264`（`veryfast`, High） | `.stream-media/{etag}/cmaf/` | 全端兼容（Chrome / Edge / Firefox / Safari / iOS / Android） |
| **`h265`** | `libx265`（`veryfast`, `pools=N`） | `.stream-media/{etag}/cmaf_h265/` | 同画质省约 **35%** 码率（`0.65x` 阶梯系数），自动写 `-tag:v hvc1` 并将清单规范化为 RFC 6381 `hvc1.1.6.L120.90` |
| **`remux`** | `-c:v copy`（零重编） | `.stream-media/{etag}/cmaf_remux/` | 仅支持 `original` 原画（8-bit H.264/HEVC 源片），秒级无损封装 |

### 2.2 用户自选分辨率 `{original(原画), 1080p, 720p, 360p}`
- 调用 `POST /api/transcode` 时可任选 1~4 种（兼容中文 `"原画"` 与 `"original"`）：
  - **自动防放大（不上采样）**：高于源片高度的选项自动裁剪；若所选档位全部高于源片，安全回退为 `["original"]`。
  - **自动去重**：例如 1080p 源片同时勾选 `["original", "1080p"]` 只编码 1 路 1080p。
  - **省略 `resolutions` 时**：按源片高度自动生成默认阶梯（`≥1080p` → `1080p+720p`；`≥720p` → `720p+360p`；更低 → `original`）。
  - **单档原画极速快速路径**：若源片本身已是目标编码且仅选 `["original"]`，自动走无损 remux（约 0.2s 完成）。
  - **更换分辨率组合自动重跑**：同一 `mode` 传入不同 `resolutions` 时，无需传 `force: true` 也会自动覆盖重编。

---

## 3. 业务方接入需要做什么？

### 3.1 S3 上传与存储（0 改动）
- 继续用现有 S3 SDK、自有 `AK/SK` 往自己 Bucket 上传视频。
- **2 点小配合**：
  1. 列桶遍历（`ListObjectsV2`）时忽略 `.stream-media/` 前缀目录；
  2. 删源视频后顺带调一次 `DELETE /api/derived` 回收派生缓存（避免继续占用容量触发 80%/90% 水位线告警）。

### 3.2 业务方后端（约 20 行 HTTP 调用）
- **获取播放地址**：调用 `POST /api/play`（Header 传自有 `X-S3-Access-Key` / `X-S3-Secret-Key`），按业务需要直接传 `codec: "h264" | "h265" | "remux"`（或不传走智能默认）：
  - 指定了 `codec`：已就绪返回 `mode: "cmaf"` + `active_codec`；转码中返回 `mode: "transcoding"`；尚未转码返回 `mode: "needs_transcode"`（响应中始终附带 `direct_url` 与其它已就绪 `streams` 供自主降级）。
  - 未指定 `codec`：有任意已就绪转码流优先返回 `mode: "cmaf"`；尚未转码且源片可播时返回 `mode: "direct"` 原画直通。
- **按需触发转码**：调用 `POST /api/transcode` 指定 `mode` 与 `resolutions`，再轮询 `POST /api/transcode/status`。

### 3.3 业务方前端 / App 播放对接
- `mode == "direct"`：**0 改动**，原生 `<video src={direct_url} />` 直连 S3 播放。
- `mode == "cmaf"`：
  - **Web**：Chrome/Edge/Firefox 用 `shaka-player` 播 `dash_url`（支持手动切换清晰度 / ABR）；Safari 用原生 `<video src={hls_url} />`。
  - **iOS / 小程序**：直接将 `hls_url` 传给原生 `AVPlayer` / `<video>`。
  - **Android**：将 `dash_url` 或 `hls_url` 传给 `ExoPlayer` / `Media3`。

---

## 4. 核心接口一览（在线文档位于 `/docs` 与 `/openapi.json`）

管理类接口均由**业务方后端**通过内网/HTTPS 调用，Header 携带：`X-S3-Access-Key`、`X-S3-Secret-Key`。

| 方法与路径 | 说明 | 核心入参 / 响应 |
| :--- | :--- | :--- |
| `GET /docs` | 在线交互式接口文档与分接口 Tab 调试台（内置本地 Shaka Player，零外部 CDN） | HTML |
| `GET /docs/shaka-player.compiled.js` | 内置 Shaka Player 静态资源（供内网离线试播 DASH/HLS 与切换清晰度） | JS (`max-age=86400`) |
| `GET /openapi.json` | OpenAPI 3.0.3 标准规范（可导入 Postman / Apifox） | JSON |
| `GET /api/health` | 健康检查、活跃 S3 节点、`h264/h265` 编码器与支持分辨率列表（免鉴权） | `{ version, s3_endpoint, encoders, supported_modes, supported_resolutions }` |
| `POST /api/play` | 首次懒探测 + 播放地址签发（直接指定 `codec: h264\|h265\|remux`，省略则已转码优先、否则原画直通） | 入：`{ bucket, object_key, codec?, viewer_id?, ttl_sec? }`<br>出：`{ mode, active_codec, direct_url, dash_url, hls_url, streams, thumb_url, subtitles, media, progress }` |
| `POST /api/transcode` | 触发异步 CMAF 转码（`h264` / `h265` / `remux` + 自由勾选分辨率） | 入：`{ bucket, object_key, mode?, resolutions?: ["original","1080p","720p","360p"], force? }`<br>出：`202` + `{ id, etag, mode, status, resolved_resolutions, renditions }` |
| `POST /api/transcode/status` | 查询转码进度（支持按 `mode` 筛选 + 返回全量 `streams` 映射） | 入：`{ bucket, object_key, mode? }`<br>出：`{ id, status, mode, progress, derived_bytes, encode_sec, streams, error }` |
| `DELETE /api/derived` | 清理 `.stream-media/{etag}/`（支持全清或按单一编码精准清理） | 入：`{ bucket, object_key?, etag?, mode?: "all"\|"h264"\|"h265"\|"remux" }`<br>出：`{ deleted_index, gc_objects }` |
| `POST /api/progress` | 保存终端观看断点（按 `viewer_id` 区分用户） | 入：`{ bucket, object_key, viewer_id?, position, duration }` |
| `GET /api/p/{token}/{path...}` | 终端无状态 CMAF / 字幕 / 封面数据面（无需 AK/SK 头） | 解密验证后代理 `{bucket}/.stream-media/{etag}/{path}`，支持 206 与 1 年强缓存 |

---

## 5. 部署规格与后续演进路线

### 5.1 测试集群当前部署（与旧服务完全隔离）
- **旧服务（完全不动）**：`10.19.1.93:8080`（`/opt/s3-stream-media`，`s3-stream-media.service`）
- **新服务（v2.2，独立目录/端口/systemd）**：`10.19.1.93:8090`（`/opt/s3-stream-gateway`，`s3-stream-gateway.service`，4 核测试机限制 `CPUQuota=200%`、`MemoryMax=2G`、`TRANSCODE_CONCURRENCY=1`、`FFMPEG_THREADS=2`）
- **在线文档与调试台**：`http://10.19.1.93:8090/docs`（OpenAPI：`http://10.19.1.93:8090/openapi.json`）
- **测试机实测参考（2 核限流）**：
  - 单档原画 Remux：`0.21s`
  - 4K 8s 样本 `libx264` 双档（`1080p+360p`）：`55.01s`（`4.95 MB`）
  - 4K 8s 样本 `libx265` 三档（`2160p+720p+360p`）：`357.22s`（`7.12 MB`，`veryfast` 预设）

### 5.2 生产集群建议（40C / 126GB × 8→16 物理机）
- 单机试跑阶段：部署 1 台 `s3-stream-gateway`，systemd 限制 `CPUQuota=1600%`（≤ 16 核）、`MemoryMax=16G`，环境变量 `TRANSCODE_CONCURRENCY=2`、`FFMPEG_THREADS=6`、`TRANSCODE_TMP_DIR=/dev/shm/s3cmaf`。
- 规模化演进（按需分步实施，无需推倒重来）：
  1. **API 网关与转码 Worker 拆分（`--role=api|worker|all`）**：将 SQLite 替换为共享元数据库/任务表（凭据密文 AES-256-GCM 暂存、转完即清），API 无状态多活、多台物理机独立扩充 H.265 转码算力，发版不中断长视频转码。
  2. **CMAF 分片 `302` 直连 S3（可选卸载流量）**：在 SeaweedFS 桶侧开启业务域名 CORS 后，将 `/api/p/{token}/*.m4s` 改为离线签发短期 Presigned GET 返回 `302 Found`，终端直连 S3 拉切片，卸掉 99%+ 网关带宽。
  3. **纯 CPU H.265 加速**：将 `libx265` 默认预设调优为可配置的 `superfast` + `rc-lookahead=10`，预计可提速 2.5~3 倍并降低约 40% 内存峰值。
