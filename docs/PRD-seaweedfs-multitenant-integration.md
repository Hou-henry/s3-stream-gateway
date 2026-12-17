# S3 Stream Gateway 接入需求与业务方使用文档（v2.1 零控制台改动版）

| 文档属性 | 内容 |
| :--- | :--- |
| **文档版本** | v2.2（控制台零改动 · 支持 H.264/H.265/Remux + 自定义分辨率） |
| **核心定位** | 在现有 SeaweedFS S3 之上旁路部署单个 Go 流媒体伴生服务，直接面向已有 S3 业务方开放 |
| **已有系统改动量** | **自研控制台前端 0 改动、自研控制台后端 0 改动、SeaweedFS 存储内核 0 改动** |
| **外部依赖增量** | **零新增中间件**（无 Redis、无 PostgreSQL、无租户凭证池） |
| **权限与安全模型** | 管理接口由业务方后端带自有 S3 `AK/SK` 直调（由 SeaweedFS S3 IAM 校验桶权限）；终端播放地址使用无状态 **AES-256-GCM 加密短效令牌**，浏览器永不接触 `AK/SK` |
| **算力与容量策略** | 纯 CPU 物理机（生产 40C/126GB × 8→16 节点，`-threads 6` 限核）；派生文件写入业务方自有桶 `.stream-media/{etag}/`，沿用现有 80%/90% 软水位线告警 |

---

## 1. 架构与数据流

```mermaid
flowchart LR
    BizApp["业务方前端 / App（video / Shaka / AVPlayer）"]
    BizSvr["业务方后端（持有自有 S3 AK/SK）"]
    GW["新增 · s3-stream-gateway（单 Go 二进制 · SQLite WAL · 内存转码协程）"]
    S3["现有 SeaweedFS S3 集群 (:8333)（IAM 鉴权 + 业务方自有 Bucket）"]

    BizSvr -->|1. 上传视频（原 S3 SDK 零改动）| S3
    BizSvr -->|2. POST /api/play 或 /api/transcode（带自有 AK/SK）| GW
    GW -->|3. 用该 AK/SK 访问 S3（IAM 自动拦截跨桶越权）| S3
    GW -->|4. 返回 direct_url 或加密令牌 dash_url / hls_url| BizSvr
    BizSvr -->|5. 透传播放地址给终端（零密钥泄露）| BizApp
    BizApp -.->|6a. 原画直通：Presigned GET 206 直连 S3| S3
    BizApp -->|6b. CMAF 播放：GET /api/p/{token}/...| GW
```

### 为什么足够安全且极简？
1. **跨租户硬隔离由 SeaweedFS IAM 兜底**：租户 A 传入 A 的 `AK/SK` 尝试操作租户 B 的 Bucket 时，`s3-stream-gateway` 用 A 的凭证请求 SeaweedFS S3，IAM 立即返回 `403`。
2. **终端零密钥暴露**：
   - 兼容格式（8-bit H.264 MP4 等）返回标准短期 **S3 Presigned GET URL**，浏览器直连 SeaweedFS 走 HTTP 206 拖拽播放。
   - CMAF 播放返回无状态 **AES-256-GCM 加密短效 URL**（`/api/p/{token}/cmaf/manifest.mpd`、`master.m3u8`），令牌仅服务端可解、不可篡改、限定单 `{bucket}/.stream-media/{etag}/` 且定时过期；一旦业务方在 SeaweedFS 吊销/轮换 AK/SK，旧令牌立即失效。
3. **不存密钥**：`AK/SK` 仅在单次请求或转码协程运行期驻留内存，严禁写入 SQLite 或日志。

---

## 2. 业务方接入需要做什么？

### 2.1 S3 上传与存储（0 改动）
- 业务方继续用现有 S3 SDK、自有 `AK/SK` 往自己 Bucket 上传视频。
- **2 点小配合**：
  1. 若业务代码会遍历自己 Bucket（`ListObjectsV2`），过滤掉 `.stream-media/` 前缀目录；
  2. 业务方删除源视频时，顺带调一次 `DELETE /api/derived` 回收 `.stream-media/{etag}/`（不删不影响功能，但会继续占用容量计入 80%/90% 水位线）。

### 2.2 业务方后端（加 1~2 个 HTTP 调用，约 20 行代码）
- **获取播放地址**：把原本用 S3 SDK 本地签 Presigned URL 的逻辑，替换为调用 `POST /api/play`（Header 传自有 `X-S3-Access-Key` / `X-S3-Secret-Key`），将结果原样返回给业务前端。
- **按需触发转码**：若返回 `mode: "needs_transcode"`（如 MKV/MOV/HEVC 10-bit）或业务需要弱网多清晰度 ABR / H.265 省流，调用 `POST /api/transcode`（`mode: "remux" | "h264" | "h265"`，并可自由传入 `resolutions` 如 `["original","1080p","720p","360p"]` 任意组合），再轮询 `POST /api/transcode/status`。

### 2.3 业务方前端 / App 播放对接
- `mode == "direct"`：**0 改动**，原生 `<video src={direct_url} />` 直接播放。
- `mode == "cmaf"`：
  - **Web**：Chrome/Edge/Firefox 用 `shaka-player`（或 `dash.js`）播 `dash_url`；Safari 原生 `<video src={hls_url} />` 或 `hls.js` 播 `hls_url`。
  - **iOS / 小程序**：直接将 `hls_url` 传给系统原生 `AVPlayer` / `<video>`。
  - **Android**：将 `dash_url` 或 `hls_url` 传给 `ExoPlayer` / `Media3`。

---

## 3. 核心接口一览（在线文档位于服务 `/docs` 与 `/openapi.json`）

管理类接口均由**业务方后端**通过内网/HTTPS 调用，Header 携带：`X-S3-Access-Key`、`X-S3-Secret-Key`。

| 方法与路径 | 说明 | 核心入参 / 响应 |
| :--- | :--- | :--- |
| `GET /docs` | 在线交互式接口文档（支持页面直接调试） | HTML（零外部 CDN，内网直开） |
| `GET /openapi.json` | OpenAPI 3.0.3 标准规范（可导入 Postman/Apifox） | JSON |
| `GET /api/health` | 服务健康检查、活跃 S3 节点、`h264/h265` 编码器与支持分辨率列表 | `{ status, s3_endpoint, encoders, supported_modes, supported_resolutions }` |
| `POST /api/play` | 首次懒探测 + 播放地址签发（业务方直接指定 `codec: h264\|h265\|remux`，省略则优先已转码流、否则原画直通） | 入：`{ bucket, object_key, codec?, viewer_id?, ttl_sec? }`<br>出：`{ mode, active_codec, direct_url, dash_url, hls_url, streams, thumb_url, subtitles, media, progress }` |
| `POST /api/transcode` | 触发异步 CMAF 转码（`remux` / `h264` / `h265` + 自由勾选分辨率） | 入：`{ bucket, object_key, mode?, resolutions?: ["original","1080p","720p","360p"], force? }`<br>出：`202` + `{ id, etag, mode, status, resolved_resolutions, renditions }` |
| `POST /api/transcode/status` | 查询转码进度（支持按 `mode` 筛选 + 返回全量 `streams` 映射） | 入：`{ bucket, object_key, mode? }`<br>出：`{ id, status, mode, progress, derived_bytes, encode_sec, streams, error }` |
| `DELETE /api/derived` | 删源视频后清理 `.stream-media/{etag}/`（支持按编码单独清理） | 入：`{ bucket, object_key, etag?, mode?: "all"\|"h264"\|"h265"\|"remux" }`<br>出：`{ deleted_index, gc_objects }` |
| `POST /api/progress` | 保存终端观看断点（支持按 `viewer_id` 区分用户） | 入：`{ bucket, object_key, viewer_id?, position, duration }` |
| `GET /api/p/{token}/{path...}` | 终端无状态 CMAF / 字幕 / 封面数据面（无需 AK/SK 头） | 解密验证后透传 `{bucket}/.stream-media/{etag}/{path}`，支持 206 与长缓存 |

---

## 4. 部署规格与隔离策略

### 4.1 生产集群建议（40C / 126GB × 8→16 物理机）
- 选 1 台（后续按量扩展）部署 `s3-stream-gateway` 单二进制；systemd 限制 `CPUQuota=1600%`（≤ 16 核）、`MemoryMax=16G`。
- 环境变量：`TRANSCODE_CONCURRENCY=2`、`FFMPEG_THREADS=6`、`TRANSCODE_TMP_DIR=/dev/shm/s3cmaf`。
- 桶 CORS（业务 Web 端如需跨源字幕或 XHR 直连）：允许业务域名 `GET/HEAD`，暴露 `Content-Range`、`Content-Length`、`Accept-Ranges`、`ETag`。

### 4.2 测试集群部署隔离（与旧服务零冲突）
- **旧服务（完全不动）**：`10.19.1.93:8080`（`/opt/s3-stream-media`，`s3-stream-media.service`）
- **新服务（独立目录、独立端口、独立 systemd）**：`10.19.1.93:8090`（`/opt/s3-stream-gateway`，`s3-stream-gateway.service`，测试机 4 核配置 `TRANSCODE_CONCURRENCY=1`、`FFMPEG_THREADS=2`）
- **在线文档地址**：`http://10.19.1.93:8090/docs`（OpenAPI：`http://10.19.1.93:8090/openapi.json`）
