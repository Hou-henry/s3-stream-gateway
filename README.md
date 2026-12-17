# S3 Stream Gateway (v2.2)

面向 **多租户 SeaweedFS S3 生产集群** 的极简流媒体伴生网关（零 CGO 单二进制、零 Redis、零 PostgreSQL、零控制台改造）。

业务方继续沿用原有的 S3 SDK 与自有 `AK/SK` 往自己 Bucket 上传视频；需要在线播放或转码时，由**业务方后端**携带自有 S3 凭证调用本服务，终端播放器永不接触明文密钥。

## 核心特性

- **纯标准 S3 接入（零 Filer 依赖）**：管理接口由 SeaweedFS S3 IAM 直接校验租户对 Bucket 的权限，跨租户请求自动返回 `403`。
- **多编码共存 + 自由分辨率选择**：
  - 支持 **`h264`**（全端通用）、**`h265`**（HEVC 省约 35% 码率，自动写入 `-tag:v hvc1` 并规范化 RFC 6381 `hvc1.1.6.L120.90` 清单）与 **`remux`**（无损 `-c:v copy` 极速封装，仅原画）；不同编码分目录共存（`cmaf/`、`cmaf_h265/`、`cmaf_remux/`）。
  - 支持自由选择 **`{original(原画), 1080p, 720p, 360p}`** 中任意 1~4 种分辨率组合，自动防上采样（不放大）与同高度去重。
  - `POST /api/play` 由业务方直接按 `codec` 指定 `{h264, h265, remux}`（精准命中目标编码，省略时有转码优先、否则原画直通）。
- **双路径数据面 & 终端零密钥泄露**：
  - **原画直通（`direct_url`）**：兼容视频（8-bit H.264 MP4 / WebM）签发短期 **S3 Presigned GET URL**，终端直接连接 SeaweedFS `:8333` 走 HTTP 206 拖拽秒播，**不经过网关**（零转码、零额外存储、零网关流量）。
  - **CMAF 自适应流（`dash_url` / `hls_url`）**：返回无状态 **AES-256-GCM 加密短效 URL**（`/api/p/{token}/...`），当前由网关解密令牌并流式代理拉取 `.m4s`（补齐 CORS 与 1 年 `immutable` 强缓存），AK/SK 吊销秒级失效。
- **同桶隐藏目录 + 水位线自然闭环**：派生文件写入业务方自有桶 `.stream-media/{etag}/`，自然计入已有容量统计与 80%/90% 水位线告警；支持全清或按编码单独清理（`DELETE /api/derived`）。
- **纯 CPU 节点友好（当前单进程合设）**：当前为「HTTP 网关 + SQLite WAL + 进程内 Worker 协程池」单进程合设形态，`libx264` / `libx265` 强制显式线程限核（`-threads` + `x265 pools`），首次访问 Range `ffprobe` 懒探测，绝不全集群扫桶。
- **内置零 CDN 在线文档与分接口调试台**：启动即提供 `/docs`（内置本地 `shaka-player.compiled.js`、6 个接口独立配置 Tab 与独立响应面板、多编码状态卡片、自动轮询与清晰度 ABR/锁档试播）与 `/openapi.json`（OpenAPI 3.0.3）。

---

## 架构说明与演进提示

- **架构图**：详见 [docs/architecture.html](docs/architecture.html)（浏览器直接打开交互查看）与 [docs/PRD-seaweedfs-multitenant-integration.md](docs/PRD-seaweedfs-multitenant-integration.md)。
- **当前部署形态（v2.2 单进程合设）**：
  - HTTP 网关、SQLite WAL 与转码 Worker 协程池合设于单个二进制中，部署最简；重启进程会中断当前进行中的转码任务（重启后自动重置状态）。
  - **后续横向扩展演进方向**（按需开启）：
    1. **网关与 Worker 解耦**：引入共享任务表 + `--role=api|worker|all`，API 无状态多活，多台 40 核物理机独立跑 Worker 分担 H.265 软编算力；
    2. **CMAF 流量卸载**：SeaweedFS 桶配置 CORS 后，可将 `/api/p/{token}/*.m4s` 切换为 `302 Found` 重定向到短期 S3 Presigned GET，直接卸载 99%+ 网关出网带宽。

---

## 快速启动

### 1. 配置环境变量
```bash
cp .env.example .env
# 填入 S3_ENDPOINTS / S3_PUBLIC_ENDPOINT / PUBLIC_BASE_URL 等配置
```

### 2. 编译与运行（Go 1.23+，零 CGO）
```bash
# 本地运行
go run ./cmd/gateway

# 交叉编译 Linux x86_64 单二进制（内置 /docs 与 Shaka Player）
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/s3-stream-gateway ./cmd/gateway
```

### 3. Docker Compose 启动
```bash
docker compose up -d --build
```

### 4. 打开在线接口文档与调试台
- 在线文档与调试台：`http://<host>:8090/docs`
- OpenAPI 3.0.3 规范：`http://<host>:8090/openapi.json`
- 健康检查：`GET http://<host>:8090/api/health`

---

## 核心 API 速览

管理接口由**业务方后端**调用，Header 携带 `X-S3-Access-Key`、`X-S3-Secret-Key`：

| 方法与路径 | 说明 |
| :--- | :--- |
| `GET /api/health` | 健康检查、活跃 S3 节点、`h264/h265` 编码器、支持分辨率与限核配置（无需鉴权） |
| `POST /api/play` | 首次懒探测 + 播放地址签发：业务方直接指定 `codec`（`h264` / `h265` / `remux`，省略则已转码优先、否则原画直通），返回 `direct_url`、加密 `dash_url / hls_url` 及所有已就绪 `streams` |
| `POST /api/transcode` | 触发异步 CMAF 转码：指定 `mode`（`h264` / `h265` / `remux`）、`resolutions`（`["original","1080p","720p","360p"]` 任意 1~4 档）与 `force` |
| `POST /api/transcode/status` | 查询转码进度（支持按 `mode` 筛选 + 返回全量 `streams` 进度、耗时、码率与占用字节） |
| `DELETE /api/derived` | 清理 `{bucket}/.stream-media/{etag}/`（支持 `mode: "all"` 全清或按 `h264/h265/remux` 单独清理） |
| `POST /api/progress` | 按 `viewer_id` 保存终端用户观看断点 |
| `GET /api/p/{token}/{path...}` | 终端无状态 CMAF / 字幕 / 封面播放数据面（无需 AK/SK 头，带 1 年强缓存头） |
| `GET /docs` / `/docs/shaka-player.compiled.js` | 离线可用的在线文档、分接口调试台与内置 Shaka Player 静态资源 |
