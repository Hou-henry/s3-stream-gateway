package gateway

import (
	_ "embed"
	"encoding/json"
	"net/http"
)

//go:embed docs.html
var docsHTML []byte

//go:embed assets/shaka-player.compiled.js
var shakaPlayerJS []byte

func (s *Server) handleOpenAPIJSON(w http.ResponseWriter, r *http.Request) {
	base := s.baseURL(r)
	spec := map[string]any{
		"openapi": "3.0.3",
		"info": map[string]any{
			"title":       "S3 Stream Gateway API",
			"version":     "3.2.0",
			"description": "面向 SeaweedFS S3 业务方的高可用多租户流媒体网关：支持 --role=api|worker|all 解耦部署（PostgreSQL FOR UPDATE SKIP LOCKED 分布式任务队列 + 心跳租约自动故障转移 + 无状态 API 多活）、H.264 / H.265 (HEVC) / 无损 Remux 与自由选择 {original(原画), 1080p, 720p, 360p} 分辨率组合。",
		},
		"servers": []map[string]any{
			{"url": base, "description": "当前部署节点"},
		},
		"components": map[string]any{
			"securitySchemes": map[string]any{
				"S3AccessKey": map[string]any{"type": "apiKey", "in": "header", "name": "X-S3-Access-Key"},
				"S3SecretKey": map[string]any{"type": "apiKey", "in": "header", "name": "X-S3-Secret-Key"},
			},
			"schemas": map[string]any{
				"PlayRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "demo.mp4"},
						"codec":      map[string]any{"type": "string", "enum": []string{"", "h264", "h265", "remux"}, "description": "指定播放编码（h264 / h265 / remux）；指定后精准匹配该编码（未转码返回 needs_transcode），省略则优先返回已就绪转码流，无转码且源片可播时走 direct 原画直通"},
						"viewer_id":  map[string]any{"type": "string", "example": "user_1001"},
						"ttl_sec":    map[string]any{"type": "integer", "minimum": 60, "maximum": 14400, "default": 7200},
					},
				},
				"TranscodeRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "movie.mkv"},
						"mode":       map[string]any{"type": "string", "enum": []string{"h264", "h265", "remux"}, "default": "h264", "description": "h264=通用兼容；h265=HEVC省约35%码率；remux=无损极速封装（仅original）"},
						"resolutions": map[string]any{
							"type":        "array",
							"description": "自由选择要生成的分辨率（1~4 种，支持原画/1080p/720p/360p，自动防上采样与去重；不传则按源分辨率自动匹配默认阶梯）",
							"items":       map[string]any{"type": "string", "enum": []string{"original", "1080p", "720p", "360p"}},
							"example":     []string{"1080p", "720p", "360p"},
						},
						"force": map[string]any{"type": "boolean", "default": false},
					},
				},
				"StatusRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "movie.mkv"},
						"mode":       map[string]any{"type": "string", "enum": []string{"", "h264", "h265", "remux"}, "description": "可选：查询特定编码模式的进度（响应始终附带完整 streams 映射）"},
					},
				},
				"DeleteDerivedRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "movie.mkv"},
						"etag":       map[string]any{"type": "string", "description": "可选：源已删且无本地记录时直接指定 ETag"},
						"mode":       map[string]any{"type": "string", "enum": []string{"all", "h264", "h265", "remux"}, "default": "all", "description": "all=清理整个派生目录；指定 h264/h265/remux 仅删除对应编码子目录"},
					},
				},
				"ProgressRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key", "position"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "demo.mp4"},
						"viewer_id":  map[string]any{"type": "string", "default": "default"},
						"position":   map[string]any{"type": "number", "example": 42.5},
						"duration":   map[string]any{"type": "number", "example": 180.0},
					},
				},
			},
		},
		"paths": map[string]any{
			"/api/health": map[string]any{
				"get": map[string]any{
					"summary":   "服务健康检查与支持编码/分辨率列表",
					"responses": map[string]any{"200": map[string]any{"description": "服务正常"}},
				},
			},
			"/api/play": map[string]any{
				"post": map[string]any{
					"summary":     "智能播放决策与播放地址签发（支持指定 codec）",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{"required": true, "content": map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/PlayRequest"}}}},
					"responses": map[string]any{
						"200": map[string]any{"description": "返回 direct_url、dash_url、hls_url 及所有已就绪 streams 映射"},
						"401": map[string]any{"description": "缺少 AK/SK 请求头"},
						"403": map[string]any{"description": "SeaweedFS IAM 拒绝（AK/SK 无效或无桶权限）"},
						"404": map[string]any{"description": "桶或对象不存在"},
					},
				},
			},
			"/api/transcode": map[string]any{
				"post": map[string]any{
					"summary":     "触发异步 CMAF 转码（支持 H.264 / H.265 / Remux 与自定义分辨率组合）",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{"required": true, "content": map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/TranscodeRequest"}}}},
					"responses": map[string]any{
						"200": map[string]any{"description": "同编码同分辨率产物已就绪"},
						"202": map[string]any{"description": "已入队，返回 resolved_resolutions 与 renditions 码率明细"},
						"400": map[string]any{"description": "参数错误、分辨率非法或源编码不支持 remux"},
						"403": map[string]any{"description": "无权访问该桶"},
					},
				},
			},
			"/api/transcode/status": map[string]any{
				"post": map[string]any{
					"summary":     "查询转码任务进度（支持按 mode 筛选 + 返回全量 streams）",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{"required": true, "content": map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/StatusRequest"}}}},
					"responses":   map[string]any{"200": map[string]any{"description": "返回当前进度与各编码 streams 状态"}},
				},
			},
			"/api/derived": map[string]any{
				"delete": map[string]any{
					"summary":     "清理派生缓存（支持全清或按 h264 / h265 / remux 单独清理）",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{"required": true, "content": map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/DeleteDerivedRequest"}}}},
					"responses":   map[string]any{"200": map[string]any{"description": "返回回收的派生对象数量"}},
				},
			},
			"/api/progress": map[string]any{
				"post": map[string]any{
					"summary":     "保存终端观看断点（可选）",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{"required": true, "content": map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/ProgressRequest"}}}},
					"responses":   map[string]any{"200": map[string]any{"description": "保存成功"}},
				},
			},
			"/api/p/{token}/{path}": map[string]any{
				"get": map[string]any{
					"summary": "终端无状态 CMAF / 字幕 / 封面数据面（无需 AK/SK）",
					"parameters": []map[string]any{
						{"name": "token", "in": "path", "required": true, "schema": map[string]any{"type": "string"}},
						{"name": "path", "in": "path", "required": true, "schema": map[string]any{"type": "string"}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "媒体流二进制响应"},
						"206": map[string]any{"description": "HTTP Range 分段"},
						"401": map[string]any{"description": "令牌无效或已过期"},
					},
				},
			},
		},
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(spec)
}

func (s *Server) handleDocsHTML(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-UA-Compatible", "IE=edge,chrome=1")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(docsHTML)
}

func (s *Server) handleShakaJS(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	_, _ = w.Write(shakaPlayerJS)
}
