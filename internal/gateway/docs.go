package gateway

import (
	_ "embed"
	"encoding/json"
	"net/http"
)

//go:embed docs.html
var docsHTML []byte

func (s *Server) handleOpenAPIJSON(w http.ResponseWriter, r *http.Request) {
	base := s.baseURL(r)
	spec := map[string]any{
		"openapi": "3.0.3",
		"info": map[string]any{
			"title":       "S3 Stream Gateway API",
			"version":     "2.1.0",
			"description": "面向 SeaweedFS S3 业务方的极简多租户流媒体接入网关。管理接口由业务方后端携带自有 SeaweedFS S3 AK/SK 调用（由 SeaweedFS IAM 校验桶权限），终端播放地址通过短期 Presigned GET 或无状态 AES-256-GCM 加密令牌下发，浏览器永不接触明文 AK/SK。",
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
				"ErrorResponse": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"error": map[string]any{"type": "string", "example": "S3 access denied"},
					},
				},
				"PlayRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "description": "业务方自有 S3 Bucket 名称", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "description": "视频对象 Key（不可为 .stream-media/ 下路径）", "example": "demo.mp4"},
						"prefer":     map[string]any{"type": "string", "enum": []string{"auto", "direct", "cmaf"}, "default": "auto", "description": "播放偏好：auto 智能决策 / direct 强制原画直通 / cmaf 优先自适应流"},
						"viewer_id":  map[string]any{"type": "string", "description": "可选：终端用户 ID，用于按用户区分观看断点", "example": "user_1001"},
						"ttl_sec":    map[string]any{"type": "integer", "minimum": 60, "maximum": 86400, "default": 7200, "description": "播放链接与令牌有效期（秒）"},
					},
				},
				"TranscodeRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "movie.mkv"},
						"mode":       map[string]any{"type": "string", "enum": []string{"h264", "remux"}, "default": "h264", "description": "remux=无损极速封装（近零CPU，限8-bit H.264/HEVC）；h264=多清晰度 H.264 CMAF 转码"},
						"force":      map[string]any{"type": "boolean", "default": false, "description": "已就绪时是否强制重新转码"},
					},
				},
				"StatusRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "movie.mkv"},
					},
				},
				"DeleteDerivedRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "description": "源视频 Key（与 etag 二选一必填）", "example": "movie.mkv"},
						"etag":       map[string]any{"type": "string", "description": "可选：源视频已删除且本地无索引时直接传源对象 ETag"},
					},
				},
				"ProgressRequest": map[string]any{
					"type":     "object",
					"required": []string{"bucket", "object_key", "position"},
					"properties": map[string]any{
						"bucket":     map[string]any{"type": "string", "example": "stream-media-source"},
						"object_key": map[string]any{"type": "string", "example": "demo.mp4"},
						"viewer_id":  map[string]any{"type": "string", "default": "default", "example": "user_1001"},
						"position":   map[string]any{"type": "number", "description": "当前播放秒数", "example": 42.5},
						"duration":   map[string]any{"type": "number", "description": "总时长秒数", "example": 180.0},
					},
				},
			},
		},
		"paths": map[string]any{
			"/api/health": map[string]any{
				"get": map[string]any{
					"summary":     "服务健康检查",
					"description": "返回活跃 SeaweedFS S3 节点、编码器与并发线程配置（无需鉴权）。",
					"responses": map[string]any{
						"200": map[string]any{"description": "服务正常"},
					},
				},
			},
			"/api/play": map[string]any{
				"post": map[string]any{
					"summary":     "智能播放决策与播放地址签发（核心入口）",
					"description": "首次访问自动通过 HTTP Range 执行 ffprobe 懒探测（不下载整片）。8-bit H.264 MP4 返回直连 SeaweedFS S3 的 Presigned GET URL（direct_url）；已转码视频返回无状态 AES-256-GCM 加密的 dash_url / hls_url / subtitles。",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{
						"required": true,
						"content":  map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/PlayRequest"}}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "返回播放决策（mode: direct | cmaf | transcoding | needs_transcode）及签名地址"},
						"400": map[string]any{"description": "参数错误"},
						"401": map[string]any{"description": "缺少 AK/SK 请求头"},
						"403": map[string]any{"description": "SeaweedFS IAM 拒绝（AK/SK 无效或无桶权限）"},
						"404": map[string]any{"description": "桶或对象不存在"},
					},
				},
			},
			"/api/transcode": map[string]any{
				"post": map[string]any{
					"summary":     "触发异步 CMAF 转码 / 无损封装",
					"description": "为不兼容原画直通的视频（如 MKV/MOV/HEVC 10-bit）或需要弱网 ABR 多清晰度切换的视频生成 CMAF（DASH + HLS 共用 .m4s），写回 {bucket}/.stream-media/{etag}/。",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{
						"required": true,
						"content":  map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/TranscodeRequest"}}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "该模式转码产物已就绪"},
						"202": map[string]any{"description": "已进入转码队列"},
						"400": map[string]any{"description": "参数错误或源编码不支持无损 remux"},
						"403": map[string]any{"description": "无权访问该桶"},
					},
				},
			},
			"/api/transcode/status": map[string]any{
				"post": map[string]any{
					"summary":     "查询转码任务进度",
					"description": "轮询指定对象的转码状态（none / queued / running / ready / failed）、百分比、编码耗时与派生占用字节数。",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{
						"required": true,
						"content":  map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/StatusRequest"}}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "返回当前进度与占用字节"},
						"403": map[string]any{"description": "无权访问该桶"},
					},
				},
			},
			"/api/derived": map[string]any{
				"delete": map[string]any{
					"summary":     "清理派生缓存目录（删源联动 GC）",
					"description": "业务方删除源视频后调用（支持源视频已删除场景），校验桶权限后清理 {bucket}/.stream-media/{etag}/ 释放容量。",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{
						"required": true,
						"content":  map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/DeleteDerivedRequest"}}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "返回回收的派生对象数量"},
						"403": map[string]any{"description": "无权访问该桶"},
					},
				},
			},
			"/api/progress": map[string]any{
				"post": map[string]any{
					"summary":     "保存终端观看断点（可选）",
					"description": "按 viewer_id 记录播放秒数，下次调用 /api/play 传相同 viewer_id 时自动带回。",
					"security":    []map[string]any{{"S3AccessKey": []string{}, "S3SecretKey": []string{}}},
					"requestBody": map[string]any{
						"required": true,
						"content":  map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/ProgressRequest"}}},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "保存成功"},
					},
				},
			},
			"/api/p/{token}/{path}": map[string]any{
				"get": map[string]any{
					"summary":     "终端无状态 CMAF / 字幕 / 封面数据面",
					"description": "由 /api/play 自动生成的播放 URL（无需 AK/SK 请求头，可直接交给浏览器、Shaka Player、Safari/iOS AVPlayer、Android ExoPlayer）。支持 HTTP 206 Range 与长缓存头。",
					"parameters": []map[string]any{
						{"name": "token", "in": "path", "required": true, "schema": map[string]any{"type": "string"}, "description": "AES-256-GCM 加密的短效播放令牌"},
						{"name": "path", "in": "path", "required": true, "schema": map[string]any{"type": "string"}, "description": "派生子路径，如 cmaf/manifest.mpd、cmaf/master.m3u8、thumb.jpg"},
					},
					"responses": map[string]any{
						"200": map[string]any{"description": "媒体清单、分片、字幕或封面二进制流"},
						"206": map[string]any{"description": "Range 分段内容"},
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
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(docsHTML)
}
