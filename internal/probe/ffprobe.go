package probe

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type SubtitleTrack struct {
	Index int    `json:"index"`
	Codec string `json:"codec"`
	Lang  string `json:"lang"`
	Title string `json:"title"`
}

type Result struct {
	Duration      float64
	Width         int
	Height        int
	VideoCodec    string
	AudioCodec    string
	PixFmt        string
	Bitrate       int64
	CanDirectPlay bool
	Subtitles     []SubtitleTrack
}

type ffprobeOutput struct {
	Format struct {
		Duration string `json:"duration"`
		BitRate  string `json:"bit_rate"`
	} `json:"format"`
	Streams []struct {
		Index     int               `json:"index"`
		CodecType string            `json:"codec_type"`
		CodecName string            `json:"codec_name"`
		Width     int               `json:"width"`
		Height    int               `json:"height"`
		PixFmt    string            `json:"pix_fmt"`
		Tags      map[string]string `json:"tags"`
	} `json:"streams"`
}

var textSubtitleCodecs = map[string]bool{
	"subrip":   true,
	"srt":      true,
	"ass":      true,
	"ssa":      true,
	"webvtt":   true,
	"mov_text": true,
	"text":     true,
}

// Restrict ffprobe/ffmpeg input protocols and container demuxers to prevent SSRF via
// malicious HLS/concat playlists or file:// references embedded in tenant-uploaded objects.
const (
	AllowedInputProtocols = "http,https,tcp,tls"
	AllowedInputFormats   = "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,mpegts,avi,flv,ogg,asf"
)

func ProbeURL(ctx context.Context, mediaURL, objectKey string) (*Result, error) {
	pctx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()

	cmd := exec.CommandContext(
		pctx,
		"ffprobe",
		"-v", "quiet",
		"-protocol_whitelist", AllowedInputProtocols,
		"-format_whitelist", AllowedInputFormats,
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		mediaURL,
	)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("ffprobe failed: %w", err)
	}

	var raw ffprobeOutput
	if err := json.Unmarshal(out, &raw); err != nil {
		return nil, fmt.Errorf("parse ffprobe json: %w", err)
	}

	res := &Result{
		Subtitles: []SubtitleTrack{},
	}
	if d, err := strconv.ParseFloat(raw.Format.Duration, 64); err == nil && d > 0 {
		res.Duration = d
	}
	if br, err := strconv.ParseInt(raw.Format.BitRate, 10, 64); err == nil && br > 0 {
		res.Bitrate = br
	}

	subIdx := 0
	for _, st := range raw.Streams {
		switch st.CodecType {
		case "video":
			if res.VideoCodec == "" && st.CodecName != "mjpeg" && st.CodecName != "png" {
				res.VideoCodec = strings.ToLower(st.CodecName)
				res.Width = st.Width
				res.Height = st.Height
				res.PixFmt = strings.ToLower(st.PixFmt)
			}
		case "audio":
			if res.AudioCodec == "" {
				res.AudioCodec = strings.ToLower(st.CodecName)
			}
		case "subtitle":
			codec := strings.ToLower(st.CodecName)
			if textSubtitleCodecs[codec] {
				lang := firstTag(st.Tags, "language", "LANGUAGE")
				title := firstTag(st.Tags, "title", "TITLE")
				if title == "" {
					if lang != "" {
						title = strings.ToUpper(lang)
					} else {
						title = fmt.Sprintf("Subtitle %d", subIdx+1)
					}
				}
				res.Subtitles = append(res.Subtitles, SubtitleTrack{
					Index: subIdx,
					Codec: codec,
					Lang:  lang,
					Title: title,
				})
			}
			subIdx++
		}
	}

	res.CanDirectPlay = isDirectPlayable(objectKey, res)
	return res, nil
}

func firstTag(tags map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(tags[k]); v != "" {
			return v
		}
	}
	return ""
}

func isDirectPlayable(objectKey string, r *Result) bool {
	ext := strings.ToLower(filepath.Ext(objectKey))
	switch ext {
	case ".mp4", ".m4v", ".mov":
		vOK := r.VideoCodec == "h264" && is8BitPixFmt(r.PixFmt)
		aOK := r.AudioCodec == "" || r.AudioCodec == "aac" || r.AudioCodec == "mp3" || r.AudioCodec == "opus"
		return vOK && aOK
	case ".webm":
		vOK := r.VideoCodec == "vp8" || r.VideoCodec == "vp9" || r.VideoCodec == "av1"
		aOK := r.AudioCodec == "" || r.AudioCodec == "opus" || r.AudioCodec == "vorbis"
		return vOK && aOK
	default:
		return false
	}
}

func is8BitPixFmt(pf string) bool {
	if pf == "" {
		return true
	}
	return pf == "yuv420p" || pf == "yuvj420p" || pf == "nv12"
}
