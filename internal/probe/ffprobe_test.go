package probe

import (
	"strings"
	"testing"
)

func TestAllowedWhitelistsExcludeDangerousDemuxersAndProtocols(t *testing.T) {
	for _, banned := range []string{"file", "concat", "crypto", "data", "pipe", "subfile"} {
		if strings.Contains(","+AllowedInputProtocols+",", ","+banned+",") {
			t.Fatalf("protocol whitelist must not allow %q", banned)
		}
	}
	for _, banned := range []string{"hls", "applehttp", "concat", "dash", "sdp"} {
		if strings.Contains(","+AllowedInputFormats+",", ","+banned+",") {
			t.Fatalf("format whitelist must not allow %q", banned)
		}
	}
}

func TestIsDirectPlayable(t *testing.T) {
	cases := []struct {
		name string
		key  string
		res  Result
		want bool
	}{
		{"mp4 h264 aac 8bit", "a/b.mp4", Result{VideoCodec: "h264", AudioCodec: "aac", PixFmt: "yuv420p"}, true},
		{"mp4 h264 10bit blocked", "a/b.mp4", Result{VideoCodec: "h264", AudioCodec: "aac", PixFmt: "yuv420p10le"}, false},
		{"mp4 hevc blocked", "a/b.mp4", Result{VideoCodec: "hevc", AudioCodec: "aac", PixFmt: "yuv420p"}, false},
		{"mkv blocked", "a/b.mkv", Result{VideoCodec: "h264", AudioCodec: "aac", PixFmt: "yuv420p"}, false},
		{"webm vp9 opus", "a/b.webm", Result{VideoCodec: "vp9", AudioCodec: "opus"}, true},
		{"webm h264 blocked", "a/b.webm", Result{VideoCodec: "h264", AudioCodec: "opus"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isDirectPlayable(tc.key, &tc.res); got != tc.want {
				t.Fatalf("isDirectPlayable(%q, %+v) = %v, want %v", tc.key, tc.res, got, tc.want)
			}
		})
	}
}

func TestFirstTag(t *testing.T) {
	tags := map[string]string{"LANGUAGE": "eng", "title": "  English  "}
	if got := firstTag(tags, "language", "LANGUAGE"); got != "eng" {
		t.Fatalf("got %q want eng", got)
	}
	if got := firstTag(tags, "title"); got != "English" {
		t.Fatalf("got %q want English", got)
	}
	if got := firstTag(tags, "missing"); got != "" {
		t.Fatalf("got %q want empty", got)
	}
}
