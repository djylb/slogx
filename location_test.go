package slogx

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLocation(t *testing.T) {
	zone := time.FixedZone("CST", 8*3600)
	at := time.Date(2026, 12, 28, 20, 0, 0, 0, time.UTC)
	r := fuzzRecord("m", "", "until", "", "x")
	r.Time = at
	r.Attrs = []slog.Attr{slog.Time("until", at)}
	for _, c := range []struct {
		enc  Encoder
		want string
	}{
		{TextEncoder{}, "2026-12-28T20:00:00.000Z"},
		{JSONEncoder{}, "2026-12-28T20:00:00"},
		{TextEncoder{Location: zone}, "2026-12-29T04:00:00.000+08:00"},
		{JSONEncoder{Location: zone}, "2026-12-29T04:00:00"},
	} {
		if s := string(c.enc.Encode(nil, r)); strings.Count(s, c.want) != 2 {
			t.Errorf("%T: %s", c.enc, s)
		}
	}
}

func TestConfigLocation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	l := New()
	if err := l.Configure(Config{Console: ConsoleOff, File: Rotation{Path: path}, Location: time.FixedZone("CST", 8*3600)}); err != nil {
		t.Fatal(err)
	}
	l.Module("m").Info("x")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(b), "+08:00 level=INFO") {
		t.Fatalf("%s %v", b, err)
	}
}
