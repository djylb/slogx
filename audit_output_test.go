package slogx

import (
	"bufio"
	"bytes"
	"io"
	"testing"
)

func TestAuditWriterOutputFlushesBufferedWriter(t *testing.T) {
	for _, closeOnly := range []bool{false, true} {
		name := "flush"
		if closeOnly {
			name = "close"
		}
		t.Run(name, func(t *testing.T) {
			var dst bytes.Buffer
			out := Async(WriterOutput(bufio.NewWriter(&dst)), 1)
			defer func() { _ = out.Close() }()
			if err := out.Write([]byte("line\n")); err != nil {
				t.Fatal(err)
			}
			var err error
			if closeOnly {
				err = out.Close()
			} else {
				err = out.Flush()
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := dst.String(); got != "line\n" {
				t.Fatalf("completed barrier left buffered data unwritten: %q", got)
			}
		})
	}
}

func BenchmarkAuditWriterOutput(b *testing.B) {
	out := WriterOutput(io.Discard)
	defer func() { _ = out.Close() }()
	line := []byte("time=2026-01-01T00:00:00Z level=INFO msg=test\n")
	b.ReportAllocs()
	for b.Loop() {
		if err := out.Write(line); err != nil {
			b.Fatal(err)
		}
	}
}
