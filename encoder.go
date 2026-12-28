package slogx

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
)

// Encoder turns a record into bytes appended to dst, one line ending in a
// newline. Text and JSON write the fixed fields first, in the order time,
// level, event, module, then the record's attributes, then msg, source and
// stack.
type Encoder interface {
	Encode(dst []byte, r *Record) []byte
}

// Format names a built-in encoder.
type Format int

const (
	// Auto is Pretty, coloured, on a console that is a terminal, and Text
	// everywhere else.
	Auto Format = iota
	// Text is logfmt: key=value pairs, values quoted when needed.
	Text
	// JSON is one JSON object per line.
	JSON
	// Pretty is for people: aligned, and coloured on a console that is a
	// terminal. It is not a format to parse.
	Pretty
)

// Encoder returns the built-in encoder of f where no terminal is known, as
// for a file: Auto is TextEncoder and Pretty is PrettyEncoder without
// colour.
func (f Format) Encoder() Encoder { return f.encoder(nil) }

func (f Format) encoder(loc *time.Location) Encoder {
	switch f {
	case JSON:
		return JSONEncoder{Location: loc}
	case Pretty:
		return PrettyEncoder{}
	default:
		return TextEncoder{Location: loc}
	}
}

const timeLayout = "2006-01-02T15:04:05.000Z07:00"

// LevelName returns the name a line carries for level.
// Levels between the named ones are written as the name below with an
// offset, as slog does: "INFO+2".
func LevelName(l slog.Level) string {
	base, name := LevelTrace, "TRACE"
	switch {
	case l >= slog.LevelError:
		base, name = slog.LevelError, "ERROR"
	case l >= slog.LevelWarn:
		base, name = slog.LevelWarn, "WARN"
	case l >= slog.LevelInfo:
		base, name = slog.LevelInfo, "INFO"
	case l >= slog.LevelDebug:
		base, name = slog.LevelDebug, "DEBUG"
	}
	if d := l - base; d != 0 {
		if d > 0 {
			return name + "+" + strconv.Itoa(int(d))
		}
		return name + strconv.Itoa(int(d))
	}
	return name
}

// inZone returns t in loc; nil is UTC.
func inZone(t time.Time, loc *time.Location) time.Time {
	if loc == nil {
		return t.UTC()
	}
	return t.In(loc)
}

// TextEncoder writes logfmt.
type TextEncoder struct {
	// Location is the time zone of the times; nil is UTC.
	Location *time.Location
}

// Encode implements Encoder.
func (e TextEncoder) Encode(b []byte, r *Record) []byte {
	b = append(b, "time="...)
	b = inZone(r.Time, e.Location).AppendFormat(b, timeLayout)
	b = append(b, " level="...)
	b = append(b, LevelName(r.Level)...)
	if r.Event != "" {
		b = append(b, " event="...)
		b = appendText(b, r.Event)
	}
	if r.Module != "" {
		b = append(b, " module="...)
		b = appendText(b, r.Module)
	}
	for a := range r.Attributes {
		b = append(b, ' ')
		b = appendKey(b, a.Key)
		b = append(b, '=')
		b = appendTextValue(b, a.Value, e.Location)
	}
	if r.Msg != "" {
		b = append(b, " msg="...)
		b = appendText(b, r.Msg)
	}
	if r.Source != "" {
		b = append(b, " source="...)
		b = appendText(b, r.Source)
	}
	if r.Stack != "" {
		b = append(b, " stack="...)
		b = appendText(b, r.Stack)
	}
	return append(b, '\n')
}

// JSONEncoder writes one JSON object per line, with the keys of
// TextEncoder; numbers and booleans keep their type.
type JSONEncoder struct {
	// Location is the time zone of the times; nil is UTC.
	Location *time.Location
}

// Encode implements Encoder.
func (e JSONEncoder) Encode(b []byte, r *Record) []byte {
	b = append(b, `{"time":"`...)
	b = inZone(r.Time, e.Location).AppendFormat(b, timeLayout)
	b = append(b, `","level":"`...)
	b = append(b, LevelName(r.Level)...)
	b = append(b, '"')
	str := func(k, v string) {
		if v != "" {
			b = append(b, ',', '"')
			b = append(b, k...)
			b = append(b, `":`...)
			b = appendJSONString(b, v)
		}
	}
	str(KeyEvent, r.Event)
	str(KeyModule, r.Module)
	for a := range r.Attributes {
		b = append(b, ',')
		b = appendJSONString(b, a.Key)
		b = append(b, ':')
		b = appendJSONValue(b, a.Value, e.Location)
	}
	str("msg", r.Msg)
	str("source", r.Source)
	str("stack", r.Stack)
	return append(b, "}\n"...)
}

// PrettyEncoder writes "15:04:05.000 WARN  module event msg key=value".
type PrettyEncoder struct {
	Color bool
}

// Encode implements Encoder.
func (e PrettyEncoder) Encode(b []byte, r *Record) []byte {
	b = r.Time.Local().AppendFormat(b, "15:04:05.000") //nolint:gosmopolitan // Pretty timestamps use the console's local time zone.
	b = append(b, ' ')
	name := LevelName(r.Level)
	if e.Color {
		b = append(b, levelColor(r.Level)...)
	}
	b = append(b, name...)
	if e.Color {
		b = append(b, "\x1b[0m"...)
	}
	for i := len(name); i < 6; i++ {
		b = append(b, ' ')
	}
	if r.Module != "" {
		b = e.dim(b, "["+r.Module+"] ")
	}
	if r.Event != "" {
		if e.Color {
			b = append(b, "\x1b[1m"...)
		}
		b = append(b, sanitize(r.Event)...)
		if e.Color {
			b = append(b, "\x1b[0m"...)
		}
		b = append(b, ' ')
	}
	b = append(b, sanitize(r.Msg)...)
	for a := range r.Attributes {
		b = append(b, ' ')
		b = e.dim(b, a.Key+"=")
		b = appendTextValue(b, a.Value, time.Local) //nolint:gosmopolitan // As the line's own time.
	}
	if r.Source != "" {
		b = append(b, ' ')
		b = e.dim(b, r.Source)
	}
	if r.Stack != "" {
		b = append(b, " stack="...)
		b = append(b, sanitize(r.Stack)...)
	}
	return append(b, '\n')
}

func (e PrettyEncoder) dim(b []byte, s string) []byte {
	if !e.Color {
		return append(b, sanitize(s)...)
	}
	b = append(b, "\x1b[2m"...)
	b = append(b, sanitize(s)...)
	return append(b, "\x1b[0m"...)
}

func levelColor(l slog.Level) string {
	switch {
	case l >= slog.LevelError:
		return "\x1b[31m"
	case l >= slog.LevelWarn:
		return "\x1b[33m"
	case l >= slog.LevelInfo:
		return "\x1b[32m"
	default:
		return "\x1b[90m"
	}
}

// sanitize keeps s on one line and free of terminal escapes.
func sanitize(s string) string {
	for _, r := range s {
		if r < ' ' || r == 0x7f || unsafeRune(r) || r == utf8.RuneError {
			q := appendText(nil, s)
			if len(q) >= 2 && q[0] == '"' {
				q = q[1 : len(q)-1]
			}
			return string(q)
		}
	}
	return s
}

func appendKey(b []byte, k string) []byte {
	if k == "" {
		return append(b, '_')
	}
	for i := range len(k) {
		c := k[i]
		if c <= ' ' || c == '=' || c == '"' || c >= 0x7f {
			c = '_'
		}
		b = append(b, c)
	}
	return b
}

func appendTextValue(b []byte, v slog.Value, loc *time.Location) []byte {
	switch v.Kind() {
	case slog.KindString:
		return appendText(b, v.String())
	case slog.KindInt64:
		return strconv.AppendInt(b, v.Int64(), 10)
	case slog.KindUint64:
		return strconv.AppendUint(b, v.Uint64(), 10)
	case slog.KindFloat64:
		return strconv.AppendFloat(b, v.Float64(), 'g', -1, 64)
	case slog.KindBool:
		return strconv.AppendBool(b, v.Bool())
	case slog.KindDuration:
		return append(b, v.Duration().String()...)
	case slog.KindTime:
		return inZone(v.Time(), loc).AppendFormat(b, timeLayout)
	default:
		return appendText(b, valueString(v))
	}
}

// valueString is the text of v; a value whose Error or String method
// panics, such as a nil pointer, is written as !PANIC rather than taking
// the caller down, as slog's own handlers do.
func valueString(v slog.Value) (s string) {
	defer func() {
		if p := recover(); p != nil {
			s = fmt.Sprintf("!PANIC: %v", p)
		}
	}()
	if e, ok := v.Any().(error); ok {
		return e.Error()
	}
	return v.String()
}

// unsafeRune reports a character that terminals or bidi rendering act on
// even though it is printable UTF-8: C1 controls and bidi overrides.
func unsafeRune(r rune) bool {
	return r == 0x2028 || r == 0x2029 || r >= 0x80 && r <= 0x9f || r >= 0x202a && r <= 0x202e || r >= 0x2066 && r <= 0x2069 || r == 0x200e || r == 0x200f
}

func appendRuneEscape(b []byte, r rune) []byte {
	const hex = "0123456789abcdef"
	return append(b, '\\', 'u', hex[r>>12&15], hex[r>>8&15], hex[r>>4&15], hex[r&15])
}

// appendText writes s bare when it needs no quoting, else quoted with
// control characters escaped, so no input can start a line of its own.
func appendText(b []byte, s string) []byte {
	if s != "" && !needsQuote(s) {
		return append(b, s...)
	}
	b = append(b, '"')
	for i := 0; i < len(s); {
		c := s[i]
		if c >= utf8.RuneSelf {
			r, n := utf8.DecodeRuneInString(s[i:])
			switch {
			case r == utf8.RuneError && n == 1:
				b = append(b, `\ufffd`...)
			case unsafeRune(r):
				b = appendRuneEscape(b, r)
			default:
				b = append(b, s[i:i+n]...)
			}
			i += n
			continue
		}
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\n':
			b = append(b, `\n`...)
		case '\r':
			b = append(b, `\r`...)
		case '\t':
			b = append(b, `\t`...)
		default:
			if c < ' ' || c == 0x7f {
				b = append(b, `\u00`...)
				b = append(b, "0123456789abcdef"[c>>4], "0123456789abcdef"[c&15])
			} else {
				b = append(b, c)
			}
		}
		i++
	}
	return append(b, '"')
}

func needsQuote(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c <= ' ' || c == '=' || c == '"' || c == '\\' || c >= 0x7f {
			return true
		}
	}
	return false
}

// appendJSONString writes s as a JSON string: quotes, backslashes and
// control characters escaped, invalid UTF-8 replaced, and U+2028 and U+2029
// escaped so the line is also safe inside JavaScript.
func appendJSONString(b []byte, s string) []byte {
	const hex = "0123456789abcdef"
	b = append(b, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= ' ' && c != '"' && c != '\\' && c != 0x7f {
				i++
				continue
			}
			b = append(b, s[start:i]...)
			switch c {
			case '"', '\\':
				b = append(b, '\\', c)
			case '\n':
				b = append(b, '\\', 'n')
			case '\r':
				b = append(b, '\\', 'r')
			case '\t':
				b = append(b, '\\', 't')
			default:
				b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
			}
			i++
			start = i
			continue
		}
		r, n := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && n == 1 {
			b = append(b, s[start:i]...)
			b = append(b, `\ufffd`...)
			i += n
			start = i
			continue
		}
		if unsafeRune(r) {
			b = append(b, s[start:i]...)
			b = appendRuneEscape(b, r)
			i += n
			start = i
			continue
		}
		i += n
	}
	b = append(b, s[start:]...)
	return append(b, '"')
}

func appendJSONValue(b []byte, v slog.Value, loc *time.Location) []byte {
	switch v.Kind() {
	case slog.KindString:
		return appendJSONString(b, v.String())
	case slog.KindInt64, slog.KindUint64, slog.KindBool:
		return appendTextValue(b, v, loc)
	case slog.KindDuration:
		return appendJSONString(b, v.Duration().String())
	case slog.KindFloat64:
		f := v.Float64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return appendJSONString(b, strconv.FormatFloat(f, 'g', -1, 64))
		}
		return appendTextValue(b, v, loc)
	case slog.KindTime:
		b = append(b, '"')
		b = inZone(v.Time(), loc).AppendFormat(b, time.RFC3339Nano)
		return append(b, '"')
	default:
		if m, ok := v.Any().(json.Marshaler); ok {
			if j, err := marshalSafe(m); err == nil {
				var c bytes.Buffer
				if json.Compact(&c, j) == nil {
					for _, ch := range c.String() {
						if unsafeRune(ch) || ch == 0x7f {
							b = appendRuneEscape(b, ch)
						} else {
							b = utf8.AppendRune(b, ch)
						}
					}
					return b
				}
			}
		}
		return appendJSONString(b, valueString(v))
	}
}

// marshalSafe is MarshalJSON with a panic turned into an error.
func marshalSafe(m json.Marshaler) (j []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("!PANIC: %v", p)
		}
	}()
	return m.MarshalJSON()
}
