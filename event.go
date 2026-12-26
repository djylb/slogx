package slogx

import (
	"context"
	"log/slog"
	"runtime"
	"sort"
	"sync"
	"time"
)

// Def defines an event: its name, level and where else it goes. An
// application declares its events as package variables, so that the main
// log, the security log and an event bus all take an event from one
// definition. A Def and its Sample are immutable while in use. Sample fields
// must be nonnegative. Register and Emit panic on an invalid policy.
// The record carries its Def, so two libraries may define
// events without knowing of each other.
type Def struct {
	Name  string
	Level slog.Level
	// Msg is the message of the event's lines; an Emit argument with the
	// key KeyMsg replaces it for that line.
	Msg string
	// Security events match MatchSecurity (a security log).
	Security bool
	// Bus events match MatchBus (an event bus, a webhook).
	Bus bool
	// Limit, when set, is the field whose value keys rate limiting: one
	// line per event and value per minute, the next carrying how many were
	// suppressed. A grouped logger looks in its current group first,
	// then at the root. "*" limits the event as a whole. Sample, when set, is
	// used instead.
	Limit  string
	Sample *Sampling
}

func (d *Def) sampling() (Sampling, string, bool) {
	if d.Sample != nil {
		return *d.Sample, d.Limit, true
	}
	if d.Limit != "" {
		return Sampling{First: 1, Tick: limitWindow}, d.Limit, true
	}
	return Sampling{}, "", false
}

var (
	registryMu sync.RWMutex
	registry   = map[string]*Def{
		logFallback.Name:        new(logFallback.clone()),
		logDropped.Name:         new(logDropped.clone()),
		logSecrets.Name:         new(logSecrets.clone()),
		tlsHandshakeFailed.Name: new(tlsHandshakeFailed.clone()),
	}
)

// Register lists defs for Registered, such as for generating documentation
// of the events an application writes. Logging does not need it.
// Two definitions of one name may differ in level (an urgent variant of an
// event) but not in where the event goes; registering such a pair panics.
func Register(defs ...*Def) {
	registryMu.Lock()
	defer registryMu.Unlock()
	for _, d := range defs {
		d.validate()
		if old, ok := registry[d.Name]; ok && !sameRouting(old, d) {
			panic("slogx: event " + d.Name + " defined twice")
		}
		registry[d.Name] = new(d.clone())
	}
}

func (d *Def) validate() {
	if d.Sample != nil {
		if err := d.Sample.validate(); err != nil {
			panic(err)
		}
	}
}

func (d *Def) clone() Def {
	c := *d
	if d.Sample != nil {
		c.Sample = new(*d.Sample)
	}
	return c
}

func sameRouting(a, b *Def) bool {
	return a.Security == b.Security && a.Bus == b.Bus && a.Limit == b.Limit && (a.Sample == nil) == (b.Sample == nil) && (a.Sample == nil || *a.Sample == *b.Sample)
}

// Registered returns copies of the registered events, by name.
func Registered() []Def {
	registryMu.RLock()
	defer registryMu.RUnlock()
	out := make([]Def, 0, len(registry))
	for _, d := range registry {
		out = append(out, d.clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Names of the events slogx itself writes. Their definitions are fixed;
// Registered lists them.
const (
	// EventLogFallback is written at warn when a log file could not be
	// opened; its lines go to stderr.
	EventLogFallback = "log_fallback"
	// EventLogDropped is written at warn when an asynchronous output dropped
	// lines.
	EventLogDropped = "log_dropped"
	// EventTLSHandshakeFailed is written at debug, limited per src_ip, when
	// net/http reports a failed TLS handshake (HTTPErrorLog).
	EventTLSHandshakeFailed = "tls_handshake_failed"
	// EventLogSecrets is written at warn when Config.LogSecrets turns on:
	// Redacted values are written as they are from then on.
	EventLogSecrets = "log_secrets"
)

var (
	logFallback        = Def{Name: EventLogFallback, Level: slog.LevelWarn}
	logDropped         = Def{Name: EventLogDropped, Level: slog.LevelWarn}
	logSecrets         = Def{Name: EventLogSecrets, Level: slog.LevelWarn, Msg: "secrets are logged; for development only"}
	tlsHandshakeFailed = Def{Name: EventTLSHandshakeFailed, Level: slog.LevelDebug, Limit: "src_ip"}
)

// Emit writes event d at its level to l with the given attributes (as
// slog's args), carrying the attributes of ctx (Config.ContextAppend). The line's
// message is d.Msg, or the value of the first argument with the key KeyMsg
// ("msg", as a key-value pair or a slog.Attr), which is then not written as
// an attribute. A slogx handler routes security and bus events even below
// the main log's threshold. Other handlers decide through Enabled.
//
// The attributes of args come right after module=, ahead of those of With and
// the Config. So a tool that bans addresses can match them safely if the
// address is the first argument:
//
//	^time=\S* level=WARN event=login_failed module=\S+ src_ip=<HOST>(\s|$)
//
// Do not match ".*src_ip=": a later value that the client chose, such as a user
// name, could contain it. With Def.Limit, count lines per minute, not attempts.
//
//nolint:contextcheck // A nil context means context.Background, as it does in slog.
func Emit(ctx context.Context, l *slog.Logger, d *Def, args ...any) {
	if ctx == nil {
		ctx = context.Background()
	}
	emit(ctx, l, d, callerPC(2), args)
}

func callerPC(skip int) uintptr {
	var pcs [1]uintptr
	runtime.Callers(skip+1, pcs[:])
	return pcs[0]
}

func emit(ctx context.Context, l *slog.Logger, d *Def, pc uintptr, args []any) {
	h := l.Handler()
	d.validate()
	_, local := h.(*handler)
	independent := local && (d.Security || d.Bus)
	if !independent && !h.Enabled(ctx, d.Level) {
		return
	}
	msg, before, after := splitMsg(d.Msg, args)
	r := slog.NewRecord(time.Now(), d.Level, msg, pc)
	r.AddAttrs(slog.Any(KeyEvent, defValue{d}))
	r.Add(before...)
	r.Add(after...)
	_ = h.Handle(ctx, r)
}

// splitMsg finds the first argument keyed KeyMsg, walking args as slog
// does, and returns its value as the message and the arguments around it.
func splitMsg(msg string, args []any) (string, []any, []any) {
	for i := 0; i < len(args); i++ {
		switch a := args[i].(type) {
		case slog.Attr:
			if a.Key == KeyMsg && a.Value.Kind() != slog.KindGroup {
				return a.Value.Resolve().String(), args[:i], args[i+1:]
			}
		case string:
			if i+1 >= len(args) {
				return msg, args, nil
			}
			if a == KeyMsg {
				v := args[i+1]
				if s, ok := v.(string); ok {
					return s, args[:i], args[i+2:]
				}
				return slog.AnyValue(v).Resolve().String(), args[:i], args[i+2:]
			}
			i++
		}
	}
	return msg, args, nil
}

// Redacted is a secret value: it is written as [REDACTED], or as it is
// while Config.LogSecrets is on. Wrap secrets in it when they must travel
// with other values. A Redacted message (the msg argument of Emit) is
// always [REDACTED].
func Redacted(value string) Secret { return Secret{raw: &value} }

// Secret keeps a value masked in generic formatting, including private struct fields.
type Secret struct{ raw *string }

// LogValue implements slog.LogValuer.
func (s Secret) LogValue() slog.Value { return slog.StringValue(s.String()) }

// String masks secrets in composite values and formatted messages.
// Custom marshalers and formatters must protect secrets they expose themselves.
func (Secret) String() string { return "[REDACTED]" }

// GoString masks Go-syntax representations.
func (s Secret) GoString() string { return s.String() }

// MarshalText masks text and JSON representations.
func (s Secret) MarshalText() ([]byte, error) { return []byte(s.String()), nil }
