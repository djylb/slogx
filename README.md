# slogx

**Everything around `log/slog` that a service needs: readable lines, a level per
module, rotating files, and events that also go to a security log or an admin
page.**

Your code only holds a `*slog.Logger`. Where the lines go, and how many, is
configuration:

```
time=2026-11-08T03:12:45.120Z level=WARN event=login_failed module=web src_ip=192.0.2.7 user=admin msg="login failed"
time=2026-11-08T03:12:46.002Z level=INFO module=db rows=3 msg=query
```

Use it when

- you need debug lines of the database code for ten minutes, on a running server
  and without the lines of everything else;
- failed logins should land in a file of their own, in a fixed form that a tool
  can read to ban addresses;
- an admin page should show the latest log lines and follow new ones;
- log files must rotate by size or age without a tool on the host.

It is not a log collector: it does not send, index or search logs across
machines. If your program writes JSON to standard output and something else takes
it from there, the handlers of `log/slog` are enough.

What sets it apart from a plain `slog` handler:

| | Plain handler | slogx |
| --- | --- | --- |
| Level | One for all | Per module, changeable while running, with an end time |
| New configuration | New loggers | Loggers you handed out keep working |
| A slow disk | Slows down the caller | Lines wait in a queue; when it is full they are dropped and counted |
| The same warning 10,000 times | 10,000 lines | One line a minute for each key, with the number left out |
| Text from users in a value | Could look like another field to a simple filter | The address comes first in the line, so a filter can rely on it |

It uses only the standard library.

```sh
go get github.com/djylb/slogx
```

Requires Go 1.26.

## Log to files

`dir` and `security` are paths of your choice.

```go
loginFailed := slogx.Def{Name: "login_failed", Level: slog.LevelWarn, Msg: "login failed", Security: true}

logs := slogx.New()
if err = logs.Configure(slogx.Config{
	Level:        "info,db=debug", // info, but debug for the module db
	File:         slogx.Rotation{Path: filepath.Join(dir, "app.log"), MaxSize: 64 << 20, MaxFiles: 5},
	SecurityFile: slogx.Rotation{Path: security},
}); err != nil {
	panic(err)
}
web := logs.Module("web") // a *slog.Logger
web.Info("listening", "addr", ":8080")
slogx.Emit(context.Background(), web, &loginFailed, "src_ip", "192.0.2.7", "user", "admin")
if err = logs.Close(); err != nil {
	panic(err)
}
```

The security file now holds the second line. The main file has both, and so has
the terminal: a `Config` without settings writes to standard error, in color on a
terminal. Set `Console: slogx.ConsoleOff` to stop that.

| You want | Use |
| --- | --- |
| More lines from one module for a while | `Logs.Levels().Override` |
| The latest lines in an admin page | `Config.Memory`, then `Logs.Memory()` |
| An event also in your own function | `Def.Bus` and a `Route` with `MatchBus` |
| One line a minute for each address | `Def.Limit: "src_ip"` |
| A request ID in every line | `Config.ContextAppend` |
| Times in a zone other than UTC | `Config.Location` |
| Lines of `net/http` and the `log` package | `HTTPErrorLog`, `CaptureStdLog` |
| To check lines in a test | [`slogxtest`](https://pkg.go.dev/github.com/djylb/slogx/slogxtest) |

## Good to know

- Call `Logs.Close` before the program ends, or the last lines in the queue are
  lost.
- Wrap a password or token in `slogx.Redacted`. It is written as `[REDACTED]`.
- For a tool that bans addresses, pass the address as the first argument of
  `Emit`. The comment there has a filter that is safe to use.
- `Levels` is also an `http.Handler` to read and change levels. Put it behind
  your own login.
- A file that cannot be opened is no error: its lines go to standard error, with
  a notice.

See the [API reference](https://pkg.go.dev/github.com/djylb/slogx) for the rest.

## License

[Apache-2.0](LICENSE)
