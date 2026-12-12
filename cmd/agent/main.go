// Command hospital-endpoint-enroll is the operator-facing entry point for
// 终端配置接入管家: an information-tech technician enrolls a new terminal into
// the endpoint registry and watches the 5-段接入流水线 run (spec §4 触发 A).
//
// Subcommands:
//
//	enroll     跑 5 段流水线，把终端写进 endpoint_registry + 首条 config_event
//	serve      启动管理面板 + SSE 推送          （任务 5 起实现）
//	rollback   回滚到指定 requires_v            （任务 10 起实现）
//	doctor     体检：配置、数据库、样例清单      （任务 11 起实现）
//
// Only enroll is runnable in this build; the other three parse their flags and
// then return ErrNotImplemented, so a script that calls them fails loudly
// instead of silently doing nothing.
//
// Implementation note: this file uses the standard library's flag package
// rather than a CLI framework. Task 3's specification named cobra, but the
// build environment for this round has no module download access and cobra is
// not in the local module cache; the subcommand names, flags and exit codes
// are unchanged from the specification. main.go's sibling enroll.go holds the
// enroll implementation.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// ErrNotImplemented marks a subcommand whose behaviour lands in a later task.
// It is exported so the smoke tests and the later tasks can assert on it with
// errors.Is instead of matching message text.
var ErrNotImplemented = errors.New("command not implemented in this build")

// Version is the build stamp. Override at link time with
// -ldflags "-X main.Version=<tag>".
var Version = "dev"

// Exit codes. They are part of the CLI contract: 0 success, 1 runtime failure,
// 2 bad usage. A deployment script wrapping `enroll` distinguishes "the
// terminal is not in the inventory" (1) from "somebody typed the flags wrong"
// (2) without parsing stderr.
const (
	exitOK      = 0
	exitRuntime = 1
	exitUsage   = 2
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// run is main's testable body: args are the arguments after the program name,
// and the two writers keep the CLI assertable from a Go test.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return exitUsage
	}

	var err error
	switch args[0] {
	case "enroll":
		err = runEnroll(ctx, args[1:], stdout)
	case "serve":
		err = runServe(ctx, args[1:], stderr)
	case "rollback":
		err = runRollback(ctx, args[1:], stderr)
	case "doctor":
		err = runDoctor(ctx, args[1:], stderr, stdout)
	case "help", "-h", "-help", "--help":
		usage(stdout)
		return exitOK
	case "version", "--version":
		fmt.Fprintf(stdout, "hospital-endpoint-enroll %s\n", Version)
		return exitOK
	default:
		fmt.Fprintf(stderr, "hospital-endpoint-enroll: 未知子命令 %q\n\n", args[0])
		usage(stderr)
		return exitUsage
	}

	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, flag.ErrHelp):
		// The subcommand already printed its own -h text.
		return exitUsage
	case errors.Is(err, errUsage):
		// A usage error must explain itself on stderr so an operator knows
		// which flag to fix (e.g. rollback's mandatory --reason).
		fmt.Fprintf(stderr, "%s: %v\n", args[0], err)
		return exitUsage
	default:
		fmt.Fprintf(stderr, "%s: %v\n", args[0], err)
		return exitRuntime
	}
}

// errUsage marks an operator mistake (missing or contradictory flags). It maps
// to exit code 2 rather than 1 so a wrapper script can tell "I typed it wrong"
// from "the enrollment failed".
var errUsage = errors.New("用法错误")

func usage(w io.Writer) {
	fmt.Fprint(w, `hospital-endpoint-enroll —— 终端配置接入管家

用法：
  hospital-endpoint-enroll <子命令> [参数]

子命令：
  enroll      跑 5 段接入流水线，把终端写进 endpoint_registry + 首条 config_event
  serve       启动管理面板与 SSE 推送（任务 5 起实现）
  rollback    回滚终端配置到指定 requires_v（任务 10 起实现）
  doctor      体检配置、数据库与样例清单（任务 11 起实现）
  version     打印版本号

常用环境变量：
  DB_PATH         SQLite 数据库路径（enroll 可用 --db 覆盖）
  LISTEN_ADDR     serve 的监听地址（任务 5 起生效）
  INVENTORY_SAMPLE  样例设备清单路径，默认 examples/inventory.sample.json

示例：
  hospital-endpoint-enroll enroll --serial SN-SAMPLE-01 --asset-no ZC-SAMPLE-01 \
      --bastion-account ops-sample --class self_service --db data/endpoint-registry.db
`)
}

// flagSet builds a ContinueOnError FlagSet whose errors surface through run()
// rather than calling os.Exit, so every subcommand is testable in-process.
func flagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// parseOrUsage runs fs.Parse and translates a missing/extra operand into
// errUsage so the exit code is 2 instead of 1.
func parseOrUsage(fs *flag.FlagSet, args []string, want int) error {
	if err := fs.Parse(args); err != nil {
		return err // flag.ErrHelp or a real parse error; both handled by run()
	}
	if want < 0 {
		if fs.NArg() > 0 {
			return fmt.Errorf("%w: %s 不接受位置参数：%v", errUsage, fs.Name(), fs.Args())
		}
		return nil
	}
	if fs.NArg() != want {
		return fmt.Errorf("%w: %s 需要 %d 个位置参数，实际 %d 个（%v）",
			errUsage, fs.Name(), want, fs.NArg(), fs.Args())
	}
	return nil
}

// runServe / runRollback / runDoctor now live in commands.go (task 35).

func listenAddrDefault() string {
	if v := os.Getenv("LISTEN_ADDR"); v != "" {
		return v
	}
	return "127.0.0.1:8080"
}
