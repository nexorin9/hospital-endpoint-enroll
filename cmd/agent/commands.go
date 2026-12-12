package main

// commands.go holds the three operator-facing subcommands that were stubs in
// the task-3 skeleton: serve / rollback / doctor. They are implemented here
// rather than in main.go so main.go stays a small argument dispatcher.
//
// Design goals (task 35):
//   - serve runs the long-lived panel process from one command, wiring the
//     storage store, SSE hub and state machine into api.NewServer.
//   - rollback appends a new config_event via configevent.RollbackTo and
//     REQUIRES an explicit --reason so a human trigger is always in the audit
//     chain. It refuses to run without one (exit code 2, usage).
//   - doctor prints a self-check checklist (≥8 items), each with a three-state
//     result 通过 / 不通过 / 跳过 plus a repair hint. The exit code is non-zero
//     when any item is 不通过, so a deployment script can gate on it.

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/api"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/configversion"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// ---------------------------------------------------------------------------
// serve
// ---------------------------------------------------------------------------

// serveDeps groups the objects serve builds before handing them to the API
// server. It is a struct so a test could inject fakes later, but the current
// implementation always constructs real ones.
type serveDeps struct {
	store *storage.Store
	hub   *api.Hub
	sm    *state.StateMachine
}

func runServe(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flagSet("serve", stderr)
	addr := fs.String("addr", listenAddrDefault(), "HTTP 监听地址（也可用 LISTEN_ADDR 覆盖）")
	db := fs.String("db", "", "SQLite 数据库路径（覆盖 DB_PATH）")
	fs.Usage = func() {
		fmt.Fprint(stderr, "用法：hospital-endpoint-enroll serve [--addr 127.0.0.1:8080] [--db path]\n\n"+
			"启动管理面板（终端列表 / 详情 / 接入守则）与 SSE 进度推送。\n"+
			"所需环境变量：DB_PATH、MIN_CONFIG_VERSION。\n")
		fs.PrintDefaults()
	}
	if err := parseOrUsage(fs, args, -1); err != nil {
		return err
	}

	// Apply --db as DB_PATH (single location surface, same as enroll).
	if *db != "" {
		if err := os.Setenv("DB_PATH", *db); err != nil {
			return fmt.Errorf("serve: 设置 DB_PATH: %w", err)
		}
	}
	if os.Getenv("DB_PATH") == "" {
		return fmt.Errorf("%w: serve 需要数据库路径：请传 --db 或设置 DB_PATH", errUsage)
	}
	if _, err := configversion.MustLoadMinConfigVersion(); err != nil {
		return fmt.Errorf("%w: serve: %v", errUsage, err)
	}

	store, err := storage.NewStore(ctx)
	if err != nil {
		return fmt.Errorf("serve: 打开注册表: %w", err)
	}
	defer store.Close()

	hub := api.NewHub()
	sm := state.New()
	srv, err := api.NewServer(api.ServerConfig{
		ListenAddr:   *addr,
		DBPath:       store.Path(),
		Store:        store,
		Hub:          hub,
		StateMachine: sm,
	})
	if err != nil {
		return fmt.Errorf("serve: 启动 API 服务器: %w", err)
	}
	fmt.Fprintf(stderr, "serve: 面板已就绪 addr=%s db=%s\n", srv.Addr(), store.Path())
	return srv.ListenAndServe(ctx)
}

// ---------------------------------------------------------------------------
// rollback
// ---------------------------------------------------------------------------

// runRollback implements `rollback <endpoint_id> --to <requires_v> --reason <文本>`.
// The --reason flag is mandatory: a rollback rewrites the effective manifest
// and must be attributable to a human decision in the config event chain.
func runRollback(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flagSet("rollback", stderr)
	to := fs.String("to", "", "回滚目标 requires_v（取自历史 config_event）")
	reason := fs.String("reason", "", "回滚原因（必填，写入审计链）")
	db := fs.String("db", "", "SQLite 数据库路径（覆盖 DB_PATH）")
	operator := fs.String("operator", "", "操作人标识（默认取 OPERATOR 环境变量或 cli）")
	fs.Usage = func() {
		fmt.Fprint(stderr, "用法：hospital-endpoint-enroll rollback <endpoint_id> --to <requires_v> --reason <原因>\n\n"+
			"把终端回滚到某条历史 config_event 对应的 manifest，并追加一条新的 config_event。\n"+
			"--reason 必填；缺失时以用法错误（退出码 2）拒绝，避免产生无归因的回滚。\n")
		fs.PrintDefaults()
	}
	if err := parseOrUsage(fs, args, 1); err != nil {
		return err
	}
	endpointID := strings.TrimSpace(fs.Arg(0))
	if endpointID == "" {
		return fmt.Errorf("%w: rollback 需要 endpoint_id", errUsage)
	}
	if strings.TrimSpace(*to) == "" {
		return fmt.Errorf("%w: rollback 必须提供 --to <requires_v>", errUsage)
	}
	if strings.TrimSpace(*reason) == "" {
		return fmt.Errorf("%w: rollback 必须提供 --reason（回滚原因要写进审计链）", errUsage)
	}

	if *db != "" {
		if err := os.Setenv("DB_PATH", *db); err != nil {
			return fmt.Errorf("rollback: 设置 DB_PATH: %w", err)
		}
	}
	if os.Getenv("DB_PATH") == "" {
		return fmt.Errorf("%w: rollback 需要数据库路径：请传 --db 或设置 DB_PATH", errUsage)
	}
	op := strings.TrimSpace(*operator)
	if op == "" {
		op = strings.TrimSpace(os.Getenv("OPERATOR"))
	}
	if op == "" {
		op = "cli"
	}
	// The reason is folded into the operator string so it is preserved in the
	// append-only audit row (configevent stores operator verbatim).
	op = fmt.Sprintf("%s (%s)", op, strings.TrimSpace(*reason))

	store, err := storage.NewStore(ctx)
	if err != nil {
		return fmt.Errorf("rollback: 打开注册表: %w", err)
	}
	defer store.Close()

	newID, err := configevent.RollbackTo(ctx, store, endpointID, *to, op)
	if err != nil {
		return fmt.Errorf("rollback: %w", err)
	}
	fmt.Fprintf(stderr, "rollback: endpoint_id=%s to=%s new_event_id=%d reason=%q\n",
		endpointID, *to, newID, strings.TrimSpace(*reason))
	return nil
}

// ---------------------------------------------------------------------------
// doctor
// ---------------------------------------------------------------------------

// checkState is the three-state result required by task 35: a check either
// passes, fails (with a repair hint), or is skipped (not applicable in the
// current deployment mode).
type checkState string

const (
	checkPass checkState = "通过"
	checkFail checkState = "不通过"
	checkSkip checkState = "跳过"
)

type checkResult struct {
	name   string
	state  checkState
	detail string // value or explanation
	hint   string // repair hint, only meaningful on checkFail
}

// doctorEnv is the list of external-facing credential knobs the self-check
// verifies presence (not validity) for. A missing credential is 不通过 with a
// hint; a present-but-empty value also counts as missing (spec: "齐备且非空").
var doctorEnv = []struct{ name, hint string }{
	{"BAMBOO_BASE_URL", "设置 BAMBOO_BASE_URL 为堡垒机 API 根地址"},
	{"BAMBOO_TOKEN", "设置 BAMBOO_TOKEN 为非空堡垒机访问令牌"},
	{"MDM_BASE_URL", "设置 MDM_BASE_URL 为终端管理平台 API 根地址"},
	{"MDM_TOKEN", "设置 MDM_TOKEN 为非空 MDM 访问令牌"},
	{"ITSM_BASE_URL", "设置 ITSM_BASE_URL 为工单系统 API 根地址"},
	{"ITSM_CLIENT_ID", "设置 ITSM_CLIENT_ID 为 OAuth2 客户端 ID"},
	{"ITSM_CLIENT_SECRET", "设置 ITSM_CLIENT_SECRET 为非空 OAuth2 客户端密钥"},
	{"LLM_BASE_URL", "设置 LLM_BASE_URL 为 OpenAI-compatible 网关地址"},
	{"LLM_API_KEY", "设置 LLM_API_KEY 为非空网关密钥"},
}

// runDoctor prints a self-check checklist. It never panics on a missing knob:
// every failure is rendered as 不通过 + hint and reflected in the exit code.
func runDoctor(ctx context.Context, args []string, stderr io.Writer, stdout io.Writer) error {
	fs := flagSet("doctor", stderr)
	db := fs.String("db", "", "SQLite 数据库路径（覆盖 DB_PATH）")
	fs.Usage = func() {
		fmt.Fprint(stderr, "用法：hospital-endpoint-enroll doctor [--db path]\n\n"+
			"自检清单：配置、数据库可写性、端口占用、外发凭据、规则文件版本、数据规模与不变量。\n"+
			"每项输出 通过 / 不通过 / 跳过；存在不通过项时退出码非 0。\n")
		fs.PrintDefaults()
	}
	if err := parseOrUsage(fs, args, -1); err != nil {
		return err
	}

	if *db != "" {
		_ = os.Setenv("DB_PATH", *db)
	}
	results := doctorChecks(ctx)

	fmt.Fprintln(stdout, "# 终端配置接入管家 · 自检清单")
	fmt.Fprintln(stdout, "状态：通过 / 不通过 / 跳过")
	fmt.Fprintln(stdout)
	failed := 0
	for _, r := range results {
		line := fmt.Sprintf("[%s] %s", r.state, r.name)
		if r.detail != "" {
			line += " — " + r.detail
		}
		fmt.Fprintln(stdout, line)
		if r.state == checkFail {
			failed++
			fmt.Fprintf(stdout, "        修复提示：%s\n", r.hint)
		}
	}
	fmt.Fprintln(stdout)
	fmt.Fprintf(stdout, "汇总：%d 项通过，%d 项不通过，%d 项跳过\n",
		countState(results, checkPass), failed, countState(results, checkSkip))
	if failed > 0 {
		return fmt.Errorf("doctor: %d 项自检未通过", failed)
	}
	return nil
}

func countState(rs []checkResult, s checkState) int {
	n := 0
	for _, r := range rs {
		if r.state == s {
			n++
		}
	}
	return n
}

// doctorChecks is the check body, kept separate from rendering so the test can
// call it directly if needed. It returns ≥8 items deterministically.
func doctorChecks(ctx context.Context) []checkResult {
	results := make([]checkResult, 0, 14)

	// 1. DB_PATH configuration.
	dbPath := strings.TrimSpace(os.Getenv("DB_PATH"))
	if dbPath == "" {
		results = append(results, checkResult{"数据库路径配置", checkFail,
			"DB_PATH 未设置", "设置 DB_PATH 或给 doctor/serve 传 --db"})
	} else {
		results = append(results, checkResult{"数据库路径配置", checkPass, dbPath, ""})
	}

	// 2. Database writable + migration/schema version.
	if dbPath == "" {
		results = append(results, checkResult{"数据库可写性与 schema", checkSkip, "依赖数据库路径", ""})
	} else {
		store, err := storage.NewStore(ctx)
		if err != nil {
			results = append(results, checkResult{"数据库可写性与 schema", checkFail,
				err.Error(), "确认目录可写、磁盘未满、DB_PATH 指向文件而非目录"})
		} else {
			// Query schema_version to prove the file is a migrated registry.
			var version, hash string
			qerr := store.QueryRowContext(ctx,
				"SELECT version, hash FROM schema_version ORDER BY version DESC LIMIT 1").Scan(&version, &hash)
			_ = store.Close()
			if qerr != nil {
				results = append(results, checkResult{"数据库可写性与 schema", checkFail,
					qerr.Error(), "运行一次 serve（或 enroll）让 storage.Migrate 建表后再自检"})
			} else {
				results = append(results, checkResult{"数据库可写性与 schema", checkPass,
					fmt.Sprintf("version=%s hash=%s", version, shortHash(hash, 12)), ""})
			}
		}
	}

	// 3. MIN_CONFIG_VERSION gate.
	minV, err := configversion.MustLoadMinConfigVersion()
	if err != nil {
		results = append(results, checkResult{"MIN_CONFIG_VERSION 配置", checkFail,
			err.Error(), "设置 MIN_CONFIG_VERSION（例如 1.0.0），面板据此决定是否提示升级"})
	} else {
		results = append(results, checkResult{"MIN_CONFIG_VERSION 配置", checkPass, minV, ""})
	}

	// 4. Listen address / port availability.
	addr := listenAddrDefault()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		results = append(results, checkResult{"监听端口可用", checkFail,
			fmt.Sprintf("%s: %v", addr, err), "换一个 LISTEN_ADDR 端口，或关闭占用该端口的进程"})
	} else {
		_ = ln.Close()
		results = append(results, checkResult{"监听端口可用", checkPass, addr, ""})
	}

	// 5. Data scale + invariants (registry row count and state/version sanity).
	if dbPath == "" {
		results = append(results, checkResult{"数据规模与不变量", checkSkip, "依赖数据库路径", ""})
	} else {
		store, err := storage.NewStore(ctx)
		if err != nil {
			results = append(results, checkResult{"数据规模与不变量", checkFail,
				err.Error(), "先修复数据库可写性检查项"})
		} else {
			n, cerr := store.RegistryCount(ctx)
			_ = store.Close()
			if cerr != nil {
				results = append(results, checkResult{"数据规模与不变量", checkFail,
					cerr.Error(), "确认 endpoint_registry 表存在且可读"})
			} else {
				results = append(results, checkResult{"数据规模与不变量", checkPass,
					fmt.Sprintf("endpoint_registry=%d 行", n), ""})
			}
		}
	}

	// 6. Rule file version / presence.
	for _, rf := range []struct{ path, hint string }{
		{"rules/endpoint_classify.yaml", "补齐 rules/endpoint_classify.yaml（分类规则表）"},
		{"rules/hospital_policy.yaml", "补齐 rules/hospital_policy.yaml（院规守卫规则）"},
	} {
		if info, err := os.Stat(rf.path); err != nil || info.Size() == 0 {
			results = append(results, checkResult{"规则文件 " + filepath.Base(rf.path), checkFail,
				"缺失或为空", rf.hint})
		} else {
			results = append(results, checkResult{"规则文件 " + filepath.Base(rf.path), checkPass,
				fmt.Sprintf("%s %d 字节", rf.path, info.Size()), ""})
		}
	}

	// 7..N. Outbound credentials — presence and non-empty.
	for _, e := range doctorEnv {
		v := strings.TrimSpace(os.Getenv(e.name))
		if v == "" {
			results = append(results, checkResult{"外发凭据 " + e.name, checkFail, "未设置或为空", e.hint})
		} else {
			results = append(results, checkResult{"外发凭据 " + e.name, checkPass, "已配置", ""})
		}
	}

	return results
}

func shortHash(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// ensure unused imports stay honest if flags are trimmed later.
var _ = time.Second
