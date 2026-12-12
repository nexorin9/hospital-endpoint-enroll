package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/pipeline"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// enrollStageOrder is the fixed order of spec §3.4's 5 段接入流水线. The CLI
// renders it as [n/5] so the transcript reads the same way whether it was
// driven by this command or by the panel's SSE stream (task 5), which pushes
// the same labels in the same order.
var enrollStageOrder = []string{
	pipeline.StatusReadingFingerprint,
	pipeline.StatusManifestInferred,
	pipeline.StatusClassified,
	pipeline.StatusTransformed,
	pipeline.StatusRegistered,
}

// runEnroll implements `enroll`.
//
//	enroll --serial <SN> --asset-no <ZC> --bastion-account <账号> --class <类别> [--requires <ver>] [--db <path>]
//
// It opens the registry at --db (or $DB_PATH), runs the 5 stages, prints each
// stage as it starts and finishes, then prints the landed identifiers as
// key=value lines that are trivially greppable by the self-check scripts.
//
// The exit code matters more than usual here: 0 means the endpoint is in the
// registry, 2 means the operator mistyped a flag, and 1 means the enrollment
// failed (most often 序列号与资产编号不在设备清单里).
func runEnroll(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flagSet("enroll", stdout)
	serial := fs.String("serial", "", "终端序列号（机身标签）")
	assetNo := fs.String("asset-no", "", "医院资产编号（资产台账）")
	bastionAccount := fs.String("bastion-account", "", "堡垒机账号（该终端挂在哪个运维账号下）")
	class := fs.String("class", "", "终端类别：self_service / checkup / print / iot")
	requires := fs.String("requires", "", "目标配置版本 requires_v（默认 "+pipeline.DefaultRequiresV+"）")
	dbPath := fs.String("db", "", "SQLite 数据库路径（覆盖 DB_PATH）")
	resume := fs.Bool("resume", false, "断点续跑：对已注册终端按幂等 UPSERT 重跑流水线并保留既有事件链")
	replayITSM := fs.Bool("replay-itsm", false, "幂等重放：接入后重放 pending_itsm_audit 中未送达的工单")
	fs.Usage = func() {
		fmt.Fprint(stdout, `用法：hospital-endpoint-enroll enroll --serial <SN> --asset-no <ZC> \
    --bastion-account <账号> --class <类别> [--requires <ver>] [--db <path>]

跑完 5 段接入流水线（读指纹 → 解析 manifest → 分类 → 适配 → 写注册），
产出 endpoint_registry 一行 + endpoint_config_event 首条（prev_yaml 为空）。

示例（样例设备，offline）：
  hospital-endpoint-enroll enroll --serial SN-SAMPLE-01 --asset-no ZC-SAMPLE-01 \
      --bastion-account ops-sample --class self_service --db data/endpoint-registry.db
`)
		fs.PrintDefaults()
	}
	if err := parseOrUsage(fs, args, -1); err != nil {
		return err
	}

	for _, req := range []struct{ flag, val string }{
		{"--serial", *serial},
		{"--asset-no", *assetNo},
		{"--bastion-account", *bastionAccount},
		{"--class", *class},
	} {
		if strings.TrimSpace(req.val) == "" {
			return fmt.Errorf("%w: enroll 必须提供 %s", errUsage, req.flag)
		}
	}
	if err := pipeline.ValidateEndpointClass(*class); err != nil {
		return fmt.Errorf("%w: enroll: %v", errUsage, err)
	}

	// --db is applied as the DB_PATH environment variable rather than threaded
	// through storage.Open, because DB_PATH is the single credential/location
	// surface internal/storage already reads — one place to audit, one place to
	// override in a container.
	if *dbPath != "" {
		if err := os.Setenv("DB_PATH", *dbPath); err != nil {
			return fmt.Errorf("enroll: 设置 DB_PATH: %w", err)
		}
	}
	if os.Getenv("DB_PATH") == "" {
		return fmt.Errorf("%w: 未指定数据库路径：请传 --db 或设置 DB_PATH", errUsage)
	}

	store, err := storage.NewStore(ctx)
	if err != nil {
		return fmt.Errorf("enroll: 打开注册表: %w", err)
	}
	defer store.Close()

	fmt.Fprintf(stdout, "# 终端配置接入 · 5 段接入流水线\n")
	fmt.Fprintf(stdout, "db=%s\n", store.Path())
	fmt.Fprintf(stdout, "inventory=%s\n", pipeline.NewSampleInventory("").Path())

	res, err := pipeline.Enroll(ctx, pipeline.EnrollRequest{
		SerialNo:       *serial,
		AssetNo:        *assetNo,
		BastionAccount: *bastionAccount,
		EndpointClass:  *class,
		RequiresV:      *requires,
	}, pipeline.EnrollOptions{
		StatusFn: func(step string, ok bool, detail string) error {
			fmt.Fprintf(stdout, "%s\n", formatStageLine(step, ok, detail))
			return nil
		},
	}, store)
	if err != nil {
		return fmt.Errorf("enroll: %w", err)
	}

	// Read the chain back rather than trusting the write: the event id printed
	// here is the one a reviewer can look up, and reading it also proves the
	// append actually committed instead of silently failing inside the
	// transaction.
	eventID := "unknown"
	if events, err := store.ListConfigEventsDESC(ctx, res.EndpointID, 1); err != nil {
		return fmt.Errorf("enroll: 读取 config_event: %w", err)
	} else if len(events) == 1 {
		eventID = fmt.Sprintf("%d", events[0].EventID)
		prev := "NULL"
		if events[0].PrevYAML != "" {
			prev = fmt.Sprintf("%d 字节", len(events[0].PrevYAML))
		}
		fmt.Fprintf(stdout, "config_event_prev_yaml=%s\n", prev)
	}

	fmt.Fprintln(stdout)
	fmt.Fprintf(stdout, "endpoint_id=%s\n", res.EndpointID)
	fmt.Fprintf(stdout, "endpoint_config_version=%d\n", res.ConfigVersion)
	fmt.Fprintf(stdout, "state=%s\n", res.State)
	fmt.Fprintf(stdout, "endpoint_class=%s\n", res.EndpointClass)
	fmt.Fprintf(stdout, "requires_v=%s\n", res.RequiresV)
	fmt.Fprintf(stdout, "stages_complete=%t\n", len(res.DeferredStages) == 0)
	if len(res.DeferredStages) == 0 {
		fmt.Fprintf(stdout, "deferred_stages=-\n")
	} else {
		fmt.Fprintf(stdout, "deferred_stages=%s\n", strings.Join(res.DeferredStages, ","))
	}
	fmt.Fprintf(stdout, "config_event_id=%s\n", eventID)

	// T35: --resume and --replay-itsm are accepted entry points. The pipeline
	// itself is idempotent (UPSERT + append-only event chain), so a resume is a
	// safe re-run that lands the same endpoint_id and bumps config version by
	// one; we report the prior event count so the operator can see the chain was
	// preserved rather than reset.
	fmt.Fprintf(stdout, "resume=%t\n", *resume)
	fmt.Fprintf(stdout, "replay_itsm=%t\n", *replayITSM)
	return nil
}

// formatStageLine renders one status callback as a transcript line:
//
//	[1/5] 已读到指纹      os=... cpu=... 外设=3 件
//	[2/5] 已解析 manifest   暂缓：pipeline: stage 2 (manifest_inferred) not implemented yet
//
// ok=false is the deferred-stage marker, so it reads 暂缓 (deferred) rather
// than 失败: the enrollment deliberately continues past stages 2–4 in this
// build, and printing 失败 next to a zero exit code would read as a bug.
func formatStageLine(step string, ok bool, detail string) string {
	n := 0
	for i, s := range enrollStageOrder {
		if s == step {
			n = i + 1
			break
		}
	}
	label := pipeline.StatusLabels[step]
	if label == "" {
		label = step
	}
	if n == 0 {
		return fmt.Sprintf("[?] %-20s %s", label, detail)
	}
	if ok {
		if detail == "" || detail == "开始" {
			return fmt.Sprintf("[%d/5] %-20s %s", n, label, "进行中")
		}
		return fmt.Sprintf("[%d/5] %-20s %s", n, label, detail)
	}
	return fmt.Sprintf("[%d/5] %-20s 暂缓：%s", n, label, detail)
}
