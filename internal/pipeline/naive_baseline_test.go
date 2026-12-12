package pipeline

import (
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
	_ "modernc.org/sqlite"
)

func TestNaiveAndGuardedEnrollTableDriven(t *testing.T) {
	cases := []struct {
		name      string
		c         Case
		wantNaive string
		wantGuard string
	}{
		{
			name:      "all checks pass",
			c:         Case{ID: "C1", Input: "normal kiosk", VersionOK: true, TransitionOK: true, PolicyOK: true},
			wantNaive: "pass", wantGuard: "pass",
		},
		{
			name:      "version mismatch",
			c:         Case{ID: "C2", Input: "old schema", VersionOK: false, TransitionOK: true, PolicyOK: true},
			wantNaive: "pass", wantGuard: "reject",
		},
		{
			name:      "illegal transition",
			c:         Case{ID: "C3", Input: "pending to disconnected", VersionOK: true, TransitionOK: false, PolicyOK: true},
			wantNaive: "pass", wantGuard: "reject",
		},
		{
			name:      "policy require ack",
			c:         Case{ID: "C4", Input: "camera not acked", VersionOK: true, TransitionOK: true, PolicyOK: false},
			wantNaive: "pass", wantGuard: "manual",
		},
		{
			name:      "hard failure wins over policy",
			c:         Case{ID: "C5", Input: "version and policy", VersionOK: false, TransitionOK: true, PolicyOK: false},
			wantNaive: "pass", wantGuard: "reject",
		},
		{
			name:      "all fail",
			c:         Case{ID: "C6", Input: "everything broken"},
			wantNaive: "pass", wantGuard: "reject",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NaiveEnroll(tc.c); got != tc.wantNaive {
				t.Errorf("NaiveEnroll = %q, want %q", got, tc.wantNaive)
			}
			if got := GuardedEnroll(tc.c); got != tc.wantGuard {
				t.Errorf("GuardedEnroll = %q, want %q", got, tc.wantGuard)
			}
		})
	}
}

func TestCompareBaselineMarkdownAndHighRisk(t *testing.T) {
	cases := []Case{
		{ID: "A", Input: "normal", VersionOK: true, TransitionOK: true, PolicyOK: true},
		{ID: "B", Input: "stale version", VersionOK: false, TransitionOK: true, PolicyOK: true},
		{ID: "C", Input: "bad jump", VersionOK: true, TransitionOK: false, PolicyOK: true},
		{ID: "D", Input: "policy pending", VersionOK: true, TransitionOK: true, PolicyOK: false},
	}

	report, highRisk := CompareBaseline(cases)
	if highRisk != 3 {
		t.Fatalf("highRisk = %d, want 3 (B/C/D are naive pass but guarded reject/manual)", highRisk)
	}

	for _, want := range []string{
		"| ID | Input | Naive | Guarded | Risk |",
		"| A | normal | pass | pass | - |",
		"| B | stale version | pass | reject | HIGH |",
		"| C | bad jump | pass | reject | HIGH |",
		"| D | policy pending | pass | manual | HIGH |",
		"Total: 4 cases, high-risk naive passes: 3",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report missing %q:\n%s", want, report)
		}
	}
}

func TestCompareBaselineEmptyAndEscaping(t *testing.T) {
	report, n := CompareBaseline(nil)
	if n != 0 || !strings.Contains(report, "Total: 0 cases, high-risk naive passes: 0") {
		t.Fatalf("empty report = (%q,%d)", report, n)
	}

	report, n = CompareBaseline([]Case{{ID: "", Input: "a|b\nc", VersionOK: true, TransitionOK: true, PolicyOK: true}})
	if n != 0 {
		t.Fatalf("highRisk = %d, want 0", n)
	}
	if !strings.Contains(report, "a\\|b c") || !strings.Contains(report, "(no-id)") {
		t.Errorf("report did not sanitize input or default id:\n%s", report)
	}
}

func newBaselineDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "baseline.db"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if err := storage.Migrate(context.Background(), db); err != nil {
		t.Fatalf("storage.Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestBaselineComparison 跑 24 条固定用例的双路径对照，并把 CSV/MD 报告写到
// reports/。报告由测试一键重生成，避免文档与代码脱节。
func TestBaselineComparison(t *testing.T) {
	ctx := context.Background()
	db := newBaselineDB(t)
	rows, err := RunBaselineComparison(ctx, db)
	if err != nil {
		t.Fatalf("RunBaselineComparison: %v", err)
	}
	if len(rows) != 24 {
		t.Fatalf("comparison rows = %d, want 24", len(rows))
	}

	mdPath, csvPath, err := WriteBaselineReports(filepath.Join("..", "..", "reports"), rows)
	if err != nil {
		t.Fatalf("WriteBaselineReports: %v", err)
	}
	csvBlob, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read csv: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(csvBlob)), "\n")
	if len(lines) != 25 {
		t.Fatalf("csv lines = %d, want 25 (header + 24 cases)", len(lines))
	}
	for _, col := range []string{"baseline_verdict", "product_verdict", "difference"} {
		if !strings.Contains(lines[0], col) {
			t.Errorf("csv header missing %q: %s", col, lines[0])
		}
	}
	mdBlob, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("read md: %v", err)
	}
	md := string(mdBlob)
	for _, want := range []string{"判定差异总数", "高风险误放行数", "典型差异 1", "典型差异 2", "典型差异 3"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown report missing %q", want)
		}
	}

	diffs, high := 0, 0
	for _, r := range rows {
		if r.Difference {
			diffs++
		}
		if r.HighRisk {
			high++
		}
	}
	if diffs <= 0 || high <= 0 {
		t.Fatalf("differences=%d highRisk=%d, want both > 0", diffs, high)
	}
	t.Logf("baseline comparison: cases=%d differences=%d high-risk=%d -> %s / %s",
		len(rows), diffs, high, mdPath, csvPath)
}

// TestBaselineComparisonRun 逐条断言双路径判定与预期一致，并确认朴素路径确实
// 把 24 行写进了注册表（即基线不是空谈）。
func TestBaselineComparisonRun(t *testing.T) {
	ctx := context.Background()
	db := newBaselineDB(t)
	rows, err := RunBaselineComparison(ctx, db)
	if err != nil {
		t.Fatalf("RunBaselineComparison: %v", err)
	}
	for _, r := range rows {
		if r.NaiveVerdict != "pass" {
			t.Errorf("%s naive verdict = %q, want pass", r.Case.ID, r.NaiveVerdict)
		}
		if r.ProductVerdict != r.Case.WantVerdict {
			t.Errorf("%s product verdict = %q, want %q", r.Case.ID, r.ProductVerdict, r.Case.WantVerdict)
		}
		if r.ProductReason == "" {
			t.Errorf("%s product reason is empty", r.Case.ID)
		}
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM endpoint_registry`).Scan(&n); err != nil {
		t.Fatalf("count registry: %v", err)
	}
	if n != 24 {
		t.Errorf("naive registry rows = %d, want 24", n)
	}
}

// TestBaselineReportsRiskFalsePositives 从生成的 CSV 反读高风险误放行数量，
// 确保报告里的数字与运行时判定一致，而不是写死的文案。
func TestBaselineReportsRiskFalsePositives(t *testing.T) {
	ctx := context.Background()
	db := newBaselineDB(t)
	rows, err := RunBaselineComparison(ctx, db)
	if err != nil {
		t.Fatalf("RunBaselineComparison: %v", err)
	}
	_, csvPath, err := WriteBaselineReports(filepath.Join("..", "..", "reports"), rows)
	if err != nil {
		t.Fatalf("WriteBaselineReports: %v", err)
	}
	blob, err := os.ReadFile(csvPath)
	if err != nil {
		t.Fatalf("read csv: %v", err)
	}
	records, err := csv.NewReader(strings.NewReader(string(blob))).ReadAll()
	if err != nil {
		t.Fatalf("parse csv: %v", err)
	}
	if len(records) != 25 {
		t.Fatalf("csv records = %d, want 25", len(records))
	}
	wantHigh, wantDiff := 0, 0
	for _, r := range rows {
		if r.HighRisk {
			wantHigh++
		}
		if r.Difference {
			wantDiff++
		}
	}
	gotHigh, gotDiff := 0, 0
	for _, rec := range records[1:] {
		if rec[5] == "yes" {
			gotDiff++
		}
		if rec[6] == "yes" {
			gotHigh++
		}
	}
	if gotHigh != wantHigh || gotDiff != wantDiff || gotHigh <= 0 {
		t.Fatalf("csv high=%d diff=%d, want high=%d diff=%d (>0)", gotHigh, gotDiff, wantHigh, wantDiff)
	}
	mdBlob, err := os.ReadFile(filepath.Join("..", "..", "reports", "baseline_compare.md"))
	if err != nil {
		t.Fatalf("read md: %v", err)
	}
	if !strings.Contains(string(mdBlob), fmt.Sprint(wantHigh)) {
		t.Errorf("markdown does not report high-risk count %d", wantHigh)
	}
}
