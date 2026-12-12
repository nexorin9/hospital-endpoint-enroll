package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// repoInventory is the checked-in 脱敏设备清单, reached relative to this
// package. Using the real file (rather than another temp fixture) means the CLI
// smoke test also proves the sample every README command quotes actually parses.
const repoInventory = "../../examples/inventory.sample.json"

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errBuf bytes.Buffer
	code := run(context.Background(), args, &out, &errBuf)
	return code, out.String(), errBuf.String()
}

// The self-check from task 3: one enroll must leave exactly one registry row and
// one config event whose prev_yaml is NULL, and must say so on stdout.
func TestEnrollSelfCheckEndToEnd(t *testing.T) {
	db := filepath.Join(t.TempDir(), "endpoint-registry.db")
	t.Setenv("INVENTORY_SAMPLE", repoInventory)

	code, stdout, stderr := runCLI(t,
		"enroll",
		"--serial", "SN-SAMPLE-01",
		"--asset-no", "ZC-SAMPLE-01",
		"--bastion-account", "ops-sample",
		"--class", "self_service",
		"--db", db,
	)
	if code != exitOK {
		t.Fatalf("exit code = %d, want 0\nstderr: %s", code, stderr)
	}

	for _, want := range []string{
		"endpoint_id=",
		"endpoint_config_version=1",
		"state=pending",
		"endpoint_class=self_service",
		"requires_v=1.0.0",
		"stages_complete=true",
		"deferred_stages=-",
		"resume=false",
		"replay_itsm=false",
		"config_event_prev_yaml=NULL",
		"[1/5] 已读到指纹",
		"[5/5] 已写注册",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout missing %q\n---\n%s", want, stdout)
		}
	}

	// Verify against the database itself rather than the command's own claim.
	store := openStoreAt(t, db)
	ctx := context.Background()
	if n, err := store.RegistryCount(ctx); err != nil || n != 1 {
		t.Errorf("endpoint_registry rows = %d (err %v), want 1", n, err)
	}
	var endpointID string
	for _, line := range strings.Split(stdout, "\n") {
		if v, ok := strings.CutPrefix(line, "endpoint_id="); ok {
			endpointID = v
		}
	}
	events, err := store.ListConfigEventsDESC(ctx, endpointID, 10)
	if err != nil {
		t.Fatalf("ListConfigEventsDESC: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("config events = %d, want 1", len(events))
	}
	if events[0].PrevYAML != "" {
		t.Errorf("prev_yaml = %q, want empty (SQL NULL)", events[0].PrevYAML)
	}
	if events[0].NextYAML == "" {
		t.Error("next_yaml is empty; the first event must carry the 初始 manifest")
	}
}

func TestEnrollRejectsMissingFlagsAndBadClass(t *testing.T) {
	db := filepath.Join(t.TempDir(), "endpoint-registry.db")
	cases := []struct {
		name string
		args []string
	}{
		{"no flags", []string{"enroll"}},
		{"missing serial", []string{"enroll", "--asset-no", "ZC-SAMPLE-01", "--bastion-account", "ops", "--class", "self_service"}},
		{"missing class", []string{"enroll", "--serial", "SN-SAMPLE-01", "--asset-no", "ZC-SAMPLE-01", "--bastion-account", "ops"}},
		{"unknown class", []string{"enroll", "--serial", "SN-SAMPLE-01", "--asset-no", "ZC-SAMPLE-01", "--bastion-account", "ops", "--class", "ward_pc"}},
		{"unknown device", []string{"enroll", "--serial", "SN-NOT-IN-SAMPLE", "--asset-no", "ZC-NOT-IN-SAMPLE", "--bastion-account", "ops", "--class", "print"}},
		{"stray positional", []string{"enroll", "--serial", "SN-SAMPLE-01", "--extra", "x"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("INVENTORY_SAMPLE", repoInventory)
			code, _, _ := runCLI(t, append(tc.args, "--db", db)...)
			if code == exitOK {
				t.Fatalf("exit code = 0, want failure")
			}
		})
	}
	// A rejected enroll must not have created a database at all.
	if _, err := os.Stat(db); err == nil {
		if n := mustRegistryCount(t, db); n != 0 {
			t.Errorf("endpoint_registry rows = %d after rejected enrolls, want 0", n)
		}
	}
}

// A terminal that is not on the inventory is an operator/data problem (exit 1),
// while a mistyped flag is a usage problem (exit 2). A deployment script
// distinguishes the two by exit code alone.
func TestEnrollExitCodeSeparatesUsageFromRuntime(t *testing.T) {
	db := filepath.Join(t.TempDir(), "endpoint-registry.db")
	t.Setenv("INVENTORY_SAMPLE", repoInventory)

	usage, _, _ := runCLI(t, "enroll", "--serial", "SN-SAMPLE-01")
	if usage != exitUsage {
		t.Errorf("missing flags: exit = %d, want %d", usage, exitUsage)
	}

	runtime, _, _ := runCLI(t, "enroll",
		"--serial", "SN-NOT-IN-SAMPLE", "--asset-no", "ZC-NOT-IN-SAMPLE",
		"--bastion-account", "ops", "--class", "print", "--db", db)
	if runtime != exitRuntime {
		t.Errorf("unknown device: exit = %d, want %d", runtime, exitRuntime)
	}
}

// T35: rollback requires an explicit --reason and --to; a missing reason is a
// usage error (exit 2) so no un-attributed rollback can land in the audit chain.
func TestRollbackRequiresReason(t *testing.T) {
	db := filepath.Join(t.TempDir(), "endpoint-registry.db")
	t.Setenv("DB_PATH", db)

	// (a) no --to / no --reason → usage error.
	code, _, stderr := runCLI(t, "rollback", "--db", db, "deadbeef")
	if code != exitUsage {
		t.Errorf("missing --to: exit = %d, want %d (stderr %q)", code, exitUsage, stderr)
	}

	// (b) --to but no --reason → usage error, with a hint about the reason.
	code, _, stderr = runCLI(t, "rollback", "--to", "1.0.0", "--db", db, "deadbeef")
	if code != exitUsage {
		t.Errorf("missing --reason: exit = %d, want %d (stderr %q)", code, exitUsage, stderr)
	}
	if !strings.Contains(stderr, "--reason") {
		t.Errorf("stderr = %q, want it to mention --reason", stderr)
	}
}

// T35: doctor prints a checklist where each item is 通过 / 不通过 / 跳过 and
// missing credentials show 不通过 with a repair hint and a non-zero exit code.
func TestDoctorChecklist(t *testing.T) {
	db := filepath.Join(t.TempDir(), "endpoint-registry.db")
	// Ensure credentials are absent so the credential checks fail deterministically.
	for _, k := range []string{
		"BAMBOO_BASE_URL", "BAMBOO_TOKEN", "MDM_BASE_URL", "MDM_TOKEN",
		"ITSM_BASE_URL", "ITSM_CLIENT_ID", "ITSM_CLIENT_SECRET",
		"LLM_BASE_URL", "LLM_API_KEY",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("DB_PATH", db)

	code, stdout, _ := runCLI(t, "doctor", "--db", db)
	if code == exitOK {
		t.Errorf("doctor with no credentials: exit = %d, want non-zero", code)
	}
	// At least 8 checklist items, each rendered as a three-state line.
	states := strings.Count(stdout, "[通过]") + strings.Count(stdout, "[不通过]") + strings.Count(stdout, "[跳过]")
	if states < 8 {
		t.Errorf("checklist items = %d, want >= 8\n%s", states, stdout)
	}
	if !strings.Contains(stdout, "不通过") {
		t.Errorf("stdout missing 不通过 state:\n%s", stdout)
	}
	if !strings.Contains(stdout, "修复提示") {
		t.Errorf("stdout missing repair hint:\n%s", stdout)
	}
	if !strings.Contains(stdout, "汇总") {
		t.Errorf("stdout missing summary line:\n%s", stdout)
	}
}

// T35: enroll accepts --resume and --replay-itsm and echoes both flags, so a
// wrapper script can assert which entry point was used.
func TestEnrollResumeFlag(t *testing.T) {
	db := filepath.Join(t.TempDir(), "endpoint-registry.db")
	t.Setenv("INVENTORY_SAMPLE", repoInventory)
	code, stdout, stderr := runCLI(t,
		"enroll",
		"--serial", "SN-SAMPLE-01", "--asset-no", "ZC-SAMPLE-01",
		"--bastion-account", "ops-sample", "--class", "self_service",
		"--resume", "--replay-itsm", "--db", db,
	)
	if code != exitOK {
		t.Fatalf("enroll --resume: exit = %d, want 0\nstderr: %s", code, stderr)
	}
	for _, want := range []string{"resume=true", "replay_itsm=true"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout missing %q\n%s", want, stdout)
		}
	}
}

func TestHelpAndVersion(t *testing.T) {
	if code, stdout, _ := runCLI(t, "help"); code != exitOK || !strings.Contains(stdout, "enroll") {
		t.Errorf("help: code %d, stdout %q", code, stdout)
	}
	if code, stdout, _ := runCLI(t, "version"); code != exitOK || !strings.Contains(stdout, "hospital-endpoint-enroll") {
		t.Errorf("version: code %d, stdout %q", code, stdout)
	}
	code, _, stderr := runCLI(t, "nope")
	if code != exitUsage {
		t.Errorf("unknown subcommand: exit = %d, want %d", code, exitUsage)
	}
	if !strings.Contains(stderr, "未知子命令") {
		t.Errorf("stderr = %q", stderr)
	}
}

func openStoreAt(t *testing.T, db string) *storage.Store {
	t.Helper()
	t.Setenv("DB_PATH", db)
	s, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("storage.NewStore(%s): %v", db, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func mustRegistryCount(t *testing.T, db string) int {
	t.Helper()
	s := openStoreAt(t, db)
	n, err := s.RegistryCount(context.Background())
	if err != nil {
		t.Fatalf("RegistryCount: %v", err)
	}
	return n
}
