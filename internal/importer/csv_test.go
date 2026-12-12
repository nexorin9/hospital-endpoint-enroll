package importer

import (
	"context"
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newImporterStore wires a fresh Store into a per-test temp directory. Tests
// set DB_PATH themselves instead of relying on any ambient configuration.
func newImporterStore(t *testing.T) *storage.Store {
	t.Helper()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "importer.db"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func writeTempCSV(t *testing.T, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return p
}

// encodeGBKForTest reverses the generated table so a test can build a real
// GBK-encoded fixture without depending on golang.org/x/text.
func encodeGBKForTest(t *testing.T, s string) []byte {
	t.Helper()
	rev := make(map[rune]uint16, len(gbkKeys))
	for i, key := range gbkKeys {
		rev[gbkVals[i]] = key
	}
	var out []byte
	for _, r := range s {
		if r < 0x80 {
			out = append(out, byte(r))
			continue
		}
		key, ok := rev[r]
		if !ok {
			t.Fatalf("rune %q is outside the minimal GB2312 test table", r)
		}
		out = append(out, byte(key>>8), byte(key))
	}
	return out
}

func TestReadCSVUTF8WithAliases(t *testing.T) {
	data := "序号,Serial No,资产编号,类别,Bastion-Account,备注\n" +
		"1,SN-ALIAS-1,ZC-ALIAS-1,self_service,ops-alias-1,ok\n"
	p := writeTempCSV(t, "alias.csv", []byte(data))

	table, err := ReadCSV(p)
	if err != nil {
		t.Fatalf("ReadCSV: %v", err)
	}
	if table.Encoding != EncodingUTF8 {
		t.Fatalf("encoding = %q, want utf-8", table.Encoding)
	}
	if len(table.Rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(table.Rows))
	}
	valid, skipped := Validate(table)
	if len(skipped) != 0 || len(valid) != 1 {
		t.Fatalf("valid=%d skipped=%d (details: %+v)", len(valid), len(skipped), skipped)
	}
	if valid[0].SerialNo != "SN-ALIAS-1" || valid[0].AssetNo != "ZC-ALIAS-1" ||
		valid[0].EndpointClass != "self_service" || valid[0].BastionAccount != "ops-alias-1" {
		t.Fatalf("alias resolution produced wrong record: %+v", valid[0])
	}
}

func TestReadCSVGBK(t *testing.T) {
	text := "设备序列号,资产编号,类别,堡垒机账号\n" +
		"SN-GBK-0001,ZC-GBK-0001,自助终端,ops-gbk-0001\n"
	p := writeTempCSV(t, "gbk.csv", encodeGBKForTest(t, text))

	table, err := ReadCSV(p)
	if err != nil {
		t.Fatalf("ReadCSV GBK: %v", err)
	}
	if table.Encoding != EncodingGBK {
		t.Fatalf("encoding = %q, want gbk", table.Encoding)
	}
	if !strings.Contains(strings.Join(table.Header, ","), "设备序列号") {
		t.Fatalf("GBK header not decoded: %q", table.Header)
	}
	valid, skipped := Validate(table)
	if len(skipped) != 0 || len(valid) != 1 {
		t.Fatalf("valid=%d skipped=%d (details: %+v)", len(valid), len(skipped), skipped)
	}
	if valid[0].EndpointClass != "self_service" {
		t.Fatalf("Chinese class alias not normalised: got %q", valid[0].EndpointClass)
	}
}

func TestValidateDirtyRows(t *testing.T) {
	data := "serial_no,asset_no,endpoint_class,bastion_account\n" +
		"SN-OK,ZC-OK,self_service,ops-ok\n" + // line 2: valid
		",ZC-MISSING,iot,ops-missing\n" + // line 3: missing serial
		"SN-BAD,ZC-BAD,super_device,ops-bad\n" + // line 4: invalid class
		"SN-LONG," + strings.Repeat("Z", 70) + ",print,ops-long\n" + // line 5: too long
		",,, \n" // line 6: empty row
	p := writeTempCSV(t, "dirty.csv", []byte(data))

	table, err := ReadCSV(p)
	if err != nil {
		t.Fatalf("ReadCSV: %v", err)
	}
	valid, skipped := Validate(table)
	if len(valid) != 1 {
		t.Fatalf("valid = %d, want 1", len(valid))
	}
	got := make(map[int]string, len(skipped))
	for _, s := range skipped {
		got[s.Line] = s.Reason
	}
	for line, want := range map[int]string{
		3: ReasonMissingSerialNo,
		4: ReasonInvalidClass,
		5: ReasonTooLong,
		6: ReasonEmptyRow,
	} {
		if got[line] != want {
			t.Errorf("line %d reason = %q, want %q", line, got[line], want)
		}
	}
}

// TestEndpointIDMatchesPipelineGolden pins the local fingerprint to the value
// produced by pipeline.EndpointIdFromFingerprint in the pipeline's own tests.
// Importing that package here would drag offline-unavailable modules into the
// build, so this golden value is the parity check.
func TestEndpointIDMatchesPipelineGolden(t *testing.T) {
	got := EndpointIDFromFingerprint("SN-SAMPLE-01", "ZC-SAMPLE-01", "ops-sample")
	want := "bd734ae5385b105e877f3671cd176414e4901a79fb3a653ae99d04cea566f9a8"
	if got != want {
		t.Fatalf("EndpointIDFromFingerprint = %q, want %q", got, want)
	}
	if HashAccountPrefix("ops-sample") == "ops-sample" {
		t.Fatal("bastion account plaintext must not be stored in the registry")
	}
}

func TestImportCSVIdempotentAndReport(t *testing.T) {
	store := newImporterStore(t)
	ctx := context.Background()
	data := "serial_no,asset_no,endpoint_class,bastion_account\n" +
		"SN-IMP-1,ZC-IMP-1,self_service,ops-imp-1\n" +
		"SN-IMP-2,ZC-IMP-2,checkup,ops-imp-2\n" +
		"SN-IMP-3,ZC-IMP-3,iot,ops-imp-3\n" +
		",ZC-DIRTY,iot,ops-dirty\n"
	p := writeTempCSV(t, "ledger.csv", []byte(data))

	table, err := ReadCSV(p)
	if err != nil {
		t.Fatalf("ReadCSV: %v", err)
	}
	rep, err := Import(ctx, store, []*Table{table}, ImportOptions{})
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if rep.Inserted != 3 || rep.Skipped != 1 || rep.Failed != 0 {
		t.Fatalf("first import: inserted=%d skipped=%d failed=%d", rep.Inserted, rep.Skipped, rep.Failed)
	}
	n, err := store.RegistryCount(ctx)
	if err != nil || n != 3 {
		t.Fatalf("registry count = %d, err = %v; want 3", n, err)
	}
	var events int
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event`).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 3 {
		t.Fatalf("config events = %d, want 3", events)
	}
	// The registry keeps only the hash prefix, never the plaintext account.
	var storedAccount string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT bastion_account FROM endpoint_registry WHERE serial_no = 'SN-IMP-1'`,
	).Scan(&storedAccount); err != nil {
		t.Fatalf("read stored account: %v", err)
	}
	if storedAccount == "ops-imp-1" || len(storedAccount) != 8 {
		t.Fatalf("stored bastion_account = %q, want 8-char hash prefix", storedAccount)
	}

	// Report artifact: line numbers and statuses must match the source.
	reportPath := filepath.Join(t.TempDir(), "report.csv")
	if err := WriteReport(reportPath, rep); err != nil {
		t.Fatalf("WriteReport: %v", err)
	}
	f, err := os.Open(reportPath)
	if err != nil {
		t.Fatalf("open report: %v", err)
	}
	defer f.Close()
	lines, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("parse report: %v", err)
	}
	if len(lines) != 5 { // 1 header + 4 source rows
		t.Fatalf("report lines = %d, want 5", len(lines))
	}
	if lines[1][0] != "2" || lines[1][1] != StatusSuccess ||
		lines[4][0] != "5" || lines[4][1] != StatusSkipped || lines[4][2] != ReasonMissingSerialNo {
		t.Fatalf("unexpected report rows: %q / %q", lines[1], lines[4])
	}

	// Re-reading the same file and importing again must be a no-op.
	table2, err := ReadCSV(p)
	if err != nil {
		t.Fatalf("re-read CSV: %v", err)
	}
	rep2, err := Import(ctx, store, []*Table{table2}, ImportOptions{})
	if err != nil {
		t.Fatalf("second Import: %v", err)
	}
	if rep2.Inserted != 0 || rep2.Skipped != 4 {
		t.Fatalf("second import: inserted=%d skipped=%d, want 0/4", rep2.Inserted, rep2.Skipped)
	}
	n2, _ := store.RegistryCount(ctx)
	if n2 != 3 {
		t.Fatalf("registry count after re-import = %d, want 3", n2)
	}
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event`).Scan(&events); err != nil {
		t.Fatalf("re-count events: %v", err)
	}
	if events != 3 {
		t.Fatalf("config events after re-import = %d, want 3", events)
	}
}
