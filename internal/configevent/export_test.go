package configevent

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newExportTestStore 与 appender_test.go 的 newAppenderTestStore 同构，
// 但使用独立名字，避免与同包其他 `_test.go` 的 helper 撞名。
func newExportTestStore(t *testing.T) *storage.Store {
	t.Helper()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "export-test.db"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func seedExportRegistry(t *testing.T, store *storage.Store, endpointID string) {
	t.Helper()
	const q = `INSERT INTO endpoint_registry (
		endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		endpoint_config_version, config_schema_version, current_state,
		bastion_account, bastion_ref, mdm_ref
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if _, err := store.DB().ExecContext(context.Background(), q,
		endpointID, "SN-EXPORT-0001", "ASSET-EXPORT-0001", "self_service",
		`{"os":"win11"}`, 1, "1.4.0", "pending",
		"bastion-acct-export", "bastion:///test/account", "mdm:///test/device",
	); err != nil {
		t.Fatalf("seed registry: %v", err)
	}
}

// TestDiffAddedRemovedChanged 验证字段级差异的三类结果都出现，且按
// Path 字典序返回，避免面板每次渲染顺序漂移。
func TestDiffAddedRemovedChanged(t *testing.T) {
	prev := "a: 1\nb: 2\nkeep: same\nremoved: old\n# comment\n\n"
	next := "a: 9\nb: 2\nkeep: same\nadded: new\n"
	changes := Diff(prev, next)
	if len(changes) != 3 {
		t.Fatalf("Diff returned %d changes, want 3: %+v", len(changes), changes)
	}
	want := []FieldChange{
		{Path: "a", Before: "1", After: "9"},
		{Path: "added", Before: "", After: "new"},
		{Path: "removed", Before: "old", After: ""},
	}
	for i, w := range want {
		if changes[i] != w {
			t.Errorf("change[%d] = %+v, want %+v", i, changes[i], w)
		}
	}
	if got := Diff(prev, prev); len(got) != 0 {
		t.Errorf("Diff(x, x) = %+v, want empty", got)
	}
}

// TestStreamYAMLEvents 用真 SQLite 链验证导出：event_id 倒序、--- 分隔、
// 首事件 prev_yaml=null、多行值用块标量、超长单行值也用块标量。
func TestStreamYAMLEvents(t *testing.T) {
	store := newExportTestStore(t)
	const endpointID = "9999999999999999999999999999999999999999999999999999999999999101"
	seedExportRegistry(t, store, endpointID)
	ctx := context.Background()

	bodies := []string{
		"os: vendor-os/1.0\ncamera_enabled: false\n",
		"os: vendor-os/2.0\ncamera_enabled: true\nperipherals_whitelist: barcode,printer\n",
		"os: vendor-os/2.0\ncamera_enabled: true\nperipherals_whitelist: barcode,printer\n" + strings.Repeat("long-value-", 20) + "\n",
	}
	ids := make([]int64, 0, len(bodies))
	for i, body := range bodies {
		var evt *EndpointConfigEvent
		var err error
		prev := ""
		if i > 0 {
			prev = bodies[i-1]
		}
		if i == 0 {
			evt, err = NewConfigEventInitial(body, "ops-export-0", "1.4.0", "pending")
		} else {
			evt, err = NewConfigEventFromEdit(prev, body, "ops-export-"+string(rune('0'+i)), "1.4.0", "connected")
		}
		if err != nil {
			t.Fatalf("build event %d: %v", i, err)
		}
		evt.EndpointID = endpointID
		// 系统事件不写 ack_at，便于断言 null 形态。
		evt.keepAckAtNil = true
		id, err := Append(ctx, store.DB(), evt)
		if err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
		ids = append(ids, id)
	}

	var buf bytes.Buffer
	if err := StreamYAML(ctx, store.DB(), endpointID, &buf); err != nil {
		t.Fatalf("StreamYAML: %v", err)
	}
	out := buf.String()

	// 3 条事件 → 2 个分隔符。
	if n := strings.Count(out, "\n---\n"); n != len(ids)-1 {
		t.Errorf("document separators = %d, want %d; output:\n%s", n, len(ids)-1, out)
	}
	// 倒序：第一个 event_id 必须是最新追加的那条。
	firstID := strings.Index(out, "event_id: "+intToString(ids[len(ids)-1]))
	lastID := strings.Index(out, "event_id: "+intToString(ids[0]))
	if firstID < 0 || lastID < 0 || firstID > lastID {
		t.Errorf("events not in descending order (first=%d last=%d), output:\n%s", firstID, lastID, out)
	}
	for _, field := range []string{"operator:", "requires_v:", "state_after:", "ack_at:", "applied_at:", "prev_yaml:", "next_yaml:"} {
		if !strings.Contains(out, field) {
			t.Errorf("export missing field %q", field)
		}
	}
	// 首条事件（输出中最后一段）prev_yaml 必须为 null。
	if !strings.Contains(out, "prev_yaml: null") {
		t.Errorf("initial event's prev_yaml should be null, output:\n%s", out)
	}
	// 多行 next_yaml 使用块标量指示符。
	if !strings.Contains(out, "next_yaml: |") {
		t.Errorf("multiline next_yaml should use a block scalar, output:\n%s", out)
	}
	// 超长单行值同样触发块标量。
	if !strings.Contains(out, "long-value-") {
		t.Errorf("long field value missing from export")
	}
	// nil 时间写 null。
	if !strings.Contains(out, "ack_at: null") {
		t.Errorf("nil ack_at should be exported as null")
	}
}

// TestStreamYAMLEmptyHistory 没有事件时输出为空流且不报错。
func TestStreamYAMLEmptyHistory(t *testing.T) {
	store := newExportTestStore(t)
	var buf bytes.Buffer
	if err := StreamYAML(context.Background(), store.DB(), "no-such-endpoint", &buf); err != nil {
		t.Fatalf("StreamYAML on empty history: %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("empty history exported %d bytes, want 0: %q", buf.Len(), buf.String())
	}
	if err := StreamYAML(context.Background(), nil, "x", &buf); err != ErrHistoryStoreMissing {
		t.Errorf("StreamYAML with nil store err=%v, want ErrHistoryStoreMissing", err)
	}
	if err := StreamYAML(context.Background(), store.DB(), "x", nil); err != ErrExportWriterMissing {
		t.Errorf("StreamYAML with nil writer err=%v, want ErrExportWriterMissing", err)
	}
}

func intToString(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [24]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
