package configevent

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// TestCheckExpectedTail 覆盖三种情况：空链用 0 命中、非空链尾部命中、
// 陈旧 expected_event_id 返回 ErrForkConflict。
func TestCheckExpectedTail(t *testing.T) {
	store := newExportTestStore(t)
	const endpointID = "9999999999999999999999999999999999999999999999999999999999999201"
	ctx := context.Background()

	// 空链：客户端传 0 表示「我基于空历史提交」。
	if err := CheckExpectedTail(ctx, store.DB(), endpointID, 0); err != nil {
		t.Fatalf("CheckExpectedTail on empty chain: %v", err)
	}
	if err := CheckExpectedTail(ctx, store.DB(), endpointID, 7); !errors.Is(err, ErrForkConflict) {
		t.Fatalf("CheckExpectedTail(empty, 7) err=%v, want ErrForkConflict", err)
	}

	// 写入两条事件后，链尾是第二个 id。
	seedExportRegistry(t, store, endpointID)
	ids := make([]int64, 0, 2)
	prev := ""
	for i := 0; i < 2; i++ {
		body := "revision: " + intToString(int64(i)) + "\n"
		var evt *EndpointConfigEvent
		var err error
		if i == 0 {
			evt, err = NewConfigEventInitial(body, "ops-lock-0", "1.4.0", "pending")
		} else {
			evt, err = NewConfigEventFromEdit(prev, body, "ops-lock-1", "1.4.0", "connected")
		}
		if err != nil {
			t.Fatalf("build event %d: %v", i, err)
		}
		evt.EndpointID = endpointID
		id, err := Append(ctx, store.DB(), evt)
		if err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
		ids = append(ids, id)
		prev = body
	}
	tail := ids[len(ids)-1]
	if err := CheckExpectedTail(ctx, store.DB(), endpointID, tail); err != nil {
		t.Fatalf("CheckExpectedTail(tail=%d): %v", tail, err)
	}

	// 模拟两人同时基于第一条事件改配置：expected 是旧尾部。
	stale := ids[0]
	err := CheckExpectedTail(ctx, store.DB(), endpointID, stale)
	if !errors.Is(err, ErrForkConflict) {
		t.Fatalf("CheckExpectedTail(stale=%d) err=%v, want ErrForkConflict", stale, err)
	}
	if !strings.Contains(err.Error(), "expected_event_id") || !strings.Contains(err.Error(), "tail") {
		t.Errorf("fork conflict error %q lacks expected/tail detail", err.Error())
	}

	// 前置校验。
	if err := CheckExpectedTail(ctx, nil, endpointID, 0); !errors.Is(err, ErrHistoryStoreMissing) {
		t.Errorf("nil store err=%v, want ErrHistoryStoreMissing", err)
	}
	if err := CheckExpectedTail(ctx, store.DB(), "  ", 0); !errors.Is(err, ErrHistoryEndpointIDMissing) {
		t.Errorf("blank endpoint err=%v, want ErrHistoryEndpointIDMissing", err)
	}
}

// TestBuildForkConflict 验证分叉摘要只含摘要与字段名：A/B/PrevDigest
// 是固定长度的 sha256 前缀，DiffFields 反映 theirs 与 mine 的差异字段。
func TestBuildForkConflict(t *testing.T) {
	prev := "camera_enabled: false\n"
	theirs := "camera_enabled: true\nperipherals_whitelist: barcode\n"
	mine := "camera_enabled: true\nperipherals_whitelist: printer\n"

	fc := BuildForkConflict(prev, theirs, mine)
	if len(fc.A) != 12 || len(fc.B) != 12 || len(fc.PrevDigest) != 12 {
		t.Errorf("digests should be 12-hex chars, got A=%q B=%q Prev=%q", fc.A, fc.B, fc.PrevDigest)
	}
	if fc.A == fc.B {
		t.Errorf("A and B digests should differ for different YAMLs: %q", fc.A)
	}
	if len(fc.DiffFields) != 1 || fc.DiffFields[0] != "peripherals_whitelist" {
		t.Errorf("DiffFields=%v, want [peripherals_whitelist]", fc.DiffFields)
	}
	// 相同内容不产生差异字段，摘要一致。
	same := BuildForkConflict(prev, theirs, theirs)
	if same.A != same.B || len(same.DiffFields) != 0 {
		t.Errorf("BuildForkConflict(theirs, theirs) = %+v", same)
	}
}

// TestRequireConfirmToken 验证强制覆盖必须带非空令牌（含纯空白）。
func TestRequireConfirmToken(t *testing.T) {
	if err := RequireConfirmToken(""); !errors.Is(err, ErrConfirmTokenRequired) {
		t.Errorf("RequireConfirmToken(\"\") err=%v, want ErrConfirmTokenRequired", err)
	}
	if err := RequireConfirmToken("   "); !errors.Is(err, ErrConfirmTokenRequired) {
		t.Errorf("RequireConfirmToken(blank) err=%v, want ErrConfirmTokenRequired", err)
	}
	if err := RequireConfirmToken("confirm-abc"); err != nil {
		t.Errorf("RequireConfirmToken(non-empty) = %v, want nil", err)
	}
}
