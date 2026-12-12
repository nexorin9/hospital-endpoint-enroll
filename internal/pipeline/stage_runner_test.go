package pipeline

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type stageCodedError struct{ code string }

func (e *stageCodedError) Error() string     { return "coded stage error: " + e.code }
func (e *stageCodedError) ErrorCode() string { return e.code }

func TestRunStageTableDriven(t *testing.T) {
	cases := []struct {
		name       string
		fn         StageFunc
		wantStatus string
		wantCode   string
		wantErr    bool
	}{
		{
			name: "success", fn: func(context.Context) error { return nil },
			wantStatus: StageStatusOK,
		},
		{
			name: "coded failure", fn: func(context.Context) error {
				return &stageCodedError{code: "E_BASTION_TIMEOUT"}
			},
			wantStatus: StageStatusFailed, wantCode: "E_BASTION_TIMEOUT", wantErr: true,
		},
		{
			name: "plain failure gets default code", fn: func(context.Context) error {
				return errors.New("boom")
			},
			wantStatus: StageStatusFailed, wantCode: ErrStageCodeDefault, wantErr: true,
		},
		{
			name: "nil func is a no-op success", fn: nil,
			wantStatus: StageStatusOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newTestStore(t)
			ctx := context.Background()
			r := NewRunner(store).SetManifestDigest("digest-" + tc.name)

			res, err := r.RunStage(ctx, "ep-"+tc.name, "classified", 1, tc.fn)
			if (err != nil) != tc.wantErr {
				t.Fatalf("RunStage error = %v, wantErr=%v", err, tc.wantErr)
			}
			if res.Stage != "classified" || res.Status != tc.wantStatus || res.ErrorCode != tc.wantCode {
				t.Fatalf("StageResult = %+v, want stage=classified status=%s code=%q", res, tc.wantStatus, tc.wantCode)
			}
			if res.LatencyMS < 0 {
				t.Errorf("LatencyMS = %d, want >= 0", res.LatencyMS)
			}

			var status, code, digest string
			var attempt, latency int
			if err := store.DB().QueryRowContext(ctx, `
				SELECT status, COALESCE(error_code,''), COALESCE(manifest_digest,''), attempt, latency_ms
				FROM pipeline_stage_run WHERE endpoint_id = ?`, "ep-"+tc.name).
				Scan(&status, &code, &digest, &attempt, &latency); err != nil {
				t.Fatalf("read stage row: %v", err)
			}
			if status != tc.wantStatus || code != tc.wantCode {
				t.Errorf("row = (status=%s code=%s), want (%s,%s)", status, code, tc.wantStatus, tc.wantCode)
			}
			if digest != "digest-"+tc.name || attempt != 1 || int64(latency) != res.LatencyMS {
				t.Errorf("row = (digest=%s attempt=%d latency=%d), want (%s,1,%d)",
					digest, attempt, latency, "digest-"+tc.name, res.LatencyMS)
			}
		})
	}
}

func TestRunStageWrapsWriteFailure(t *testing.T) {
	store := newTestStore(t)
	_, err := store.DB().ExecContext(context.Background(), `DROP TABLE pipeline_stage_run`)
	if err != nil {
		t.Fatalf("drop table: %v", err)
	}
	r := NewRunner(store)
	_, err = r.RunStage(context.Background(), "ep-1", "classified", 1, func(context.Context) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "record stage run") {
		t.Fatalf("RunStage with missing table error = %v, want wrapped write error", err)
	}
}

func TestShouldSkipUsesStageAndDigest(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	r := NewRunner(store)

	// 第一次：digest v1 成功。
	if _, err := r.SetManifestDigest("v1").RunStage(ctx, "ep-skip", "classified", 1,
		func(context.Context) error { return nil }); err != nil {
		t.Fatalf("seed ok stage: %v", err)
	}
	cases := []struct {
		name   string
		stage  string
		digest string
		want   bool
	}{
		{"same stage and digest", "classified", "v1", true},
		{"digest changed forces full rerun", "classified", "v2", false},
		{"different stage not skipped", "transformed", "v1", false},
		{"different endpoint not skipped", "classified", "v1", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ep := "ep-skip"
			if tc.name == "different endpoint not skipped" {
				ep = "ep-other"
			}
			got, err := r.ShouldSkip(ctx, ep, tc.stage, tc.digest)
			if err != nil {
				t.Fatalf("ShouldSkip: %v", err)
			}
			if got != tc.want {
				t.Errorf("ShouldSkip(%s,%s,%s) = %v, want %v", ep, tc.stage, tc.digest, got, tc.want)
			}
		})
	}

	// failed / skipped 行不构成续跑依据。
	if _, err := r.SetManifestDigest("v3").RunStage(ctx, "ep-skip", "manifest_inferred", 1,
		func(context.Context) error { return errors.New("nope") }); err == nil {
		t.Fatal("expected stage failure")
	}
	if _, err := r.SkipStage(ctx, "ep-skip", "transformed", 1); err != nil {
		t.Fatalf("SkipStage: %v", err)
	}
	for _, stage := range []string{"manifest_inferred", "transformed"} {
		got, err := r.ShouldSkip(ctx, "ep-skip", stage, "v3")
		if err != nil || got {
			t.Errorf("ShouldSkip(%s,v3) = (%v,%v), want (false,nil)", stage, got, err)
		}
	}
}

func TestResumeTokenFromDB(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	r := NewRunner(store)

	if tok, err := r.ResumeTokenFromDB(ctx, "ep-resume"); err != nil || tok != "ep-resume:start" {
		t.Fatalf("initial token = (%q,%v), want (ep-resume:start,nil)", tok, err)
	}
	if _, err := r.RunStage(ctx, "ep-resume", "classified", 1, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("RunStage: %v", err)
	}
	if _, err := r.RunStage(ctx, "ep-resume", "transformed", 2,
		func(context.Context) error { return errors.New("down") }); err == nil {
		t.Fatal("expected failure")
	}
	tok, err := r.ResumeTokenFromDB(ctx, "ep-resume")
	if err != nil {
		t.Fatalf("ResumeTokenFromDB: %v", err)
	}
	want := "ep-resume:transformed:failed:2"
	if tok != want {
		t.Errorf("token = %q, want %q", tok, want)
	}
	if r.ResumeToken("ep-resume") != want {
		t.Errorf("ResumeToken = %q, want %q", r.ResumeToken("ep-resume"), want)
	}
}

func TestRunnerNilStoreReturnsErrors(t *testing.T) {
	r := NewRunner(nil)
	ctx := context.Background()
	if _, err := r.RunStage(ctx, "ep", "classified", 1, nil); err == nil {
		t.Error("RunStage with nil store should fail")
	}
	if _, err := r.ShouldSkip(ctx, "ep", "classified", "v1"); err == nil {
		t.Error("ShouldSkip with nil store should fail")
	}
	if _, err := r.ResumeTokenFromDB(ctx, "ep"); err == nil {
		t.Error("ResumeTokenFromDB with nil store should fail")
	}
	if got := r.ResumeToken("ep"); got != "ep:unknown" {
		t.Errorf("ResumeToken with nil store = %q, want ep:unknown", got)
	}
}
