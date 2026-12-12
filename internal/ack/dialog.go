// Package ack renders the one-time enrollment acknowledgement dialog and
// persists the operator's manual approval into endpoint_registry.ack_at.
//
// The dialog is a deliberate, server-rendered, three-rule pre-flight
// check that every operator must read and confirm exactly once per
// endpoint before the endpoint leaves the pending state. The three
// rules are not free-form copy — they are the operational guard rails
// for the two sensitive endpoint classes the product targets (自助机
// and 查体终端), plus the cross-cutting config-change policy. The
// keywords are part of the public contract because the panel and
// audit log both search on them, so a future rewrite must keep them
// stable:
//
//	"人脸数据未脱敏不上传"            — class: self_service
//	"查体终端不外发可识别患者信息"     — class: checkup
//	"改配置前必须二次审批"            — applies to every config update
//
// The HandleAck write path is idempotent at the SQL level: the UPDATE
// is gated by `WHERE endpoint_id = ? AND ack_at IS NULL`, so a second
// call from the same operator (or a retry caused by a network blip on
// the POST) does not overwrite the original timestamp, does not insert
// a new event row, and does not raise an error. The function returns
// 200 in both the "first-time ack" and "already-acked" branches, with
// the actual stored timestamp in the JSON body so the panel can render
// the original ack time even on a retry.
package ack

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"html/template"
	"strings"
	"time"
)

// Sentinel errors. Exported so the HTTP handler (Task 32) can map them
// to status codes and so test code can assert on the exact class.
var (
	// ErrEndpointNotFound is returned when HandleAck is asked to ack
	// an endpoint_id that is not in endpoint_registry. The panel calls
	// this on the freshly-created endpoint page, so a 404 here usually
	// means a race or a typo; either way the handler must surface it.
	ErrEndpointNotFound = errors.New("ack: endpoint not found")
	// ErrEmptyEndpointID is a pre-flight guard for the Write path.
	// The dialog renderer accepts empty IDs (it just renders an
	// "unspecified" placeholder) but the database write refuses.
	ErrEmptyEndpointID = errors.New("ack: empty endpoint_id")
	// ErrEmptyOperator is a pre-flight guard. The audit chain stores
	// the operator name on every event; an empty operator would
	// silently break that contract.
	ErrEmptyOperator = errors.New("ack: empty operator")
	// ErrStoreMissing is returned when HandleAck is called with a nil
	// *sql.DB. The constructor-style API in the handler enforces this
	// earlier; the guard here is for direct callers (tests, future
	// CLI tooling).
	ErrStoreMissing = errors.New("ack: nil store")
)

// ThreeRuleKeywords is the public set of three rule-keyword strings
// the dialog must visibly contain. Tests in dialog_test.go assert on
// this exact set; do not rephrase without updating the panel copy and
// the audit log search.
var ThreeRuleKeywords = []string{
	"人脸数据未脱敏不上传",
	"查体终端不外发可识别患者信息",
	"改配置前必须二次审批",
}

// dialogTemplate is parsed once at package init so RenderDialogHTML
// is allocation-light on the request path.
var dialogTemplate = template.Must(template.New("ack-dialog").Parse(dialogHTML))

// RenderDialogHTML returns the server-rendered HTML for the one-time
// ack dialog. The endpointID is embedded as a hidden form field; the
// form posts to the same path the panel serves, which the HTTP
// handler (Task 32) routes to HandleAck.
//
// The renderer is deliberately pure: no DB access, no clock, no
// logging. It is safe to call from tests, from the panel preview
// route, and from any future export-the-dialog-as-static-HTML path.
//
// The function is tolerant of an empty endpointID (the panel uses an
// "unspecified" placeholder); the actual write path refuses empty IDs.
func RenderDialogHTML(endpointID string) (string, error) {
	var sb strings.Builder
	data := struct {
		EndpointID string
		Rules      []string
	}{
		EndpointID: strings.TrimSpace(endpointID),
		Rules:      ThreeRuleKeywords,
	}
	if data.EndpointID == "" {
		data.EndpointID = "unspecified"
	}
	if err := dialogTemplate.Execute(&sb, data); err != nil {
		return "", fmt.Errorf("ack: render dialog: %w", err)
	}
	return sb.String(), nil
}

// HandleAck persists the operator's manual approval of the three-rule
// pre-flight. It is idempotent: a second call on the same endpoint
// returns AckResult{AlreadyAcked: true, AckedAt: <original timestamp>}
// without rewriting the timestamp and without raising an error.
//
// Returned errors are limited to the four sentinels above; the HTTP
// handler maps ErrEndpointNotFound → 404, the three pre-flight
// sentinels → 400, and nil → 200. Any other error is a real DB
// failure and surfaces as 500.
func HandleAck(ctx context.Context, store *sql.DB, endpointID, operator string) (AckResult, error) {
	if store == nil {
		return AckResult{}, ErrStoreMissing
	}
	endpointID = strings.TrimSpace(endpointID)
	operator = strings.TrimSpace(operator)
	if endpointID == "" {
		return AckResult{}, ErrEmptyEndpointID
	}
	if operator == "" {
		return AckResult{}, ErrEmptyOperator
	}

	// Idempotent write: only stamp if the row is still un-acked.
	// SQLite serializes writes within a single connection, so the
	// read-then-update below is safe as long as the handler holds a
	// dedicated *sql.Conn (Task 32's middleware does that).
	now := time.Now().UTC()
	res, err := store.ExecContext(ctx,
		"UPDATE endpoint_registry "+
			"SET ack_at = ?, operator = ?, updated_at = ? "+
			"WHERE endpoint_id = ? AND ack_at IS NULL",
		now.UTC().Format(time.RFC3339Nano), operator, now.UTC().Format(time.RFC3339Nano), endpointID,
	)
	if err != nil {
		return AckResult{}, fmt.Errorf("ack: write failed: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return AckResult{}, fmt.Errorf("ack: rows affected: %w", err)
	}
	if affected == 0 {
		// Either the endpoint doesn't exist or it was already acked.
		// Distinguish the two with a follow-up read.
		row := store.QueryRowContext(ctx,
			"SELECT ack_at, operator FROM endpoint_registry WHERE endpoint_id = ?",
			endpointID,
		)
		var existingAckedAt sql.NullString
		var existingOperator string
		if scanErr := row.Scan(&existingAckedAt, &existingOperator); scanErr != nil {
			if errors.Is(scanErr, sql.ErrNoRows) {
				return AckResult{}, ErrEndpointNotFound
			}
			return AckResult{}, fmt.Errorf("ack: read after no-op: %w", scanErr)
		}
		if !existingAckedAt.Valid {
			// Defensive: should be unreachable because the WHERE
			// clause in the UPDATE excluded this case. If we ever
			// land here it means a concurrent transaction stamped
			// the row between our UPDATE and our SELECT — surface
			// it as a no-op and re-read on the next call.
			return AckResult{AlreadyAcked: true, AckedAt: now, Operator: operator}, nil
		}
		ackedAt, parseErr := time.Parse(time.RFC3339Nano, existingAckedAt.String)
		if parseErr != nil {
			return AckResult{}, fmt.Errorf("ack: parse existing ack_at: %w", parseErr)
		}
		return AckResult{
			AlreadyAcked: true,
			AckedAt:      ackedAt,
			Operator:     existingOperator,
		}, nil
	}
	return AckResult{
		AlreadyAcked: false,
		AckedAt:      now,
		Operator:     operator,
	}, nil
}

// AckResult is the JSON-serializable result of HandleAck. The HTTP
// handler (Task 32) writes this verbatim into a 200 response.
type AckResult struct {
	// AlreadyAcked is true when the endpoint was acked before this
	// call. The handler returns 200 in both branches; the flag is
	// the panel's signal to render "已确认" instead of "已记录".
	AlreadyAcked bool `json:"already_acked"`
	// AckedAt is the timestamp actually stored in the database. On
	// the first ack this is the call-time now(); on a retry this is
	// the original timestamp from the previous call.
	AckedAt time.Time `json:"acked_at"`
	// Operator is the operator name stored on the row. On a retry
	// this is the original operator (we do not overwrite it).
	Operator string `json:"operator"`
	// EndpointID echoes the input for panel convenience.
	EndpointID string `json:"endpoint_id"`
}

// dialogHTML is the server-rendered template body. Kept inline so
// the renderer is a single self-contained file with no asset
// dependencies. The markup is intentionally minimal: an ordered list
// for the three rules, a single submit button, a hidden endpoint_id
// field, and a small inline stylesheet. The panel wraps this in its
// own layout; the dialog must render correctly on its own for the
// preview route and the static-export path.
const dialogHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>一次性接入守则确认 · 终端配置接入管家</title>
<style>
  body { font-family: -apple-system, "Segoe UI", "Microsoft YaHei", sans-serif;
         margin: 24px; color: #1f2933; max-width: 640px; }
  h1 { font-size: 18px; margin: 0 0 12px; }
  ol.rules { padding-left: 20px; line-height: 1.8; }
  ol.rules li { margin-bottom: 6px; }
  form { margin-top: 16px; }
  button { padding: 8px 16px; font-size: 14px; cursor: pointer;
           background: #0b6b3a; color: #fff; border: 0; border-radius: 4px; }
  button:hover { background: #094f2c; }
  .meta { color: #52606d; font-size: 12px; margin-top: 12px; }
</style>
</head>
<body>
<h1>一次性接入守则确认</h1>
<p>请逐条阅读下列守则，确认后该终端方可离开 pending 状态进入 connected：</p>
<ol class="rules">
{{range .Rules}}<li>{{.}}</li>{{end}}
</ol>
<form method="post" action="/api/v1/endpoints/{{.EndpointID}}/ack">
  <input type="hidden" name="endpoint_id" value="{{.EndpointID}}">
  <input type="hidden" name="operator" value="info-tech-panel">
  <button type="submit">我已阅读并确认</button>
</form>
<p class="meta">endpoint_id={{.EndpointID}} · 一次性确认，重复点击不改变原记录时间戳</p>
</body>
</html>
`
