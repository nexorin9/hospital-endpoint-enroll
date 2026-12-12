// Package pipeline implements the 5-段接入流水线 of spec §3.4 — the path an
// information-tech operator takes in panel 触发 A when a new terminal is
// enrolled:
//
//  1. ReadInventory          读终端指纹（serial_no + asset_no → OS/CPU/外设）
//  2. InferEndpointManifest  解析 manifest + 校验 requires_v
//  3. Classify               判定 endpoint_class + 适配策略
//  4. NewEndpointTransform   按策略生成适配后的配置
//  5. WriteEndpointManifest  写注册表行 + 首条 endpoint_config_event
//
// Stage ownership today (task 4 of 40):
//
//	stage 1  implemented — fingerprint.go    → ReadInventory, over InventoryReader
//	stage 2  implemented — manifest.go    → InferEndpointManifest + JSON Schema 校验
//	stage 3  implemented — classify.go    → Classify，外设加权评分 → endpoint_class + 适配策略
//	stage 4  implemented — transform.go   → NewEndpointTransform，生成策略片段与目标引用
//	stage 5  implemented — write.go       → WriteEndpointManifest, over internal/storage
//
// Where each stage's file lives:
//
//	fingerprint.go  stage 1  读指纹
//	manifest.go     stage 2  解析 + 校验（含 jsonschema.go 的 draft 2020-12 子集校验器）
//	classify.go     stage 3  分类规则表与评分
//	transform.go    stage 4  策略片段生成
//	stages.go       （共用契约：段号、哨兵、EndpointManifest / Classification / Transform）
//	enroll.go       （编排五段，不实现任何一段）
//
// ErrStageNotImplemented survives all five stages being real: Enroll still
// matches it with errors.Is to turn "this part did not run" into a deferred
// stage (status ok=false, the stage recorded in DeferredStages, stages_complete
// false) rather than an abort. A stage that runs and fails aborts before
// anything is written. That distinction matters for §4 触发 A: the panel's SSE
// stream shows 接入进行中 because the registration genuinely happened; it does
// not claim a parse that did not happen.
//
// Two behaviours in stages 2–4 are load-bearing and easy to undo by accident:
//
//   - 未知外设与证据冲突都不默认落到 self_service. Both land on ClassUnknown,
//     which stage 4 turns into a manual-review marker with *no* policy fragment
//     at all. Guessing the most permissive class onto an unrecognised device is
//     the wrong direction to guess in.
//   - ClassUnknown never reaches the registry's endpoint_class column. The
//     document records it as classified_class next to the operator's declared
//     endpoint_class, and a disagreement between the two is flagged rather than
//     resolved by this package.
//
// Invariants the package upholds (mirrored by internal/storage):
//
//   - endpoint_id is derived, never user-supplied:
//     sha256(serial_no + NUL + asset_no + NUL + bastion_account), 64 hex chars.
//   - enrollment is idempotent — re-enrolling bumps endpoint_config_version by
//     exactly one and appends one config event; it never makes a second row.
//   - nothing is written before the fingerprint resolves, so a failed stage 1
//     leaves no half-registered endpoint.
//   - the first config event carries prev_yaml = NULL (SQL NULL, not ""), which
//     is what tells the audit chain "this is the initial enrollment".
package pipeline
