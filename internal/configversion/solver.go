// Package configversion — solver.go (T21)
//
// requires_v 从「字符串相等」升级为「约束求解」：解析精确版本、^ / ~ 范围、
// >= / < 区间以及空格 / 逗号并列，给出是否满足的判定；解析失败、空串、
// 预发布标识分别给不同的错误码，而不是一律当作「不兼容」。
//
// 本文件不依赖 Masterminds/semver：约束语法是项目自己定义的闭集（见
// ParseConstraint），手写解析器可以让错误码（CONSTRAINT_*）与面板的升级页
// 一一对应，也避免把第三方库的语义悄悄带进来。
//
// Solve 在约束之外还叠加 MIN_CONFIG_VERSION 这个下限，并按一份静态的
// schema 迁移矩阵给出「当前版本 → 目标版本」需要经过的字段迁移提示，
// 供 GET /api/v1/endpoints/{id}/upgrade-hint 直接展示。
package configversion

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// 错误码常量。不同失败原因返回不同码，面板据此展示不同的引导文案：
//   - CONSTRAINT_EMPTY      空串 / 全空白
//   - CONSTRAINT_MALFORMED  语法不合法（版本号缺段、非法字符等）
//   - CONSTRAINT_PRERELEASE 出现 -rc1 之类的预发布标识
//   - VERSION_BELOW_MIN     版本低于 MIN_CONFIG_VERSION 下限
const (
	CONSTRAINT_EMPTY      = "CONSTRAINT_EMPTY"
	CONSTRAINT_MALFORMED  = "CONSTRAINT_MALFORMED"
	CONSTRAINT_PRERELEASE = "CONSTRAINT_PRERELEASE"
	VERSION_BELOW_MIN     = "VERSION_BELOW_MIN"
)

// 可经 errors.Is 判定的哨兵错误。ParseConstraint 用 ConstraintError 包装
// 它们，因此调用方既能 errors.Is(err, ErrConstraintMalformed) 分大类，
// 也能通过 ErrorCode(err) 拿到细粒度错误码。
var (
	ErrConstraintEmpty      = errors.New("configversion: constraint is empty")
	ErrConstraintMalformed  = errors.New("configversion: constraint is malformed")
	ErrConstraintPrerelease = errors.New("configversion: prerelease identifier is not allowed in a constraint")
	ErrVersionBelowMin      = errors.New("configversion: version is below MIN_CONFIG_VERSION")
)

// ConstraintError 携带错误码与用户输入，便于升级页显示「你填的约束是哪一段错了」。
type ConstraintError struct {
	Code  string // CONSTRAINT_EMPTY / CONSTRAINT_MALFORMED / CONSTRAINT_PRERELEASE / VERSION_BELOW_MIN
	Input string // 触发错误的原始字符串
	Msg   string // 人类可读的细节
	Err   error  // 底层哨兵，供 errors.Is 使用
}

func (e *ConstraintError) Error() string {
	if e.Msg == "" {
		return fmt.Sprintf("configversion: %s: %q", e.Code, e.Input)
	}
	return fmt.Sprintf("configversion: %s: %q: %s", e.Code, e.Input, e.Msg)
}

func (e *ConstraintError) Unwrap() error { return e.Err }

// ErrorCode 返回 err 携带的约束错误码；非 ConstraintError 返回空串。
func ErrorCode(err error) string {
	var ce *ConstraintError
	if errors.As(err, &ce) && ce != nil {
		return ce.Code
	}
	return ""
}

// semver 是解析后的三段版本号。预发布 / build 元数据在约束里不允许
// （ParseConstraint 会先拒绝），所以这里只需要三个整数。
type semver struct {
	major int
	minor int
	patch int
}

func (v semver) String() string {
	return fmt.Sprintf("%d.%d.%d", v.major, v.minor, v.patch)
}

// compare 做三段数值比较，返回 -1 / 0 / 1。
func compare(a, b semver) int {
	switch {
	case a.major != b.major:
		if a.major < b.major {
			return -1
		}
		return 1
	case a.minor != b.minor:
		if a.minor < b.minor {
			return -1
		}
		return 1
	case a.patch != b.patch:
		if a.patch < b.patch {
			return -1
		}
		return 1
	default:
		return 0
	}
}

// isPrerelease 识别 -rc1 / -rc.1 / -beta 等预发布标识。约束表达式里
// 出现这些标识必须单独报错（ErrConstraintPrerelease），不能混同为
// CONSTRAINT_MALFORMED。
func isPrerelease(s string) bool {
	if idx := strings.IndexByte(s, '-'); idx >= 0 && idx < len(s)-1 {
		return true
	}
	return false
}

// parseSemver 解析 MAJOR.MINOR[.PATCH]（容忍前导 v），patch 缺省为 0。
// 空串、超出 2–3 段、非数字或负数都返回 ok=false。
func parseSemver(s string) (v semver, ok bool) {
	s = strings.TrimSpace(s)
	if s == "" || isPrerelease(s) {
		return semver{}, false
	}
	s = strings.TrimPrefix(s, "v")
	parts := strings.Split(s, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return semver{}, false
	}
	nums := make([]int, 3)
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return semver{}, false
		}
		nums[i] = n
	}
	return semver{major: nums[0], minor: nums[1], patch: nums[2]}, true
}

// comparator 是一条比较子句：精确 / ^ / ~ / >= / > / <= / <。
type comparator struct {
	op string
	v  semver
}

// Constraint 是解析后的约束：Raw 保留原文用于报错与回显，Clauses 是
// AND 连接的比较子句（例如 ">=1.0.0 <2.0.0" 产生两条子句）。
type Constraint struct {
	Raw     string
	Clauses []comparator
}

// LowerBound 返回约束允许的最小版本（精确 / ^ / ~ / >= 取基准版本；
// 只有上界的约束取 0.0.0）。供 Solve 推导迁移目标。
func (c Constraint) LowerBound() semver {
	lowest := semver{}
	for _, cl := range c.Clauses {
		switch cl.op {
		case "=", "^", "~", ">=":
			if lowest == (semver{}) || compare(cl.v, lowest) > 0 {
				lowest = cl.v
			}
		}
	}
	return lowest
}

// splitOpVersion 把单个 token 拆成 (操作符, 版本)。支持操作符与版本
// 连写（^1.2.0）或分开写（^ 1.2.0，由 ParseConstraint 负责拼接）。
func splitOpVersion(tok string) (op, ver string, ok bool) {
	ops := []string{">=", "<=", ">", "<", "^", "~", "="}
	for _, candidate := range ops {
		if strings.HasPrefix(tok, candidate) {
			rest := strings.TrimSpace(strings.TrimPrefix(tok, candidate))
			if rest != "" {
				return candidate, rest, true
			}
			// 操作符单独成一个 token，调用方用下一个 token 作版本。
			return candidate, "", true
		}
	}
	return "", tok, true
}

// ParseConstraint 解析约束表达式。支持的语法：
//
//	精确   1.2.3  或 =1.2.3
//	caret  ^1.2.0  （>=1.2.0 且 <2.0.0；主版本为 0 时收窄到次版本/补丁）
//	tilde  ~1.2.3  （>=1.2.3 且 <1.3.0）
//	区间   >=1.0.0 <2.0.0
//	并列   逗号或空白分隔，全部按 AND 处理
func ParseConstraint(s string) (Constraint, error) {
	raw := s
	s = strings.TrimSpace(s)
	if s == "" {
		return Constraint{}, &ConstraintError{Code: CONSTRAINT_EMPTY, Input: raw, Err: ErrConstraintEmpty}
	}
	if isPrerelease(s) {
		return Constraint{}, &ConstraintError{
			Code: CONSTRAINT_PRERELEASE, Input: raw,
			Msg: "use a released version, e.g. 1.4.0", Err: ErrConstraintPrerelease,
		}
	}

	// 逗号与空白等价；把逗号换成空格再 Fields 即可同时支持
	// ">= 1.0.0, < 2.0.0" 与 ">=1.0.0 <2.0.0"。
	tokens := strings.Fields(strings.ReplaceAll(s, ",", " "))
	c := Constraint{Raw: raw, Clauses: make([]comparator, 0, len(tokens))}
	for i := 0; i < len(tokens); {
		op, ver, ok := splitOpVersion(tokens[i])
		if !ok {
			return Constraint{}, &ConstraintError{Code: CONSTRAINT_MALFORMED, Input: raw, Msg: "unexpected token " + tokens[i], Err: ErrConstraintMalformed}
		}
		if op == "" {
			op = "=" // "1.2.3" 等价于 "=1.2.3"
		}
		i++
		if ver == "" {
			if i >= len(tokens) {
				return Constraint{}, &ConstraintError{Code: CONSTRAINT_MALFORMED, Input: raw, Msg: "operator " + op + " has no version", Err: ErrConstraintMalformed}
			}
			ver = tokens[i]
			i++
		}
		if isPrerelease(ver) {
			return Constraint{}, &ConstraintError{Code: CONSTRAINT_PRERELEASE, Input: raw, Msg: "version " + ver, Err: ErrConstraintPrerelease}
		}
		parsed, ok := parseSemver(ver)
		if !ok {
			return Constraint{}, &ConstraintError{Code: CONSTRAINT_MALFORMED, Input: raw, Msg: "bad version " + ver, Err: ErrConstraintMalformed}
		}
		c.Clauses = append(c.Clauses, comparator{op: op, v: parsed})
	}
	if len(c.Clauses) == 0 {
		return Constraint{}, &ConstraintError{Code: CONSTRAINT_EMPTY, Input: raw, Err: ErrConstraintEmpty}
	}
	return c, nil
}

// Satisfies 判定 v 是否同时满足所有子句。v 无法解析（含预发布标识）时
// 返回 false——约束的语义是「已发布版本之间的兼容」，非法版本不可通过。
func (c Constraint) Satisfies(v string) bool {
	got, ok := parseSemver(v)
	if !ok {
		return false
	}
	for _, cl := range c.Clauses {
		if !cl.satisfiedBy(got) {
			return false
		}
	}
	return true
}

func (cl comparator) satisfiedBy(v semver) bool {
	cmp := compare(v, cl.v)
	switch cl.op {
	case "=":
		return cmp == 0
	case ">":
		return cmp > 0
	case ">=":
		return cmp >= 0
	case "<":
		return cmp < 0
	case "<=":
		return cmp <= 0
	case "~":
		// ~1.2.3 := >=1.2.3 且 <1.3.0（锁住 major.minor）
		return cmp >= 0 && v.major == cl.v.major && v.minor == cl.v.minor
	case "^":
		// ^1.2.3 := >=1.2.3 且 <2.0.0；
		// ^0.2.3 := >=0.2.3 且 <0.3.0；
		// ^0.0.3 := >=0.0.3 且 <0.0.4。
		if cmp < 0 {
			return false
		}
		switch {
		case cl.v.major > 0:
			return v.major == cl.v.major
		case cl.v.minor > 0:
			return v.major == 0 && v.minor == cl.v.minor
		default:
			return v.major == 0 && v.minor == 0 && v.patch == cl.v.patch
		}
	default:
		return false
	}
}

// Compare 对比两个版本字符串，返回 -1 / 0 / 1；任一无法解析时
// 以「无法解析者更小」处理，保证比较总是有确定结果。供 handler / 面板
// 需要做版本排序时复用，避免各处重复手写数值比较。
func Compare(a, b string) int {
	av, aok := parseSemver(a)
	bv, bok := parseSemver(b)
	if !aok && !bok {
		return 0
	}
	if !aok {
		return -1
	}
	if !bok {
		return 1
	}
	return compare(av, bv)
}

// MigrationHint 描述一段 schema 升级路径需要做的字段迁移。
// AddFields / RenameFields / DropFields 的每一项都是 manifest 里的键路径。
type MigrationHint struct {
	FromVersion  string
	ToVersion    string
	AddFields    []string
	RenameFields []string // 形如 "old_key->new_key"
	DropFields   []string
}

// schemaMigrations 是 T21 要求的「不兼容降级矩阵」：键是 from_version，
// 值是「往上走一步」要做的字段操作。矩阵刻意写成显式列表（而不是
// 从字段名推导），这样面板展示的文案是评审过的、可回滚的。
var schemaMigrations = []MigrationHint{
	{
		FromVersion: "1.0.0", ToVersion: "1.1.0",
		AddFields: []string{"peripherals_whitelist"},
	},
	{
		FromVersion: "1.1.0", ToVersion: "1.2.0",
		AddFields:    []string{"camera_enabled", "outbound_ip_allowlist"},
		RenameFields: []string{"read_card_addr->medical_readcard_addr"},
	},
	{
		FromVersion: "1.2.0", ToVersion: "1.3.0",
		AddFields: []string{"mdm_policy_version"},
	},
	{
		FromVersion: "1.3.0", ToVersion: "1.4.0",
		AddFields:  []string{"insurance_gateway_segment"},
		DropFields: []string{"legacy_read_card_addr"},
	},
}

// majorMigrations 描述跨大版本时（从 key 这个大版本往上）的字段迁移。
// 跨 2 个大版本时按 1→2→3 逐段累加，missingFields 因此非空。
var majorMigrations = map[int]MigrationHint{
	1: {
		AddFields:  []string{"device_cert_fingerprint", "policy_dsl_version"},
		DropFields: []string{"bastion_account_plain"},
	},
	2: {
		AddFields:    []string{"endpoint_attestation", "segment_acl_version"},
		RenameFields: []string{"asset_no->asset_tag"},
	},
}

// genericMinorHint 是矩阵没有显式覆盖的次版本跨度的兜底提示，
// 保证任意 from<to 的路径都能产出至少一条可读提示。
func genericMinorHint(from, to semver) MigrationHint {
	return MigrationHint{
		FromVersion: from.String(),
		ToVersion:   to.String(),
		AddFields:   []string{"config_schema_v" + strconv.Itoa(to.minor)},
	}
}

// BuildMigrationHints 返回 from → to 的逐段迁移提示与累计新增字段。
// 先跨大版本（1→2→3），再在同一大版本内逐次版本推进。
func BuildMigrationHints(from, to semver) ([]MigrationHint, []string) {
	hints := make([]MigrationHint, 0, 4)
	missingSet := make(map[string]struct{})
	addMissing := func(h MigrationHint) {
		for _, f := range h.AddFields {
			missingSet[f] = struct{}{}
		}
	}

	cur := from
	// 大版本跨度：从 major N 升到 N+1。
	for cur.major < to.major {
		next := semver{major: cur.major + 1, minor: 0, patch: 0}
		h := MigrationHint{FromVersion: cur.String(), ToVersion: next.String()}
		if template, ok := majorMigrations[cur.major]; ok {
			h.AddFields = append([]string(nil), template.AddFields...)
			h.RenameFields = append([]string(nil), template.RenameFields...)
			h.DropFields = append([]string(nil), template.DropFields...)
		} else {
			h.AddFields = []string{"schema_v" + strconv.Itoa(next.major)}
		}
		hints = append(hints, h)
		addMissing(h)
		cur = next
	}

	// 同一大版本内的次版本跨度：优先查显式矩阵，否则用兜底提示。
	for cur.major == to.major && cur.minor < to.minor {
		next := semver{major: cur.major, minor: cur.minor + 1, patch: 0}
		h := MigrationHint{FromVersion: cur.String(), ToVersion: next.String()}
		found := false
		for _, row := range schemaMigrations {
			if row.FromVersion == cur.String() {
				h.AddFields = append([]string(nil), row.AddFields...)
				h.RenameFields = append([]string(nil), row.RenameFields...)
				h.DropFields = append([]string(nil), row.DropFields...)
				found = true
				break
			}
		}
		if !found {
			h = genericMinorHint(cur, next)
		}
		hints = append(hints, h)
		addMissing(h)
		cur = next
	}

	missing := make([]string, 0, len(missingSet))
	for f := range missingSet {
		missing = append(missing, f)
	}
	// map 遍历无序，按字段名排序后返回，保证面板展示稳定。
	sortStrings(missing)
	return hints, missing
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// Solve 结合约束、终端当前版本与 MIN_CONFIG_VERSION 下限给出升级建议：
//   - compatible：constraint 被 current 满足，且 current 不低于 min；
//   - missingFields：不兼容时，从 current 走到兼容目标所需新增的字段；
//   - hints：逐段迁移路径（含新增 / 重命名 / 废弃字段）。
//
// MIN_CONFIG_VERSION 为空时视为「无下限」（与 IsBelowVersion / 面板
// isBelow 的语义一致）。constraint 或 current 无法解析时返回
// compatible=false：调用方若需要精确错误码，请直接调用 ParseConstraint。
func Solve(constraint, current string) (compatible bool, missingFields []string, hints []MigrationHint) {
	c, err := ParseConstraint(constraint)
	if err != nil {
		return false, nil, nil
	}
	cur, ok := parseSemver(current)
	if !ok {
		return false, nil, nil
	}

	// 目标版本 = 约束下界与 MIN_CONFIG_VERSION 中较高者；
	// 只有同时满足两者才算兼容。
	target := c.LowerBound()
	belowMin := false
	if min := LoadMinConfigVersion(); min != "" {
		if mv, ok := parseSemver(min); ok {
			if compare(mv, target) > 0 {
				target = mv
			}
			if compare(cur, mv) < 0 {
				// 低于下限属于 VERSION_BELOW_MIN 类问题；需要精确错误码的
				// 调用方用 VersionBelowMin(current, min)，Solve 则以迁移提示
				// 表达同一件事（签名里没有 error 返回位）。
				belowMin = true
			}
		}
	}

	compatible = c.Satisfies(current) && !belowMin
	if compatible {
		return true, nil, nil
	}
	if compare(cur, target) == 0 {
		// cur == target 但仍不兼容，通常意味着约束带上了 ">" 等
		// 严格下界；把目标推进一步以给出可用的迁移提示。
		target = semver{major: target.major, minor: target.minor + 1, patch: 0}
	}
	hints, missingFields = BuildMigrationHints(cur, target)
	return false, missingFields, hints
}

// VersionBelowMin 构造 VERSION_BELOW_MIN 错误，供需要显式错误码的
// 调用点（例如提交前的预检）使用；Solve 为保持签名简洁不返回错误。
func VersionBelowMin(current, min string) error {
	return &ConstraintError{
		Code: VERSION_BELOW_MIN, Input: current,
		Msg: "minimum required " + min, Err: ErrVersionBelowMin,
	}
}
