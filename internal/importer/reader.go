package importer

import (
	"fmt"
	"strings"
)

// Table is the common shape produced by both readers. Row numbers are kept
// per data row so the import report can point an operator at the exact line
// in the original ledger (XLSX uses the spreadsheet row number).
type Table struct {
	Header   []string
	Rows     []Row
	Format   string // "csv" or "xlsx"
	Encoding Encoding
}

// Row is one data row plus its 1-based source line number.
type Row struct {
	Line  int
	Cells []string
}

// Canonical minimum fields from spec §3.1 / task T16. A ledger may carry any
// number of extra columns; they are ignored, not rejected.
const (
	FieldSerialNo       = "serial_no"
	FieldAssetNo        = "asset_no"
	FieldEndpointClass  = "endpoint_class"
	FieldBastionAccount = "bastion_account"
)

// reason codes recorded verbatim in reports/import_report.csv.
const (
	ReasonMissingHeader   = "MISSING_HEADER"
	ReasonMissingSerialNo = "MISSING_SERIAL_NO"
	ReasonMissingAssetNo  = "MISSING_ASSET_NO"
	ReasonMissingClass    = "MISSING_ENDPOINT_CLASS"
	ReasonMissingBastion  = "MISSING_BASTION_ACCOUNT"
	ReasonInvalidClass    = "INVALID_ENDPOINT_CLASS"
	ReasonTooLong         = "FIELD_TOO_LONG"
	ReasonEmptyRow        = "EMPTY_ROW"
	ReasonDuplicateID     = "DUPLICATE_ENDPOINT_ID"
	ReasonDBError         = "DB_ERROR"
	StatusSuccess         = "success"
	StatusSkipped         = "skipped"
	StatusFailed          = "failed"
)

// Field length ceilings. Hospital serial / asset numbers are short in
// practice; an over-long cell is either a pasted blob or a column shift, and
// importing it would put an unsearchable value into the registry.
const (
	MaxSerialNoLen       = 64
	MaxAssetNoLen        = 64
	MaxBastionAccountLen = 64
	MaxClassLen          = 32
	maxRawCellLen        = 4096
)

// columnAliases maps normalised header spellings to canonical field names.
// Keys must already be passed through normaliseHeaderCell. Both the English
// names used by the system and the Chinese labels used by asset systems /
// general-affairs delivery lists are accepted.
var columnAliases = map[string]string{
	"serialno": FieldSerialNo, "serial": FieldSerialNo, "sn": FieldSerialNo,
	"序列号": FieldSerialNo, "设备序列号": FieldSerialNo, "设备编号": FieldSerialNo,
	"终端序列号": FieldSerialNo, "机器序列号": FieldSerialNo,

	"assetno": FieldAssetNo, "asset": FieldAssetNo, "assetnumber": FieldAssetNo,
	"固定资产编号": FieldAssetNo, "资产编号": FieldAssetNo, "资产号": FieldAssetNo,
	"资产编码": FieldAssetNo,

	"endpointclass": FieldEndpointClass, "class": FieldEndpointClass,
	"type": FieldEndpointClass, "terminaltype": FieldEndpointClass,
	"终端类别": FieldEndpointClass, "终端类型": FieldEndpointClass,
	"类别": FieldEndpointClass, "设备类别": FieldEndpointClass,

	"bastionaccount": FieldBastionAccount, "bastion": FieldBastionAccount,
	"bastionuser": FieldBastionAccount, "堡垒机账号": FieldBastionAccount,
	"堡垒机账户": FieldBastionAccount, "堡垒机用户名": FieldBastionAccount,
	"运维账号": FieldBastionAccount,
}

// normaliseHeaderCell strips separators and case so "Serial No", "serial_no",
// "SERIAL-NO" and "序列号" all resolve to the same canonical field.
func normaliseHeaderCell(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '_', '-', ' ', '\t', '\u3000', '/', '\\', '.':
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// ResolveHeader returns canonical-field → column index. Duplicate columns for
// the same field resolve to the first occurrence, which is the one a human
// reading the ledger would treat as authoritative.
func ResolveHeader(header []string) map[string]int {
	out := make(map[string]int, 4)
	for i, h := range header {
		canonical, ok := columnAliases[normaliseHeaderCell(h)]
		if !ok {
			continue
		}
		if _, exists := out[canonical]; !exists {
			out[canonical] = i
		}
	}
	return out
}

// ValidRecord is a row that passed the minimum-field checks. Its class has
// been normalised to one of spec §3.1's four enum values.
type ValidRecord struct {
	Line           int
	SerialNo       string
	AssetNo        string
	EndpointClass  string
	BastionAccount string
	SourceFormat   string
}

// SkippedRecord is a row that must not land in the registry. Reason is one of
// the reason codes above; Detail is operator-facing Chinese explanation.
type SkippedRecord struct {
	Line   int
	Reason string
	Detail string
}

// Validate applies spec §3's minimum-field rules to a whole table. Missing
// columns surface as MISSING_* on every data row, so the report still has one
// line per source row rather than collapsing a header problem into a single
// file-level error.
func Validate(t *Table) (valid []ValidRecord, skipped []SkippedRecord) {
	if t == nil {
		return nil, nil
	}
	idx := ResolveHeader(t.Header)
	cell := func(cells []string, field string) string {
		i, ok := idx[field]
		if !ok || i >= len(cells) {
			return ""
		}
		return strings.TrimSpace(cells[i])
	}

	for _, row := range t.Rows {
		serial := cell(row.Cells, FieldSerialNo)
		asset := cell(row.Cells, FieldAssetNo)
		class := cell(row.Cells, FieldEndpointClass)
		bastion := cell(row.Cells, FieldBastionAccount)

		if serial == "" && asset == "" && class == "" && bastion == "" {
			skipped = append(skipped, SkippedRecord{row.Line, ReasonEmptyRow, "整行为空，已跳过"})
			continue
		}

		issues := make([]string, 0, 4)
		reason := ""
		add := func(code, detail string) {
			if reason == "" {
				reason = code
			}
			issues = append(issues, detail)
		}
		if serial == "" {
			add(ReasonMissingSerialNo, "缺少 serial_no（序列号）")
		}
		if asset == "" {
			add(ReasonMissingAssetNo, "缺少 asset_no（资产编号）")
		}
		if class == "" {
			add(ReasonMissingClass, "缺少 endpoint_class（终端类别）")
		}
		if bastion == "" {
			add(ReasonMissingBastion, "缺少 bastion_account（堡垒机账号）")
		}
		for _, f := range []struct {
			name, val string
			max       int
		}{
			{FieldSerialNo, serial, MaxSerialNoLen},
			{FieldAssetNo, asset, MaxAssetNoLen},
			{FieldBastionAccount, bastion, MaxBastionAccountLen},
			{FieldEndpointClass, class, MaxClassLen},
		} {
			if len(f.val) > f.max || len(f.val) > maxRawCellLen {
				add(ReasonTooLong, fmt.Sprintf("%s 超长（%d 字节，上限 %d）", f.name, len(f.val), f.max))
			}
		}
		normalisedClass, okClass := NormaliseEndpointClass(class)
		if class != "" && !okClass {
			add(ReasonInvalidClass, fmt.Sprintf("endpoint_class=%q 不属于 self_service/checkup/print/iot", class))
		}
		if reason != "" {
			skipped = append(skipped, SkippedRecord{row.Line, reason, strings.Join(issues, "；")})
			continue
		}

		valid = append(valid, ValidRecord{
			Line:           row.Line,
			SerialNo:       serial,
			AssetNo:        asset,
			EndpointClass:  normalisedClass,
			BastionAccount: bastion,
			SourceFormat:   t.Format,
		})
	}
	return valid, skipped
}

// NormaliseEndpointClass accepts the four spec enum values (case-insensitive,
// hyphen/space tolerant) plus the Chinese labels found in ledger exports.
func NormaliseEndpointClass(s string) (string, bool) {
	switch normaliseHeaderCell(s) {
	case "selfservice", "自助", "自助终端", "自助服务终端":
		return "self_service", true
	case "checkup", "查体", "查体终端", "体检", "体检终端":
		return "checkup", true
	case "print", "printer", "打印", "打印终端", "打印机":
		return "print", true
	case "iot", "物联网", "物联网终端", "iot终端":
		return "iot", true
	}
	return "", false
}
