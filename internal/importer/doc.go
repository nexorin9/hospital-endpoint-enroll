// Package importer reads the hospital asset ledger the information department
// actually has on hand (a CSV / XLSX export from the asset system or the
// general-affairs delivery list), validates it against spec §3's minimum
// fields, and lands one idempotent registry row per valid terminal.
//
// Design decisions that are easy to get wrong
// -------------------------------------------
//
// 1. GBK decoding. The natural choice would be
// golang.org/x/text/encoding/simplifiedchinese, but this build environment has
// no module cache entry for golang.org/x/text and no network access. Adding a
// require to go.mod would break the offline build. Instead gbk.go implements a
// stdlib-only decoder backed by a generated GB2312 (level-1 Hanzi + symbols)
// table — the code points real hospital ledger exports use. Unknown GBK pairs
// decode to U+FFFD rather than silently corrupting neighbouring cells; a truly
// wide GBK character set would need the full GB18030 table, which is out of
// scope here. Detection is per file: valid UTF-8 (including BOM and pure
// ASCII) passes through untouched, everything else is treated as GBK.
//
// 2. XLSX parsing. excelize is not in the module cache either. xlsx.go uses
// archive/zip + encoding/xml to read the Small Set of OOXML parts we need
// (workbook, relationships, sharedStrings, first worksheet). This keeps the
// dependency surface at zero and makes the reader deterministic; the trade-off
// is that charts, formulas' cached values beyond their <v> element, and
// multi-sheet workbooks beyond the first sheet are out of scope.
//
// 3. Identity parity. EndpointIDFromFingerprint is byte-for-byte the same
// algorithm as pipeline.EndpointIdFromFingerprint (NUL-separated sha256 hex).
// It is duplicated locally on purpose: importing internal/pipeline would drag
// semver / jsonschema / cobra into this package's build, and those module zips
// are not available offline. A golden-value test pins the two together.
package importer
