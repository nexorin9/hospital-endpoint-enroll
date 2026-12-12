package importer

import (
	"archive/zip"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeMinimalXLSX builds a small but structurally valid OOXML package by
// hand. It exercises shared strings, inline strings, numeric cells, sparse
// columns and a dirty row — the shapes a real asset-system export can have.
func writeMinimalXLSX(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "ledger.xlsx")
	f, err := os.Create(p)
	if err != nil {
		t.Fatalf("create xlsx: %v", err)
	}
	defer f.Close()
	zw := zip.NewWriter(f)

	files := map[string]string{
		"[Content_Types].xml": `<?xml version="1.0" encoding="UTF-8"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
</Types>`,
		"_rels/.rels": `<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>`,
		"xl/workbook.xml": `<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="资产台账" sheetId="1" r:id="rId1"/></sheets>
</workbook>`,
		"xl/_rels/workbook.xml.rels": `<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>`,
	}

	shared := []string{
		"序列号", "资产编号", "类别", "堡垒机账号", // 0..3
		"SN-XLSX-0001", "self_service", "ops-xlsx-0001", // 4..6
		"SN-XLSX-0002", "ZC-XLSX-0002", "iot", "ops-xlsx-0002", // 7..10
		"SN-XLSX-0003", "ZC-XLSX-0003", "checkup", // 11..13
	}
	var sst strings.Builder
	sst.WriteString(`<?xml version="1.0" encoding="UTF-8"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">`)
	for _, s := range shared {
		fmt.Fprintf(&sst, "<si><t>%s</t></si>", s)
	}
	sst.WriteString(`</sst>`)
	files["xl/sharedStrings.xml"] = sst.String()

	files["xl/worksheets/sheet1.xml"] = `<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c>
      <c r="C1" t="s"><v>2</v></c><c r="D1" t="s"><v>3</v></c>
    </row>
    <row r="2">
      <c r="A2" t="s"><v>4</v></c>
      <c r="B2" t="inlineStr"><is><t>ZC-XLSX-0001</t></is></c>
      <c r="C2" t="s"><v>5</v></c><c r="D2" t="s"><v>6</v></c>
    </row>
    <row r="3">
      <c r="A3" t="s"><v>7</v></c><c r="B3" t="s"><v>8</v></c>
      <c r="C3" t="s"><v>9</v></c><c r="D3" t="s"><v>10</v></c>
      <c r="E3" t="n"><v>123</v></c>
    </row>
    <row r="4">
      <c r="A4" t="s"><v>11</v></c><c r="B4" t="s"><v>12</v></c>
      <c r="C4" t="s"><v>13</v></c>
    </row>
  </sheetData>
</worksheet>`

	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("zip entry %s: %v", name, err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatalf("write zip entry %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return p
}

func TestReadXLSXMinimal(t *testing.T) {
	table, err := ReadXLSX(writeMinimalXLSX(t))
	if err != nil {
		t.Fatalf("ReadXLSX: %v", err)
	}
	if table.Format != "xlsx" || table.Encoding != EncodingXML {
		t.Fatalf("format/encoding = %q/%q", table.Format, table.Encoding)
	}
	if len(table.Header) != 4 || len(table.Rows) != 3 {
		t.Fatalf("header=%d rows=%d, want 4/3", len(table.Header), len(table.Rows))
	}
	if table.Header[0] != "序列号" {
		t.Fatalf("shared-string header not decoded: %q", table.Header)
	}
	row2 := table.Rows[0]
	if row2.Line != 2 || row2.Cells[0] != "SN-XLSX-0001" || row2.Cells[1] != "ZC-XLSX-0001" {
		t.Fatalf("row 2 wrong (inline string?): %+v", row2)
	}
	if row3 := table.Rows[1]; row3.Line != 3 || len(row3.Cells) != 5 || row3.Cells[4] != "123" {
		t.Fatalf("row 3 wrong (numeric/sparse cells?): %+v", row3)
	}

	valid, skipped := Validate(table)
	if len(valid) != 2 || len(skipped) != 1 {
		t.Fatalf("valid=%d skipped=%d (details: %+v)", len(valid), len(skipped), skipped)
	}
	if skipped[0].Reason != ReasonMissingBastion {
		t.Fatalf("dirty row reason = %q, want %q", skipped[0].Reason, ReasonMissingBastion)
	}
}

func TestImportXLSXIdempotent(t *testing.T) {
	store := newImporterStore(t)
	ctx := context.Background()
	table, err := ReadXLSX(writeMinimalXLSX(t))
	if err != nil {
		t.Fatalf("ReadXLSX: %v", err)
	}

	rep, err := Import(ctx, store, []*Table{table}, ImportOptions{})
	if err != nil {
		t.Fatalf("Import XLSX: %v", err)
	}
	if rep.Inserted != 2 || rep.Skipped != 1 {
		t.Fatalf("first XLSX import: inserted=%d skipped=%d", rep.Inserted, rep.Skipped)
	}
	rep2, err := Import(ctx, store, []*Table{table}, ImportOptions{})
	if err != nil {
		t.Fatalf("second Import XLSX: %v", err)
	}
	if rep2.Inserted != 0 || rep2.Skipped != 3 {
		t.Fatalf("second XLSX import: inserted=%d skipped=%d, want 0/3", rep2.Inserted, rep2.Skipped)
	}
	n, err := store.RegistryCount(ctx)
	if err != nil || n != 2 {
		t.Fatalf("registry count = %d, err = %v; want 2", n, err)
	}
	var events int
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event`).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 2 {
		t.Fatalf("config events = %d, want 2", events)
	}
}
