package importer

import (
	"archive/zip"
	"encoding/xml"
	"fmt"
	"path"
	"strconv"
	"strings"
)

// XLSX is an OOXML zip package. We only need four parts: the workbook (to
// locate the first sheet), its relationship file, sharedStrings, and that
// sheet's XML. Everything else (styles, charts, calcChain, printer settings)
// is irrelevant to a flat asset ledger and is ignored. Parsing the four parts
// with archive/zip + encoding/xml keeps this package dependency-free — see
// doc.go for why excelize is not an option in the offline build.
type xlsxRelationships struct {
	Relationship []struct {
		ID     string `xml:"Id,attr"`
		Target string `xml:"Target,attr"`
	} `xml:"Relationship"`
}

type xlsxSheetRef struct {
	Name  string     `xml:"name,attr"`
	Attrs []xml.Attr `xml:",any,attr"`
}

// relID reads r:id without hard-coding the namespace prefix: encoding/xml
// reports the resolved namespace URL, not the literal "r:" from the document.
func (s xlsxSheetRef) relID() string {
	for _, a := range s.Attrs {
		if a.Name.Local == "id" {
			return a.Value
		}
	}
	return ""
}

type xlsxWorkbook struct {
	Sheets struct {
		Sheet []xlsxSheetRef `xml:"sheet"`
	} `xml:"sheets"`
}

type xlsxTextRun struct {
	T string `xml:"t"`
}

type xlsxSI struct {
	T string        `xml:"t"`
	R []xlsxTextRun `xml:"r"`
}

func siText(si xlsxSI) string {
	if si.T != "" {
		return si.T
	}
	var b strings.Builder
	for _, r := range si.R {
		b.WriteString(r.T)
	}
	return b.String()
}

type xlsxSST struct {
	SI []xlsxSI `xml:"si"`
}

type xlsxCell struct {
	Ref    string  `xml:"r,attr"`
	Type   string  `xml:"t,attr"`
	V      string  `xml:"v"`
	Inline *xlsxSI `xml:"is"`
}

type xlsxRow struct {
	R int        `xml:"r,attr"`
	C []xlsxCell `xml:"c"`
}

type xlsxWorksheet struct {
	SheetData struct {
		Row []xlsxRow `xml:"row"`
	} `xml:"sheetData"`
}

// ReadXLSX reads the first worksheet of an XLSX export into the same Table
// shape ReadCSV produces, so validation and import are format-agnostic.
// Cell values are taken from the cached <v> element; formula text and date
// formatting are deliberately not evaluated (a ledger stores identifiers, not
// formulas). Only the first sheet is read — multi-sheet workbooks should be
// exported to a single-sheet ledger before import.
func ReadXLSX(xlsxPath string) (*Table, error) {
	zr, err := zip.OpenReader(xlsxPath)
	if err != nil {
		return nil, fmt.Errorf("importer: open XLSX %s: %w", xlsxPath, err)
	}
	defer zr.Close()

	files := make(map[string]*zip.File, len(zr.File))
	for _, f := range zr.File {
		files[f.Name] = f
	}

	var shared []string
	if _, ok := files["xl/sharedStrings.xml"]; ok {
		var sst xlsxSST
		if err := readZipXML(files, "xl/sharedStrings.xml", &sst); err != nil {
			return nil, err
		}
		for _, si := range sst.SI {
			shared = append(shared, siText(si))
		}
	}

	sheetName := firstSheetPath(files)
	f, ok := files[sheetName]
	if !ok {
		return nil, fmt.Errorf("importer: XLSX %s: worksheet %q not found", xlsxPath, sheetName)
	}
	var ws xlsxWorksheet
	rc, err := f.Open()
	if err != nil {
		return nil, fmt.Errorf("importer: open worksheet %s: %w", sheetName, err)
	}
	decErr := xml.NewDecoder(rc).Decode(&ws)
	_ = rc.Close()
	if decErr != nil {
		return nil, fmt.Errorf("importer: parse worksheet %s: %w", sheetName, decErr)
	}

	t := &Table{Format: "xlsx", Encoding: EncodingXML}
	for i, row := range ws.SheetData.Row {
		line := row.R
		if line <= 0 {
			line = i + 1
		}
		width := 0
		for _, c := range row.C {
			if ci := columnIndex(c.Ref); ci+1 > width {
				width = ci + 1
			}
		}
		if width == 0 {
			width = len(row.C)
		}
		cells := make([]string, width)
		for _, c := range row.C {
			ci := columnIndex(c.Ref)
			if ci < 0 { // cell without a reference: use the next free column
				ci = 0
				for ci < len(cells) && cells[ci] != "" {
					ci++
				}
			}
			if ci >= len(cells) {
				cells = append(cells, make([]string, ci-len(cells)+1)...)
			}
			cells[ci] = cellValue(c, shared)
		}
		if len(t.Header) == 0 {
			t.Header = cells
			continue
		}
		t.Rows = append(t.Rows, Row{Line: line, Cells: cells})
	}
	if len(t.Header) == 0 {
		return nil, fmt.Errorf("importer: XLSX %s has no header row", xlsxPath)
	}
	return t, nil
}

// readZipXML decodes one OOXML part. Callers check existence first when the
// part is optional (sharedStrings.xml is absent for inline-string workbooks).
func readZipXML(files map[string]*zip.File, name string, v any) error {
	f, ok := files[name]
	if !ok {
		return fmt.Errorf("importer: XLSX part %s not found", name)
	}
	rc, err := f.Open()
	if err != nil {
		return fmt.Errorf("importer: open XLSX part %s: %w", name, err)
	}
	defer rc.Close()
	if err := xml.NewDecoder(rc).Decode(v); err != nil {
		return fmt.Errorf("importer: parse XLSX part %s: %w", name, err)
	}
	return nil
}

// firstSheetPath resolves the workbook's first <sheet> through its r:id
// relationship. Falls back to the conventional xl/worksheets/sheet1.xml when
// either part is missing, so minimal hand-built XLSX files still work.
func firstSheetPath(files map[string]*zip.File) string {
	const fallback = "xl/worksheets/sheet1.xml"
	var wb xlsxWorkbook
	if err := readZipXML(files, "xl/workbook.xml", &wb); err != nil || len(wb.Sheets.Sheet) == 0 {
		return fallback
	}
	rid := wb.Sheets.Sheet[0].relID()
	var rels xlsxRelationships
	if err := readZipXML(files, "xl/_rels/workbook.xml.rels", &rels); err != nil {
		return fallback
	}
	for _, rel := range rels.Relationship {
		if rel.ID != rid {
			continue
		}
		target := strings.TrimPrefix(rel.Target, "/")
		if !strings.HasPrefix(target, "xl/") {
			target = path.Join("xl", target)
		}
		target = path.Clean(target)
		if _, ok := files[target]; ok {
			return target
		}
	}
	return fallback
}

// columnIndex converts a cell reference ("A1", "BC12") to a 0-based column
// index. Non-letter prefixes yield -1, which ReadXLSX treats as "next free".
func columnIndex(ref string) int {
	n := 0
	seen := false
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		switch {
		case c >= 'A' && c <= 'Z':
			n = n*26 + int(c-'A') + 1
			seen = true
		case c >= 'a' && c <= 'z':
			n = n*26 + int(c-'a') + 1
			seen = true
		default:
			i = len(ref)
		}
	}
	if !seen {
		return -1
	}
	return n - 1
}

func cellValue(c xlsxCell, shared []string) string {
	switch c.Type {
	case "s": // shared string index
		i, err := strconv.Atoi(strings.TrimSpace(c.V))
		if err == nil && i >= 0 && i < len(shared) {
			return shared[i]
		}
		return ""
	case "inlineStr":
		if c.Inline != nil {
			return siText(*c.Inline)
		}
		return ""
	case "b":
		if c.V == "1" || strings.EqualFold(c.V, "true") {
			return "TRUE"
		}
		return "FALSE"
	default: // "n" (number), "str" (formula result), "e" (error), empty
		return strings.TrimSpace(c.V)
	}
}
