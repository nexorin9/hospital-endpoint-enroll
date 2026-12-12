package importer

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// ReadCSV reads a ledger export as CSV, auto-detecting UTF-8 vs GBK before
// handing the decoded text to encoding/csv.
//
// FieldsPerRecord is disabled on purpose: a dirty export with a stray extra
// comma must become a skipped row with a reason code, not a file-level parse
// error that hides the other 50 perfectly good terminals. LazyQuotes serves
// the same purpose for unescaped quotes in free-text 备注 columns.
func ReadCSV(path string) (*Table, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("importer: read CSV %s: %w", path, err)
	}
	text, enc := decodeText(raw)

	r := csv.NewReader(strings.NewReader(text))
	r.FieldsPerRecord = -1
	r.LazyQuotes = true
	r.TrimLeadingSpace = true

	t := &Table{Format: "csv", Encoding: enc}
	for {
		rec, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("importer: parse CSV %s: %w", path, err)
		}
		line := 0
		if len(rec) > 0 {
			line, _ = r.FieldPos(0)
		}
		if line <= 0 {
			line = len(t.Rows) + 2 // header is line 1; best effort fallback
		}
		if t.Header == nil {
			t.Header = rec
			continue
		}
		t.Rows = append(t.Rows, Row{Line: line, Cells: rec})
	}
	if len(t.Header) == 0 {
		return nil, fmt.Errorf("importer: CSV %s has no header row", path)
	}
	return t, nil
}
