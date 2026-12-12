package importer

import (
	"sort"
	"strings"
	"unicode/utf8"
)

// Encoding names a decoded input file's original character set.
type Encoding string

const (
	EncodingUTF8 Encoding = "utf-8"
	EncodingGBK  Encoding = "gbk"
	// EncodingXML is used for XLSX: the cell text is already Unicode once the
	// OOXML UTF-8 parts have been parsed by encoding/xml.
	EncodingXML Encoding = "xlsx-utf8"
)

// decodeText strips a UTF-8 BOM when present and decides the file's encoding.
//
// The decision is deliberately simple and per-file: UTF-8-valid bytes are
// UTF-8 (this includes every pure-ASCII CSV, which is a UTF-8 subset);
// otherwise the file is GBK. Per-line sniffing would be more clever but would
// mis-decode a legitimate UTF-8 line that happens to appear in a GBK export,
// and would make the imported bytes depend on row order. Mixed-encoding files
// should be split before import — see examples/asset_ledger_gbk.sample.csv.
func decodeText(raw []byte) (string, Encoding) {
	if len(raw) >= 3 && raw[0] == 0xEF && raw[1] == 0xBB && raw[2] == 0xBF {
		return string(raw[3:]), EncodingUTF8
	}
	if utf8.Valid(raw) {
		return string(raw), EncodingUTF8
	}
	return decodeGBK(raw), EncodingGBK
}

// decodeGBK converts GBK/GB2312 bytes to UTF-8 using the generated level-1
// table in gbk_table.go. ASCII bytes (0x00–0x7F) pass through; 0x80 is the GBK
// euro sign. Unknown double-byte pairs produce U+FFFD for the lead byte and
// re-process the trail byte, so one bad pair cannot swallow the rest of a row.
func decodeGBK(raw []byte) string {
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); {
		c := raw[i]
		if c < 0x80 {
			b.WriteByte(c)
			i++
			continue
		}
		if c == 0x80 {
			b.WriteRune('\u20ac')
			i++
			continue
		}
		if i+1 >= len(raw) {
			b.WriteRune(utf8.RuneError)
			i++
			continue
		}
		key := uint16(c)<<8 | uint16(raw[i+1])
		if r, ok := gbkLookup(key); ok {
			b.WriteRune(r)
			i += 2
			continue
		}
		b.WriteRune(utf8.RuneError)
		i++
	}
	return b.String()
}

// gbkLookup binary-searches the generated, sorted GB2312 table.
func gbkLookup(key uint16) (rune, bool) {
	i := sort.Search(len(gbkKeys), func(i int) bool { return gbkKeys[i] >= key })
	if i < len(gbkKeys) && gbkKeys[i] == key {
		return gbkVals[i], true
	}
	return 0, false
}
