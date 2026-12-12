package pipeline

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestComputeEndpointIDMatchesFingerprintDerivation(t *testing.T) {
	cases := []struct {
		name   string
		serial string
		asset  string
		acct   string
	}{
		{"sample", "SN-SAMPLE-01", "ZC-SAMPLE-01", "ops-sample"},
		{"empty account", "SN-A", "ZC-B", ""},
		{"unicode", "序列号-甲", "资产-乙", "运维-丙"},
		{"all empty", "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ComputeEndpointID(tc.serial, tc.asset, tc.acct)
			want := EndpointIdFromFingerprint(tc.serial, tc.asset, tc.acct)
			if got != want {
				t.Fatalf("ComputeEndpointID(%q,%q,%q) = %q, want %q (EndpointIdFromFingerprint)",
					tc.serial, tc.asset, tc.acct, got, want)
			}
			if len(got) != 64 {
				t.Errorf("endpoint_id length = %d, want 64 hex chars", len(got))
			}
			for _, c := range got {
				if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
					t.Errorf("endpoint_id contains non-lowercase-hex char %q: %s", c, got)
					break
				}
			}
		})
	}
}

func TestComputeEndpointIDUsesNULSeparators(t *testing.T) {
	// ("AB","C","x") and ("A","BC","x") must NOT collide.  Plain string
	// concatenation would make them equal; NUL delimiters keep them apart.
	a := ComputeEndpointID("AB", "C", "x")
	b := ComputeEndpointID("A", "BC", "x")
	if a == b {
		t.Fatalf("NUL separators missing: ambiguous inputs produced identical id %q", a)
	}

	// Direct vector: sha256("ab\x00c\x00x") must equal our output exactly.
	h := sha256.New()
	h.Write([]byte("ab"))
	h.Write([]byte{0})
	h.Write([]byte("c"))
	h.Write([]byte{0})
	h.Write([]byte("x"))
	want := hex.EncodeToString(h.Sum(nil))
	if got := ComputeEndpointID("ab", "c", "x"); got != want {
		t.Fatalf("ComputeEndpointID(ab,c,x) = %q, want %q", got, want)
	}
}

func TestComputeEndpointIDSensitiveToEveryField(t *testing.T) {
	base := ComputeEndpointID("SN-A", "ZC-B", "ops-x")
	cases := []struct {
		name                string
		serial, asset, acct string
	}{
		{"different serial", "SN-A2", "ZC-B", "ops-x"},
		{"different asset", "SN-A", "ZC-B2", "ops-x"},
		{"different account", "SN-A", "ZC-B", "ops-y"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ComputeEndpointID(tc.serial, tc.asset, tc.acct); got == base {
				t.Fatalf("changing %s did not change endpoint_id (%q)", tc.name, got)
			}
		})
	}
}

func TestHashAccountTableDriven(t *testing.T) {
	cases := []struct {
		name    string
		account string
	}{
		{"simple", "ops-alice"},
		{"empty", ""},
		{"unicode", "运维-甲"},
		{"whitespace", "  ops-bob  "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := HashAccount(tc.account)
			if len(got) != 8 {
				t.Fatalf("HashAccount(%q) = %q, want 8 hex chars, got %d", tc.account, got, len(got))
			}
			for _, c := range got {
				if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
					t.Fatalf("HashAccount(%q) = %q contains non-lowercase-hex char %q", tc.account, got, c)
				}
			}
			sum := sha256.Sum256([]byte(tc.account))
			if want := hex.EncodeToString(sum[:])[:8]; got != want {
				t.Fatalf("HashAccount(%q) = %q, want %q", tc.account, got, want)
			}
			if again := HashAccount(tc.account); again != got {
				t.Fatalf("HashAccount not stable: %q then %q", got, again)
			}
		})
	}
}

func TestHashAccountDistinguishesAccounts(t *testing.T) {
	if HashAccount("ops-alice") == HashAccount("ops-alice-2") {
		t.Fatal("different accounts produced the same 8-char digest")
	}
	if HashAccount("ops-alice") == HashAccount(" ops-alice") {
		t.Fatal("leading whitespace must be significant — trust boundaries depend on it")
	}
}
