package std

import (
	"encoding/csv"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

func TestSnmpRecordUpgrade(t *testing.T) {
	header := append([]string{"Unix"}, kcp.DefaultSnmp.Header()...)
	old := strings.Join(header[:len(header)-5], ",") + "\n"
	for _, upgrade := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "stats.csv")
		dest := path
		if upgrade {
			if err := os.WriteFile(path, []byte(old), 0600); err != nil {
				t.Fatal(err)
			}
			dest += ".v2"
		}
		for range 2 {
			if err := writeSnmpRecord(path); err != nil {
				t.Fatal(err)
			}
		}
		data, err := os.ReadFile(dest)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := csv.NewReader(strings.NewReader(string(data))).ReadAll()
		if err != nil || len(rows) != 3 || !slices.Equal(rows[0], header) {
			t.Fatalf("unexpected SNMP CSV after upgrade=%v: %v, %v", upgrade, rows, err)
		}
		if upgrade {
			if got, err := os.ReadFile(path); err != nil || string(got) != old {
				t.Fatalf("old CSV modified: %q, %v", got, err)
			}
			previous := strings.Join(header[:len(header)-3], ",") + "\n"
			if err := os.WriteFile(dest, []byte(previous), 0600); err != nil {
				t.Fatal(err)
			}
			if err := writeSnmpRecord(path); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(dest); err != nil || string(got) != previous {
				t.Fatal("v2 file changed")
			}
			if got, err := os.ReadFile(path + ".v3"); err != nil || !strings.HasPrefix(string(got), strings.Join(header, ",")+"\n") {
				t.Fatal("missing v3 header")
			}
			if err := os.WriteFile(path+".v3", []byte(old), 0600); err != nil {
				t.Fatal(err)
			}
			if err := writeSnmpRecord(path); !errors.Is(err, errSnmpHeader) {
				t.Fatalf("expected incompatible sidecar error, got %v", err)
			}
		}
	}
}

func TestSnmpAppendRecordBoundary(t *testing.T) {
	header := []string{"Unix", "OutPkts"}
	row := []string{"2", "20"}
	for _, tc := range []struct {
		name, existing, separator string
	}{
		{"header only", "Unix,OutPkts", "\n"},
		{"header CRLF", "Unix,OutPkts\r\n", ""},
		{"final row", "Unix,OutPkts\n1,10", "\n"},
		{"final CR", "Unix,OutPkts\n1,10\r", "\n"},
		{"final CRLF", "Unix,OutPkts\r\n1,10\r\n", ""},
		{"final LF", "Unix,OutPkts\n1,10\n", ""},
		{"beyond header scan", "Unix,OutPkts\n" + strings.Repeat("1,10\n", 1000) + "1,10", "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "stats.csv")
			if err := os.WriteFile(path, []byte(tc.existing), 0600); err != nil {
				t.Fatal(err)
			}
			if err := appendSnmpRecord(path, header, row); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.existing+tc.separator+"2,20\n" {
				t.Fatalf("unexpected record boundary: %q", got[max(0, len(got)-32):])
			}
		})
	}
}
