package sim

import (
	"strings"
	"testing"
)

func newTestDisk() *disk { return newDisk(newDice(1, "disk", new(Time)), func() {}) }

func TestDiskCrashLosesUnsyncedData(t *testing.T) {
	d := newTestDisk()
	d.Append("wal", []byte("synced"))
	d.syncDone()
	d.Append("wal", []byte("lost"))
	d.Replace("snapshot", nil)
	d.crash(false)
	if got := string(d.Read("wal")); got != "synced" {
		t.Errorf("wal = %q, want only the synced part", got)
	}
}

func TestDiskCrashMayTearTheTail(t *testing.T) {
	seen := map[string]bool{}
	d := newTestDisk()
	for range 200 {
		d.files = map[string][]byte{"wal": []byte("AB")}
		d.Append("wal", []byte("cd"))
		d.Append("wal", []byte("ef"))
		d.crash(true)
		got := string(d.Read("wal"))
		if !strings.HasPrefix("ABcdef", got) || len(got) < 2 {
			t.Fatalf("wal = %q, want a prefix of ABcdef with at least AB", got)
		}
		seen[got] = true
	}
	if len(seen) != 5 {
		t.Errorf("saw %d different outcomes, want all 5: %v", len(seen), seen)
	}
}

// Files are replaced in order, and each one completely or not at all.
func TestDiskReplaceIsAtomicAndOrdered(t *testing.T) {
	seen := map[string]bool{}
	d := newTestDisk()
	for range 200 {
		d.files = map[string][]byte{"wal": []byte("old"), "snapshot": []byte("old")}
		d.Replace("snapshot", []byte("new"))
		d.Replace("wal", []byte("new"))
		d.crash(true)
		seen[string(d.Read("snapshot"))+" "+string(d.Read("wal"))] = true
	}
	if len(seen) != 3 || seen["old new"] {
		t.Errorf("outcomes %v, want old/old, new/old and new/new", seen)
	}
}
