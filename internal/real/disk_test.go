package real

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestDiskKeepsFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "node")
	d, err := OpenDisk(dir)
	if err != nil {
		t.Fatal(err)
	}
	if d.Read("wal") != nil {
		t.Error("a missing file should read as nil")
	}
	d.Append("wal", []byte("a"))
	d.Append("wal", []byte("b"))
	d.Sync()
	d.Replace("wal", []byte("new"))
	d.Append("wal", []byte("+tail")) // must go to the new file, not the old one
	d.Sync()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// What a crash in the middle of a Replace leaves behind.
	if err := os.WriteFile(filepath.Join(dir, "wal.tmp"), []byte("half"), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err = OpenDisk(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := string(d.Read("wal")); got != "new+tail" {
		t.Errorf("wal = %q, want new+tail", got)
	}
}

func TestDiskIsLocked(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDisk(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDisk(dir); err == nil {
		t.Error("two nodes may not share a directory")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := OpenDisk(dir)
	if err != nil {
		t.Fatalf("after closing: %v", err)
	}
	again.Close()
}

// Several nodes on one machine usually start at once and share a parent
// directory that does not exist yet.
func TestDisksOpenSideBySide(t *testing.T) {
	for range 50 {
		parent := filepath.Join(t.TempDir(), "data")
		var wg sync.WaitGroup
		for id := range 5 {
			wg.Go(func() {
				d, err := OpenDisk(filepath.Join(parent, fmt.Sprint(id)))
				if err != nil {
					t.Error(err)
					return
				}
				d.Close()
			})
		}
		wg.Wait()
	}
}
