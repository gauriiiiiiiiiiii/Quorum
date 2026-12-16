// Package real runs a Quorum node for real: files, gRPC between nodes, and an
// HTTP API for clients. All consensus logic is in the packages that the
// simulator tests. This one only connects them to the outside world, and it is
// the only one with goroutines and clocks.
package real

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/gauriiiiiiiiiiii/quorum/internal/env"
)

// Disk implements env.Disk with files in one directory.
//
// Any write error panics and so stops the process. After a failed fsync the
// kernel may have dropped the data while later calls succeed, so a node that
// carried on could break promises it already made. The other nodes carry on
// without it, and a restart reads back what is really on disk.
type Disk struct {
	dir  string
	lock *os.File
	open map[string]*os.File // files being appended to
}

var _ env.Disk = (*Disk)(nil)

// OpenDisk creates the directory if needed and locks it, so that two processes
// cannot use the same data.
func OpenDisk(dir string) (*Disk, error) {
	if err := makeDir(dir); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := lockFile(lock); err != nil {
		lock.Close()
		return nil, fmt.Errorf("%s is in use by another process: %w", dir, err)
	}
	return &Disk{dir: dir, lock: lock, open: map[string]*os.File{}}, nil
}

// makeDir is os.MkdirAll, but the new directories also survive a power cut.
// Files that were synced are lost all the same if the directory above them
// never learned about theirs.
func makeDir(dir string) error {
	if _, err := os.Stat(dir); err == nil {
		return nil
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		if err := makeDir(parent); err != nil {
			return err
		}
	}
	// Another node on this machine may have just created the same parent.
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return syncDir(parent)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (d *Disk) path(file string) string { return filepath.Join(d.dir, file) }

func (d *Disk) must(err error) {
	if err != nil {
		panic(fmt.Sprintf("disk: cannot continue safely: %v", err))
	}
}

func (d *Disk) Read(file string) []byte {
	b, err := os.ReadFile(d.path(file))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	d.must(err)
	return b
}

func (d *Disk) Append(file string, data []byte) {
	f := d.open[file]
	if f == nil {
		var err error
		f, err = os.OpenFile(d.path(file), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		d.must(err)
		d.open[file] = f
	}
	_, err := f.Write(data)
	d.must(err)
}

// Replace writes a temporary file, syncs it, and renames it over the old one.
// Syncing the directory makes the rename itself durable.
func (d *Disk) Replace(file string, data []byte) {
	if f := d.open[file]; f != nil {
		d.must(f.Close())
		delete(d.open, file)
	}
	tmp := d.path(file + ".tmp")
	f, err := os.Create(tmp)
	d.must(err)
	_, err = f.Write(data)
	d.must(err)
	d.must(f.Sync())
	d.must(f.Close())
	d.must(os.Rename(tmp, d.path(file)))
	d.must(syncDir(d.dir))
}

// Sync blocks until everything appended is on disk.
func (d *Disk) Sync() {
	for _, f := range d.open {
		d.must(f.Sync())
	}
}

// Close releases the directory.
func (d *Disk) Close() error {
	for _, f := range d.open {
		if err := f.Close(); err != nil {
			return err
		}
	}
	return d.lock.Close() // also drops the lock
}
