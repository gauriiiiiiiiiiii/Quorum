package sim

import (
	"maps"
	"slices"
)

// disk implements env.Disk in memory. It keeps what is certainly stored apart
// from what was only written, because a crash may lose the latter.
type disk struct {
	files   map[string][]byte // survives a crash
	pending []write           // since the last sync, in order
	dice    *dice
	sync    func() // schedules the call to syncDone
}

type write struct {
	file    string
	data    []byte
	replace bool
}

func newDisk(d *dice, sync func()) *disk {
	return &disk{files: map[string][]byte{}, dice: d, sync: sync}
}

// Read returns stored contents. Nodes read only when they start, at which
// point nothing is pending.
func (d *disk) Read(file string) []byte { return slices.Clone(d.files[file]) }

func (d *disk) Append(file string, data []byte) {
	d.pending = append(d.pending, write{file: file, data: data})
}

func (d *disk) Replace(file string, data []byte) {
	d.pending = append(d.pending, write{file: file, data: data, replace: true})
}

func (d *disk) Sync() { d.sync() }

// syncDone makes all pending writes permanent.
func (d *disk) syncDone() {
	for _, w := range d.pending {
		if w.replace {
			d.files[w.file] = w.data
		} else {
			d.files[w.file] = append(d.files[w.file], w.data...)
		}
	}
	d.pending = nil
}

// crash decides what is left of the pending writes. The node had carried out
// some number of them. A replaced file is then complete, because replacing
// includes its own sync. Appended bytes were still in a cache: they are lost,
// or with torn set, a random part from the front was stored.
func (d *disk) crash(torn bool) {
	r := d.dice.roll()
	cached := map[string][]byte{}
	for _, w := range d.pending[:r.IntN(len(d.pending)+1)] {
		if w.replace {
			d.files[w.file] = w.data
			delete(cached, w.file)
		} else {
			cached[w.file] = append(cached[w.file], w.data...)
		}
	}
	for _, file := range slices.Sorted(maps.Keys(cached)) {
		stored := r.IntN(len(cached[file]) + 1)
		if torn {
			d.files[file] = append(d.files[file], cached[file][:stored]...)
		}
	}
	d.pending = nil
}
