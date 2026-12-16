package wal

import (
	"reflect"
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

func entry(index, term uint64, data string) raft.Entry {
	return raft.Entry{Index: index, Term: term, Data: []byte(data)}
}

func replay(t *testing.T, b []byte) (raft.State, int) {
	t.Helper()
	st, valid, err := Replay(b)
	if err != nil {
		t.Fatal(err)
	}
	return st, valid
}

func TestReplay(t *testing.T) {
	hs := raft.HardState{Term: 3, VotedFor: 2}
	b := AppendHardState(nil, raft.HardState{Term: 1})
	b = AppendEntry(b, entry(1, 1, "a"))
	b = AppendEntry(b, entry(2, 1, "b"))
	b = AppendEntry(b, entry(3, 1, "c"))
	b = AppendHardState(b, hs)
	b = AppendEntry(b, entry(2, 3, "B")) // replaces 2 and drops 3

	st, valid := replay(t, b)
	want := raft.State{HardState: hs, Entries: []raft.Entry{entry(1, 1, "a"), entry(2, 3, "B")}}
	if !reflect.DeepEqual(st, want) || valid != len(b) {
		t.Errorf("got %+v, %d valid bytes\nwant %+v, %d", st, valid, want, len(b))
	}
}

func TestEncodeLogRoundTrip(t *testing.T) {
	want := raft.State{
		HardState: raft.HardState{Term: 4, VotedFor: 1},
		LogBase:   7, LogBaseTerm: 3,
		Entries: []raft.Entry{entry(8, 3, "x"), entry(9, 4, "")},
	}
	want.Entries[1].Data = nil // a no-op stays a no-op
	if st, _ := replay(t, EncodeLog(want)); !reflect.DeepEqual(st, want) {
		t.Errorf("got  %+v\nwant %+v", st, want)
	}
}

// A crash can cut the file anywhere. Every complete record before the cut must
// survive and nothing else may appear.
func TestReplayCutsTornTail(t *testing.T) {
	first := AppendEntry(AppendHardState(nil, raft.HardState{Term: 1}), entry(1, 1, "first"))
	full := AppendEntry(append([]byte(nil), first...), entry(2, 1, "second"))
	for cut := len(first); cut < len(full); cut++ {
		st, valid := replay(t, full[:cut])
		if len(st.Entries) != 1 || valid != len(first) {
			t.Fatalf("cut at %d: %d entries, %d valid bytes, want 1 and %d", cut, len(st.Entries), valid, len(first))
		}
	}
}

func TestReplayStopsAtCorruption(t *testing.T) {
	first := AppendEntry(nil, entry(1, 1, "first"))
	full := AppendEntry(append([]byte(nil), first...), entry(2, 1, "second"))
	for i := len(first); i < len(full); i++ {
		bad := append([]byte(nil), full...)
		bad[i] ^= 0x10
		if st, valid := replay(t, bad); len(st.Entries) != 1 || valid != len(first) {
			t.Fatalf("flipped byte %d: %d entries, %d valid bytes", i, len(st.Entries), valid)
		}
	}
	// Zeros are what a file system may leave after a crash. CRC32 of nothing
	// is 0, so an empty record of zeros must not pass as valid.
	if _, valid := replay(t, append(first, make([]byte, 64)...)); valid != len(first) {
		t.Errorf("zeros were read as records")
	}
}

func TestReplayRejectsGaps(t *testing.T) {
	b := AppendEntry(AppendEntry(nil, entry(1, 1, "a")), entry(3, 1, "c"))
	if _, _, err := Replay(b); err == nil {
		t.Error("a missing entry went unnoticed")
	}
}

type memDisk map[string][]byte

func (d memDisk) Read(file string) []byte          { return d[file] }
func (d memDisk) Append(file string, data []byte)  { d[file] = append(d[file], data...) }
func (d memDisk) Replace(file string, data []byte) { d[file] = data }
func (d memDisk) Sync()                            {}

func TestLoad(t *testing.T) {
	hs := raft.HardState{Term: 5, VotedFor: 1}
	log := func(base, baseTerm uint64, entries ...raft.Entry) raft.State {
		return raft.State{HardState: hs, LogBase: base, LogBaseTerm: baseTerm, Entries: entries}
	}
	snap := raft.Snapshot{Index: 2, Term: 3, Data: []byte("s")}
	tests := []struct {
		name     string
		snapshot *raft.Snapshot
		log      raft.State
		want     raft.State
	}{
		{"no snapshot", nil, log(0, 0, entry(1, 1, "a")), log(0, 0, entry(1, 1, "a"))},
		{"log continues past the snapshot", &snap,
			log(1, 1, entry(2, 3, "b"), entry(3, 3, "c")),
			log(1, 1, entry(2, 3, "b"), entry(3, 3, "c"))},
		// A crash between writing a received snapshot and the new log file.
		{"old log is too short", &snap, log(0, 0, entry(1, 1, "a")), log(2, 3)},
		{"old log conflicts", &snap, log(0, 0, entry(1, 1, "a"), entry(2, 2, "x"), entry(3, 2, "y")), log(2, 3)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			disk := memDisk{LogFile: EncodeLog(tt.log)}
			if tt.snapshot != nil {
				disk[SnapshotFile] = EncodeSnapshot(*tt.snapshot)
				tt.want.Snapshot = *tt.snapshot
			}
			got, err := Load(disk)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got  %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

func TestLoadRejectsDamagedSnapshot(t *testing.T) {
	b := EncodeSnapshot(raft.Snapshot{Index: 2, Term: 3, Data: []byte("state")})
	b[len(b)-1] ^= 1
	if _, err := Load(memDisk{SnapshotFile: b}); err == nil {
		t.Error("a damaged snapshot was accepted")
	}
}

func TestLoadEmptyDisk(t *testing.T) {
	if st, err := Load(memDisk{}); err != nil || !reflect.DeepEqual(st, raft.State{}) {
		t.Errorf("got %+v, %v; want a zero state", st, err)
	}
}
