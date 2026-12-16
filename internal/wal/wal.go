// Package wal defines what a node's files contain. It turns Raft state into
// bytes and back, and recovers from files that a crash cut short. It does no
// I/O of its own beyond env.Disk.
//
// Every record is framed as: length (4 bytes), CRC32-C of the payload
// (4 bytes), payload. All integers in the frame are little-endian.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/gauriiiiiiiiiiii/quorum/internal/codec"
	"github.com/gauriiiiiiiiiiii/quorum/internal/env"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

const (
	LogFile      = "wal"
	SnapshotFile = "snapshot"
)

const (
	kindBase uint64 = iota + 1
	kindHardState
	kindEntry
	kindSnapshot
)

const frameHeader = 8

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func appendFrame(b, payload []byte) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(len(payload)))
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(payload, castagnoli))
	return append(b, payload...)
}

// readFrame returns the first record's payload and its total size, or ok=false
// if the record is incomplete or damaged.
func readFrame(b []byte) (payload []byte, size int, ok bool) {
	if len(b) < frameHeader {
		return nil, 0, false
	}
	n := uint64(binary.LittleEndian.Uint32(b))
	// No record is empty. Accepting length 0 would make a run of zero bytes
	// look valid, because the checksum of nothing is 0.
	if n == 0 || n > uint64(len(b)-frameHeader) {
		return nil, 0, false
	}
	size = frameHeader + int(n)
	payload = b[frameHeader:size]
	return payload, size, crc32.Checksum(payload, castagnoli) == binary.LittleEndian.Uint32(b[4:])
}

func AppendHardState(b []byte, hs raft.HardState) []byte {
	p := codec.AppendUint(nil, kindHardState)
	p = codec.AppendUint(p, hs.Term)
	p = codec.AppendUint(p, uint64(hs.VotedFor))
	return appendFrame(b, p)
}

func AppendEntry(b []byte, e raft.Entry) []byte {
	p := codec.AppendUint(nil, kindEntry)
	p = codec.AppendUint(p, e.Index)
	p = codec.AppendUint(p, e.Term)
	p = codec.AppendBytes(p, e.Data)
	return appendFrame(b, p)
}

// EncodeLog returns the contents of a fresh log file holding st. The snapshot
// is not part of it.
func EncodeLog(st raft.State) []byte {
	p := codec.AppendUint(nil, kindBase)
	p = codec.AppendUint(p, st.LogBase)
	p = codec.AppendUint(p, st.LogBaseTerm)
	b := appendFrame(nil, p)
	b = AppendHardState(b, st.HardState)
	for _, e := range st.Entries {
		b = AppendEntry(b, e)
	}
	return b
}

// Replay rebuilds the state from a log file. It stops at the first incomplete
// or damaged record, which is what a crash during a write leaves behind, and
// returns the number of good bytes before it. An error means the good records
// contradict each other, which no crash explains.
func Replay(b []byte) (st raft.State, valid int, err error) {
	for {
		payload, size, ok := readFrame(b[valid:])
		if !ok {
			return st, valid, nil
		}
		if err := apply(&st, payload); err != nil {
			return st, valid, fmt.Errorf("wal: record at byte %d: %w", valid, err)
		}
		valid += size
	}
}

func apply(st *raft.State, payload []byte) error {
	r := codec.NewReader(payload)
	switch kind := r.Uint(); kind {
	case kindBase:
		st.LogBase, st.LogBaseTerm, st.Entries = r.Uint(), r.Uint(), nil
	case kindHardState:
		st.HardState = raft.HardState{Term: r.Uint(), VotedFor: raft.NodeID(r.Uint())}
	case kindEntry:
		e := raft.Entry{Index: r.Uint(), Term: r.Uint()}
		if data := r.Bytes(); len(data) > 0 {
			e.Data = data
		}
		last := st.LogBase + uint64(len(st.Entries))
		if e.Index <= st.LogBase || e.Index > last+1 {
			return fmt.Errorf("entry %d does not fit a log covering %d to %d", e.Index, st.LogBase+1, last)
		}
		st.Entries = append(st.Entries[:e.Index-st.LogBase-1], e)
	default:
		return fmt.Errorf("unknown record kind %d", kind)
	}
	return r.Finish()
}

func EncodeSnapshot(s raft.Snapshot) []byte {
	p := codec.AppendUint(nil, kindSnapshot)
	p = codec.AppendUint(p, s.Index)
	p = codec.AppendUint(p, s.Term)
	p = codec.AppendBytes(p, s.Data)
	return appendFrame(nil, p)
}

func decodeSnapshot(b []byte) (raft.Snapshot, error) {
	payload, size, ok := readFrame(b)
	if !ok || size != len(b) {
		return raft.Snapshot{}, errors.New("wal: damaged snapshot file")
	}
	r := codec.NewReader(payload)
	kind := r.Uint()
	s := raft.Snapshot{Index: r.Uint(), Term: r.Uint(), Data: r.Bytes()}
	if err := r.Finish(); err != nil || kind != kindSnapshot {
		return raft.Snapshot{}, errors.New("wal: malformed snapshot file")
	}
	return s, nil
}

// Load reads a node's state from disk after a start or restart.
func Load(disk env.Disk) (raft.State, error) {
	st, _, err := Replay(disk.Read(LogFile))
	if err != nil {
		return raft.State{}, err
	}
	b := disk.Read(SnapshotFile)
	if b == nil {
		return st, nil
	}
	if st.Snapshot, err = decodeSnapshot(b); err != nil {
		return raft.State{}, err
	}
	if !covers(st, st.Snapshot) {
		// The snapshot came from a leader, and the crash hit before the log
		// file was replaced to match. The old entries are obsolete.
		st.LogBase, st.LogBaseTerm, st.Entries = st.Snapshot.Index, st.Snapshot.Term, nil
	}
	return st, nil
}

// covers reports whether the log contains the snapshot's last entry.
func covers(st raft.State, s raft.Snapshot) bool {
	switch {
	case s.Index == st.LogBase:
		return s.Term == st.LogBaseTerm
	case s.Index < st.LogBase || s.Index > st.LogBase+uint64(len(st.Entries)):
		return false
	}
	return st.Entries[s.Index-st.LogBase-1].Term == s.Term
}
