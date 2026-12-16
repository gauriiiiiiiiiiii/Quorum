package raft

// maxMessageBytes caps the data in one AppendEntries, apart from always
// allowing one entry.
const maxMessageBytes = 1 << 20

// raftLog holds the entries after a base position. Entries up to the base have
// been dropped because a snapshot covers them. Index arithmetic lives here and
// nowhere else.
type raftLog struct {
	base     uint64 // index just before entries[0]
	baseTerm uint64
	entries  []Entry
}

func (l *raftLog) lastIndex() uint64 { return l.base + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return l.baseTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at index, or false if the log does not
// know it. Index 0, before the first entry ever, has term 0.
func (l *raftLog) term(index uint64) (uint64, bool) {
	switch {
	case index == l.base:
		return l.baseTerm, true
	case index < l.base || index > l.lastIndex():
		return 0, false
	}
	return l.entries[index-l.base-1].Term, true
}

// span returns the entries from first to last, inclusive. The result stays
// valid and unchanged whatever happens to the log later.
func (l *raftLog) span(first, last uint64) []Entry {
	if first > last {
		return nil
	}
	from, to := first-l.base-1, last-l.base
	return l.entries[from:to:to]
}

// batch returns entries from first on, limited in count and size.
func (l *raftLog) batch(first uint64, maxEntries int) []Entry {
	last := min(l.lastIndex(), first+uint64(maxEntries)-1)
	entries := l.span(first, last)
	size := 0
	for i, e := range entries {
		size += len(e.Data)
		if i > 0 && size > maxMessageBytes {
			return entries[:i:i]
		}
	}
	return entries
}

func (l *raftLog) append(entries ...Entry) { l.entries = append(l.entries, entries...) }

// truncateFrom drops the entry at index and everything after it. Capping the
// slice makes the next append copy, so entries handed out earlier by span are
// not overwritten.
func (l *raftLog) truncateFrom(index uint64) {
	keep := index - l.base - 1
	l.entries = l.entries[:keep:keep]
}

// compactTo drops entries up to and including index.
func (l *raftLog) compactTo(index uint64) {
	if index <= l.base {
		return
	}
	term, _ := l.term(index)
	rest := append([]Entry(nil), l.entries[index-l.base:]...) // copy, to free the old array
	l.base, l.baseTerm, l.entries = index, term, rest
}

// startOfTerm returns the first index of the run of equal terms ending at index.
func (l *raftLog) startOfTerm(index uint64) uint64 {
	term, _ := l.term(index)
	for index > l.base+1 {
		if prev, _ := l.term(index - 1); prev != term {
			break
		}
		index--
	}
	return index
}
