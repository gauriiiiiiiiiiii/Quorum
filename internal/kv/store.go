package kv

import (
	"hash/fnv"
	"maps"
	"slices"

	"github.com/gauriiiiiiiiiiii/quorum/internal/codec"
)

// session remembers a client's latest write, so that a retry of it returns the
// saved result instead of being applied again.
type session struct {
	seq    uint64
	result Result
}

// Store is the state machine. It is not safe for concurrent use.
type Store struct {
	data     map[string]string
	sessions map[uint64]session

	// ForgetSessions is a planted bug: snapshots leave out the sessions.
	ForgetSessions bool
}

func NewStore() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Get reads a key. Reads do not go through the log.
func (s *Store) Get(key string) Result {
	value, found := s.data[key]
	return Result{OK: found, Found: found, Value: value}
}

// Apply executes a write, at most once per client and sequence number.
func (s *Store) Apply(c Command) Result {
	if c.Client == 0 {
		return s.write(c)
	}
	last := s.sessions[c.Client]
	switch {
	case c.Seq == last.seq:
		return last.result
	case c.Seq < last.seq:
		return Result{Stale: true}
	}
	result := s.write(c)
	s.sessions[c.Client] = session{seq: c.Seq, result: result}
	return result
}

func (s *Store) write(c Command) Result {
	current, found := s.data[c.Key]
	switch c.Op {
	case Put:
		s.data[c.Key] = c.Value
		return Result{OK: true}
	case Delete:
		delete(s.data, c.Key)
		return Result{OK: found}
	case CAS:
		matches := found == (c.Expect != nil) && (!found || current == *c.Expect)
		if !matches {
			return Result{Found: found, Value: current}
		}
		s.data[c.Key] = c.Value
		return Result{OK: true}
	}
	return Result{}
}

// Snapshot encodes the whole store. The sessions are part of it: without them,
// a node restored from a snapshot would apply a retried command a second time.
func (s *Store) Snapshot() []byte { return s.encode(!s.ForgetSessions) }

// Hash is a fingerprint of the store, sessions included.
func (s *Store) Hash() uint64 {
	h := fnv.New64a()
	h.Write(s.encode(true))
	return h.Sum64()
}

// encode writes keys in sorted order, so that equal stores give equal bytes.
func (s *Store) encode(withSessions bool) []byte {
	b := codec.AppendUint(nil, uint64(len(s.data)))
	for _, key := range slices.Sorted(maps.Keys(s.data)) {
		b = codec.AppendString(b, key)
		b = codec.AppendString(b, s.data[key])
	}
	if !withSessions {
		return codec.AppendUint(b, 0)
	}
	b = codec.AppendUint(b, uint64(len(s.sessions)))
	for _, client := range slices.Sorted(maps.Keys(s.sessions)) {
		sess := s.sessions[client]
		b = codec.AppendUint(b, client)
		b = codec.AppendUint(b, sess.seq)
		b = codec.AppendBool(b, sess.result.OK)
		b = codec.AppendBool(b, sess.result.Found)
		b = codec.AppendString(b, sess.result.Value)
	}
	return b
}

// Restore replaces the contents with a snapshot.
func (s *Store) Restore(snapshot []byte) error {
	r := codec.NewReader(snapshot)
	fresh := NewStore()
	for n := r.Uint(); n > 0 && !r.Failed(); n-- {
		key := r.String()
		fresh.data[key] = r.String()
	}
	for n := r.Uint(); n > 0 && !r.Failed(); n-- {
		client := r.Uint()
		fresh.sessions[client] = session{
			seq:    r.Uint(),
			result: Result{OK: r.Bool(), Found: r.Bool(), Value: r.String()},
		}
	}
	if err := r.Finish(); err != nil {
		return err
	}
	s.data, s.sessions = fresh.data, fresh.sessions
	return nil
}
