// Package kv is the replicated state machine: a map of strings plus the table
// that makes client retries safe. Nodes that apply the same commands in the
// same order end up identical.
package kv

import (
	"fmt"

	"github.com/gauriiiiiiiiiiii/quorum/internal/codec"
)

type Op uint8

const (
	Get Op = iota + 1 // never in the log, see raft.Node.ReadIndex
	Put
	Delete
	CAS
)

func (o Op) String() string {
	switch o {
	case Get:
		return "get"
	case Put:
		return "put"
	case Delete:
		return "delete"
	case CAS:
		return "cas"
	}
	return fmt.Sprintf("Op(%d)", uint8(o))
}

// Command is one client operation. A client numbers its writes 1, 2, 3 and
// repeats the same number when it retries. Client 0 opts out of this: its
// retries may be applied twice.
type Command struct {
	Client uint64
	Seq    uint64
	Op     Op
	Key    string
	Value  string  // Put, CAS
	Expect *string // CAS: required current value, or nil for "must not exist"
}

func (c Command) String() string {
	switch c.Op {
	case Put:
		return fmt.Sprintf("put %s=%s", c.Key, c.Value)
	case CAS:
		if c.Expect == nil {
			return fmt.Sprintf("cas %s: absent->%s", c.Key, c.Value)
		}
		return fmt.Sprintf("cas %s: %s->%s", c.Key, *c.Expect, c.Value)
	}
	return fmt.Sprintf("%v %s", c.Op, c.Key)
}

func (c Command) Encode() []byte {
	b := codec.AppendUint(nil, c.Client)
	b = codec.AppendUint(b, c.Seq)
	b = codec.AppendUint(b, uint64(c.Op))
	b = codec.AppendString(b, c.Key)
	b = codec.AppendString(b, c.Value)
	b = codec.AppendBool(b, c.Expect != nil)
	if c.Expect != nil {
		b = codec.AppendString(b, *c.Expect)
	}
	return b
}

func DecodeCommand(b []byte) (Command, error) {
	r := codec.NewReader(b)
	c := Command{Client: r.Uint(), Seq: r.Uint(), Op: Op(r.Uint()), Key: r.String(), Value: r.String()}
	if r.Bool() {
		expect := r.String()
		c.Expect = &expect
	}
	return c, r.Finish()
}

// Result is the answer to a Command.
type Result struct {
	// OK means: Get found the key, Delete removed it, CAS swapped. Put is
	// always OK.
	OK bool
	// Found and Value describe the key for Get and for a CAS that failed.
	Found bool
	Value string
	// Stale means the client has already moved on to a later Seq. The command
	// was not applied by this attempt, and its result is no longer known.
	Stale bool
}

func (r Result) String() string {
	switch {
	case r.Stale:
		return "stale"
	case r.Found:
		return fmt.Sprintf("ok=%v value=%s", r.OK, r.Value)
	}
	return fmt.Sprintf("ok=%v", r.OK)
}
