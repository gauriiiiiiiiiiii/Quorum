package check

import (
	"fmt"
	"math"

	"github.com/anishathalye/porcupine"

	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
)

const (
	// Linearizability means that all operations look as if each happened at a
	// single moment between its call and its return.
	Linearizability = "linearizability"
	// Undecided means that the search ran out of time. It says nothing about
	// the history.
	Undecided = "linearizability-undecided"
)

// searchLimit is in nanoseconds of real time. It only guards against histories
// far larger than the ones we generate.
const searchLimit = 60_000_000_000

// Operation is one client operation, however many attempts it took.
type Operation struct {
	Client  uint64
	Command kv.Command
	Call    int64 // when the client first sent it
	Return  int64 // when it got the answer
	Done    bool  // false if it never got one
	Result  kv.Result
}

// register is the state of one key.
type register struct {
	found bool
	value string
}

type output struct {
	known  bool
	result kv.Result
}

// model is the sequential behaviour of one key.
var model = porcupine.Model{
	Init: func() any { return register{} },
	Step: func(state, in, out any) (bool, any) {
		st, cmd, seen := state.(register), in.(kv.Command), out.(output)
		want, next := expected(st, cmd)
		return !seen.known || seen.result == want, next
	},
	DescribeOperation: func(in, out any) string {
		seen := out.(output)
		if !seen.known {
			return fmt.Sprintf("%v: no answer", in)
		}
		return fmt.Sprintf("%v: %+v", in, seen.result)
	},
}

// expected returns the result and next state of cmd. It is deliberately
// written apart from kv.Store, so that the two check each other.
func expected(st register, cmd kv.Command) (kv.Result, register) {
	switch cmd.Op {
	case kv.Get:
		return kv.Result{OK: st.found, Found: st.found, Value: st.value}, st
	case kv.Put:
		return kv.Result{OK: true}, register{true, cmd.Value}
	case kv.Delete:
		return kv.Result{OK: st.found}, register{}
	case kv.CAS:
		if cmd.Expect == nil && !st.found || cmd.Expect != nil && st.found && st.value == *cmd.Expect {
			return kv.Result{OK: true}, register{true, cmd.Value}
		}
		return kv.Result{Found: st.found, Value: st.value}, st
	}
	return kv.Result{}, st
}

// Linearizable checks a whole history. Keys are independent, so each is
// checked on its own, which keeps the search small.
func Linearizable(history []Operation) error {
	byKey := map[string][]porcupine.Operation{}
	var keys []string // in order of first use
	for _, op := range history {
		if !op.Done && op.Command.Op == kv.Get {
			continue
		}
		p := porcupine.Operation{
			ClientId: int(op.Client), Input: op.Command, Call: op.Call,
			Output: output{op.Done, op.Result}, Return: op.Return,
		}
		if !op.Done {
			// It may take effect at any later time, or never. Returning at the
			// end of time allows both: "never" looks like "after everything".
			p.Return = math.MaxInt64
		}
		key := op.Command.Key
		if byKey[key] == nil {
			keys = append(keys, key)
		}
		byKey[key] = append(byKey[key], p)
	}
	for _, key := range keys {
		switch porcupine.CheckOperationsTimeout(model, byKey[key], searchLimit) {
		case porcupine.Illegal:
			return violation(Linearizability, "no order of the %d operations on key %q explains their results", len(byKey[key]), key)
		case porcupine.Unknown:
			return violation(Undecided, "gave up on the %d operations on key %q", len(byKey[key]), key)
		}
	}
	return nil
}
