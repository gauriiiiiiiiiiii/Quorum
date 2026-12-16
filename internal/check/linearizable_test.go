package check

import (
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
)

func TestLinearizable(t *testing.T) {
	a, b := "a", "b"
	put := func(client uint64, call, ret int64, value string) Operation {
		return Operation{Client: client, Call: call, Return: ret, Done: true,
			Command: kv.Command{Op: kv.Put, Key: "k", Value: value}, Result: kv.Result{OK: true}}
	}
	get := func(client uint64, call, ret int64, value *string) Operation {
		op := Operation{Client: client, Call: call, Return: ret, Done: true, Command: kv.Command{Op: kv.Get, Key: "k"}}
		if value != nil {
			op.Result = kv.Result{OK: true, Found: true, Value: *value}
		}
		return op
	}
	pending := func(op Operation) Operation { op.Done = false; op.Result = kv.Result{}; return op }
	cas := func(client uint64, call, ret int64, expect *string, value string, res kv.Result) Operation {
		return Operation{Client: client, Call: call, Return: ret, Done: true,
			Command: kv.Command{Op: kv.CAS, Key: "k", Expect: expect, Value: value}, Result: res}
	}
	otherKey := get(2, 30, 40, nil)
	otherKey.Command.Key = "other"

	tests := []struct {
		name    string
		history []Operation
		ok      bool
	}{
		{"empty", nil, true},
		{"read sees the write", []Operation{put(1, 0, 10, a), get(2, 20, 30, &a)}, true},
		{"read misses a finished write", []Operation{put(1, 0, 10, a), get(2, 20, 30, nil)}, false},
		{"keys are independent", []Operation{put(1, 0, 10, a), otherKey}, true},
		{"overlapping write may or may not be seen", []Operation{put(1, 0, 50, a), get(2, 10, 20, nil), get(2, 30, 40, &a)}, true},
		{"reads go back in time", []Operation{put(1, 0, 50, a), get(2, 10, 20, &a), get(2, 30, 40, nil)}, false},
		{"unanswered write took effect late", []Operation{pending(put(1, 0, 0, a)), get(2, 10, 20, nil), get(2, 30, 40, &a)}, true},
		{"unanswered write never took effect", []Operation{pending(put(1, 0, 0, a)), get(2, 10, 20, nil)}, true},
		{"unanswered read says nothing", []Operation{put(1, 0, 5, a), pending(get(2, 10, 0, nil))}, true},
		{"swap succeeds", []Operation{put(1, 0, 10, a), cas(2, 20, 30, &a, b, kv.Result{OK: true}), get(1, 40, 50, &b)}, true},
		{"swap reports the wrong outcome", []Operation{put(1, 0, 10, a), cas(2, 20, 30, &b, b, kv.Result{OK: true})}, false},
		{"two creates both win", []Operation{
			cas(1, 0, 10, nil, a, kv.Result{OK: true}), cas(2, 0, 10, nil, b, kv.Result{OK: true})}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Linearizable(tt.history)
			if (err == nil) != tt.ok {
				t.Errorf("got %v, want linearizable = %v", err, tt.ok)
			}
			if err != nil && Name(err) != Linearizability {
				t.Errorf("violation named %q", Name(err))
			}
		})
	}
}
