package kv

import (
	"bytes"
	"reflect"
	"testing"
)

func ptr(s string) *string { return &s }

func put(client, seq uint64, key, value string) Command {
	return Command{Client: client, Seq: seq, Op: Put, Key: key, Value: value}
}

func TestCommandRoundTrip(t *testing.T) {
	for _, want := range []Command{
		put(1, 2, "k", "v"),
		{Op: Delete, Key: "k"},
		{Client: 9, Seq: 1, Op: CAS, Key: "k", Value: "b", Expect: ptr("a")},
		{Op: CAS, Key: "k", Value: "b", Expect: ptr("")},
		{Op: CAS, Key: "k", Value: "b"},
	} {
		got, err := DecodeCommand(want.Encode())
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v, %v; want %+v", got, err, want)
		}
	}
	if _, err := DecodeCommand([]byte{1, 2}); err == nil {
		t.Error("a malformed command was accepted")
	}
}

func TestOperations(t *testing.T) {
	s := NewStore()
	steps := []struct {
		cmd  Command
		want Result
	}{
		{Command{Op: Get, Key: "k"}, Result{}},
		{Command{Op: Delete, Key: "k"}, Result{OK: false}},
		{Command{Op: CAS, Key: "k", Expect: ptr("x"), Value: "y"}, Result{OK: false}},
		{Command{Op: CAS, Key: "k", Value: "a"}, Result{OK: true}}, // create if absent
		{Command{Op: CAS, Key: "k", Value: "b"}, Result{OK: false, Found: true, Value: "a"}},
		{Command{Op: CAS, Key: "k", Expect: ptr("a"), Value: "b"}, Result{OK: true}},
		{Command{Op: Get, Key: "k"}, Result{OK: true, Found: true, Value: "b"}},
		{Command{Op: Put, Key: "k", Value: ""}, Result{OK: true}},
		{Command{Op: Get, Key: "k"}, Result{OK: true, Found: true}},
		{Command{Op: Delete, Key: "k"}, Result{OK: true}},
		{Command{Op: Get, Key: "k"}, Result{}},
	}
	for i, step := range steps {
		var got Result
		if step.cmd.Op == Get {
			got = s.Get(step.cmd.Key)
		} else {
			got = s.Apply(step.cmd)
		}
		if got != step.want {
			t.Errorf("step %d, %v: got %+v, want %+v", i, step.cmd, got, step.want)
		}
	}
}

func TestRetryIsAppliedOnce(t *testing.T) {
	s := NewStore()
	cas := Command{Client: 1, Seq: 1, Op: CAS, Key: "k", Value: "a"}
	first := s.Apply(cas)
	s.Apply(put(2, 1, "k", "other"))
	if again := s.Apply(cas); again != first {
		t.Errorf("retry returned %+v, the first try returned %+v", again, first)
	}
	if got := s.Get("k").Value; got != "other" {
		t.Errorf("k = %q: the retry was applied again", got)
	}
	s.Apply(put(1, 2, "k", "next"))
	if res := s.Apply(cas); !res.Stale || s.Get("k").Value != "next" {
		t.Errorf("an older command gave %+v and k = %q", res, s.Get("k").Value)
	}
}

func TestCommandsWithoutClientAreNotDeduplicated(t *testing.T) {
	s := NewStore()
	s.Apply(put(0, 0, "k", "a"))
	s.Apply(put(0, 0, "k", "b"))
	if got := s.Get("k").Value; got != "b" {
		t.Errorf("k = %q, want b", got)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	build := func(order []int) *Store {
		s := NewStore()
		for _, i := range order {
			s.Apply(put(uint64(i), 5, string(rune('a'+i)), "v"))
		}
		return s
	}
	a, b := build([]int{1, 2, 3, 4, 5}), build([]int{5, 3, 1, 2, 4})
	if !bytes.Equal(a.Snapshot(), b.Snapshot()) || a.Hash() != b.Hash() {
		t.Error("equal contents gave different snapshots")
	}
	restored := NewStore()
	if err := restored.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if restored.Hash() != a.Hash() {
		t.Error("the restored store differs")
	}
	if res := restored.Apply(put(3, 5, "d", "again")); res.Stale || restored.Get("d").Value != "v" {
		t.Error("the restored store forgot which commands it applied")
	}
	if err := restored.Restore([]byte{1}); err == nil {
		t.Error("a malformed snapshot was accepted")
	}
}

func TestPlantedBugForgetSessions(t *testing.T) {
	s := NewStore()
	s.ForgetSessions = true
	s.Apply(put(1, 1, "k", "a"))
	restored := NewStore()
	if err := restored.Restore(s.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if restored.Hash() == s.Hash() {
		t.Error("the hash does not notice the missing dedup table")
	}
}
