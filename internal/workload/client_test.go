package workload

import (
	"testing"

	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
)

func newBusyClient(op kv.Op) *Client {
	c := NewClient(7, 3, 2)
	c.Begin(kv.Command{Op: op, Key: "k", Value: "v"})
	return c
}

func TestRetryKeepsSequenceNumber(t *testing.T) {
	c := newBusyClient(kv.Put)
	node, first := c.Send()
	if node != 2 || first.Command.Seq != 1 || first.Command.Client != 7 {
		t.Fatalf("first attempt %+v to n%d", first, node)
	}
	if !c.TimedOut(first.ID) {
		t.Fatal("the timeout of the current attempt was ignored")
	}
	node, second := c.Send()
	if node != 3 || second.Command != first.Command || second.ID == first.ID {
		t.Errorf("retry %+v to n%d, want the same command, a new ID and the next node", second, node)
	}
	if c.TimedOut(first.ID) {
		t.Error("the timeout of an old attempt counted")
	}
}

func TestReplies(t *testing.T) {
	ok := driver.Reply{Status: driver.OK, Result: kv.Result{OK: true}}

	c := newBusyClient(kv.Put)
	_, first := c.Send()
	c.TimedOut(first.ID)
	_, second := c.Send()

	refusal := driver.Reply{ID: first.ID, Status: driver.NotLeader, Leader: 1}
	if got := c.Receive(refusal); got != Ignore {
		t.Errorf("a refusal of an old attempt gave %v", got)
	}
	refusal.ID = second.ID
	if got := c.Receive(refusal); got != Retry {
		t.Errorf("a refusal gave %v, want Retry", got)
	}
	if node, _ := c.Send(); node != 1 {
		t.Errorf("retried at n%d, want the hinted leader n1", node)
	}
	// The first attempt did reach the leader after all.
	ok.ID = first.ID
	if got := c.Receive(ok); got != Done {
		t.Errorf("a late success gave %v, want Done", got)
	}
	if got := c.Receive(ok); got != Ignore {
		t.Errorf("a duplicate success gave %v, want Ignore", got)
	}
	c.Begin(kv.Command{Op: kv.Put, Key: "k", Value: "w"})
	c.Send()
	if got := c.Receive(ok); got != Ignore {
		t.Errorf("a success for an earlier operation gave %v", got)
	}
}

func TestCASExpectsLastSeenValue(t *testing.T) {
	c := newBusyClient(kv.CAS)
	if c.Command().Expect != nil {
		t.Error("expected a value for a key it never saw")
	}
	finish := func(res kv.Result) {
		_, req := c.Send()
		c.Receive(driver.Reply{ID: req.ID, Status: driver.OK, Result: res})
	}
	finish(kv.Result{Found: true, Value: "other"}) // the swap failed
	c.Begin(kv.Command{Op: kv.CAS, Key: "k", Value: "v2"})
	if e := c.Command().Expect; e == nil || *e != "other" {
		t.Errorf("expect %v, want the value the failed swap reported", e)
	}
	finish(kv.Result{OK: true})
	c.Begin(kv.Command{Op: kv.Delete, Key: "k"})
	finish(kv.Result{OK: true})
	c.Begin(kv.Command{Op: kv.CAS, Key: "k", Value: "v3"})
	if c.Command().Expect != nil {
		t.Error("expected a value after deleting the key")
	}
}
