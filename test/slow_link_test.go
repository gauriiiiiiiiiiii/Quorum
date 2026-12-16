package test

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/real"
)

// A node that was away needs a snapshot that takes far longer to send than an
// election timeout. It must catch up all the same, without deposing the leader.
// On a fast connection, such as localhost, this cannot go wrong.
func TestLargeSnapshotOverSlowLink(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a few seconds")
	}
	const megabytes, perSecond = 8, 8 << 20
	listen := func(addr string) net.Listener {
		t.Helper()
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	var configs [3]real.Config
	var addrs, httpAddrs [3]string
	for i := range configs {
		configs[i].RaftListener, configs[i].HTTPListener = listen("127.0.0.1:0"), listen("127.0.0.1:0")
		addrs[i], httpAddrs[i] = configs[i].RaftListener.Addr().String(), configs[i].HTTPListener.Addr().String()
	}
	slow := slowProxy(t, addrs[2], perSecond)
	for i := range configs {
		peers := map[raft.NodeID]string{1: addrs[0], 2: addrs[1], 3: slow}
		if i == 2 {
			peers[3] = addrs[2]
		}
		c := &configs[i]
		c.ID, c.Peers, c.Dir = raft.NodeID(i+1), peers, filepath.Join(t.TempDir(), "data")
		c.Tick, c.SnapshotEvery, c.KeepEntries = 10*time.Millisecond, 10, 2
		c.Log = slog.New(slog.DiscardHandler)
	}
	start := func(i int) *real.Node {
		t.Helper()
		n, err := real.Start(configs[i])
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.Stop)
		return n
	}

	// Node 3 is down while the others fill up and drop their logs.
	configs[2].RaftListener.Close()
	configs[2].HTTPListener.Close()
	first := start(0)
	start(1)
	client := newClient(1, httpAddrs[:])
	put := func(key, value string) {
		t.Helper()
		if _, _, err := client.Do(t.Context(), kv.Command{Op: kv.Put, Key: key, Value: value}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range megabytes {
		put(fmt.Sprint("large", i), strings.Repeat("x", 1<<20))
	}
	for range 20 {
		put("small", "x")
	}
	before := first.Status()

	configs[2].RaftListener, configs[2].HTTPListener = listen(addrs[2]), listen(httpAddrs[2])
	third := start(2)
	for deadline := time.Now().Add(20 * time.Second); third.Status().Commit < before.Commit; {
		if time.Now().After(deadline) {
			t.Fatalf("node 3 has not caught up: %+v; node 1 went from %+v to %+v", third.Status(), before, first.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Node 3 may start one election before it hears from the leader.
	if after := first.Status(); after.Term > before.Term+2 {
		t.Errorf("the term went from %d to %d meanwhile", before.Term, after.Term)
	}
}

// slowProxy forwards connections to addr, at a limited speed on the way there.
func slowProxy(t *testing.T, addr string, bytesPerSecond int) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	forward := func(in net.Conn) {
		defer in.Close()
		out, err := net.Dial("tcp", addr)
		if err != nil {
			return
		}
		defer out.Close()
		go func() {
			io.Copy(in, out)
			in.Close()
		}()
		buf := make([]byte, bytesPerSecond/100)
		for {
			n, err := in.Read(buf)
			if err != nil {
				return
			}
			time.Sleep(time.Duration(n) * time.Second / time.Duration(bytesPerSecond))
			if _, err := out.Write(buf[:n]); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			go forward(in)
		}
	}()
	return l.Addr().String()
}
