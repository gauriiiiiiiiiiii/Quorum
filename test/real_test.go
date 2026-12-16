package test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/real"
)

func startCluster(t *testing.T, size, snapshotEvery int) *real.Cluster {
	t.Helper()
	c, err := real.StartCluster(size, t.TempDir(), 10*time.Millisecond, snapshotEvery, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func waitForLeader(t *testing.T, c *real.Cluster) int {
	t.Helper()
	for range 1000 {
		if i := c.Leader(); i >= 0 {
			return i
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader after 10 seconds")
	return -1
}

func newClient(id uint32, addrs []string) *real.Client {
	return real.NewClient(id, addrs, &http.Client{}, time.Second)
}

func TestHTTPInterface(t *testing.T) {
	c := startCluster(t, 3, 0)
	leader := waitForLeader(t, c)
	if _, _, err := newClient(1, c.HTTPAddrs).Do(t.Context(), kv.Command{Op: kv.Put, Key: "ready", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	request := func(node int, method, path, body string, headers ...string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, "http://"+c.HTTPAddrs[node]+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i+1 < len(headers); i += 2 {
			req.Header.Set(headers[i], headers[i+1])
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(b))
	}
	for _, tt := range []struct {
		method, path, body string
		headers            []string
		status             int
		want               string
	}{
		{"GET", "/kv/a", "", nil, 404, `{"ok":false}`},
		{"PUT", "/kv/a", "1", nil, 200, `{"ok":true}`},
		{"GET", "/kv/a", "", nil, 200, `{"ok":true,"value":"1"}`},
		{"POST", "/cas/a", `{"expect":"9","value":"2"}`, nil, 200, `{"ok":false,"value":"1"}`},
		{"POST", "/cas/a", `{"expect":"1","value":"2"}`, nil, 200, `{"ok":true}`},
		{"POST", "/cas/b", `{"expect":null,"value":"new"}`, nil, 200, `{"ok":true}`},
		{"PUT", "/kv/with%2Fslash", "", nil, 200, `{"ok":true}`},
		{"GET", "/kv/with%2Fslash", "", nil, 200, `{"ok":true,"value":""}`},
		{"PUT", "/kv/%2E%2E", "dots", nil, 200, `{"ok":true}`},
		{"DELETE", "/kv/a", "", nil, 200, `{"ok":true}`},
		{"DELETE", "/kv/a", "", nil, 200, `{"ok":false}`},
		// A retry of the same numbered write returns the first result.
		{"DELETE", "/kv/b", "", []string{"Quorum-Client", "77", "Quorum-Seq", "1"}, 200, `{"ok":true}`},
		{"DELETE", "/kv/b", "", []string{"Quorum-Client", "77", "Quorum-Seq", "1"}, 200, `{"ok":true}`},
		{"PUT", "/kv/b", "x", []string{"Quorum-Client", "77", "Quorum-Seq", "2"}, 200, `{"ok":true}`},
		{"DELETE", "/kv/b", "", []string{"Quorum-Client", "77", "Quorum-Seq", "1"}, 409, ""},
		{"PUT", "/kv/a", "x", []string{"Quorum-Client", "77"}, 400, ""},
		{"POST", "/cas/a", `not json`, nil, 400, ""},
		// A CAS that says something else than the client meant must not be guessed at.
		{"POST", "/cas/c", `{"expect":null}`, nil, 400, ""},
		{"POST", "/cas/c", `null`, nil, 400, ""},
		{"POST", "/cas/c", `{"expected":"1","value":"2"}`, nil, 400, ""},
		{"POST", "/cas/c", `{"expect":null,"value":"2"} {}`, nil, 400, ""},
		{"POST", "/cas/c", "{\"expect\":null,\"value\":\"\xff\"}", nil, 400, ""},
		{"GET", "/kv/c", "", nil, 404, `{"ok":false}`},
		{"POST", "/cas/c", `{"expect":null,"value":""}`, nil, 200, `{"ok":true}`},
		{"PUT", "/kv/a", "\xff", nil, 400, ""},
		{"PUT", "/kv/a", strings.Repeat("x", 2<<20), nil, 413, ""},
		{"GET", "/healthz", "", nil, 200, `{"status":"ok"}`},
	} {
		status, body := request(leader, tt.method, tt.path, tt.body, tt.headers...)
		if status != tt.status || tt.want != "" && body != tt.want {
			t.Errorf("%s %s: got %d %s, want %d %s", tt.method, tt.path, status, body, tt.status, tt.want)
		}
	}
	// Keys that mean something else in a path must arrive unchanged.
	client := newClient(2, c.HTTPAddrs)
	for _, key := range []string{".", "..", "a/../b", "a//b", "?x=1#y", "%2F", "ключ", " "} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, _, putErr := client.Do(ctx, kv.Command{Op: kv.Put, Key: key, Value: "v" + key})
		_, res, getErr := client.Do(ctx, kv.Command{Op: kv.Get, Key: key})
		cancel()
		if putErr != nil || getErr != nil || res.Value != "v"+key {
			t.Errorf("key %q: put %v, get %+v, %v", key, putErr, res, getErr)
		}
	}
	status, body := request((leader+1)%3, "GET", "/kv/a", "")
	if want := fmt.Sprintf(`"leader":%d`, leader+1); status != 421 || !strings.Contains(body, want) {
		t.Errorf("follower answered %d %s, want 421 with %s", status, body, want)
	}
}

func TestDataSurvivesFullRestart(t *testing.T) {
	c := startCluster(t, 3, 10)
	client := newClient(1, c.HTTPAddrs)
	for i := range 35 { // enough for several snapshots
		if _, _, err := client.Do(t.Context(), kv.Command{Op: kv.Put, Key: fmt.Sprint("k", i), Value: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		c.StopNode(i)
	}
	for i := range 3 {
		if err := c.RestartNode(i); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 35 {
		_, res, err := client.Do(t.Context(), kv.Command{Op: kv.Get, Key: fmt.Sprint("k", i)})
		if err != nil || res.Value != fmt.Sprint(i) {
			t.Fatalf("k%d = %+v, %v", i, res, err)
		}
	}
}

// The real server, with real disks and connections, while nodes are stopped
// and restarted under load. The history must still be linearizable.
func TestRealClusterUnderRestarts(t *testing.T) {
	if testing.Short() {
		t.Skip("takes several seconds")
	}
	c := startCluster(t, 5, 50)
	waitForLeader(t, c)
	history := runWorkload(c.HTTPAddrs, 6*time.Second, 5*time.Second, func() {
		for round := range 5 {
			victims := []int{max(c.Leader(), 0), round % 5} // one or two nodes of five
			for _, v := range victims {
				c.StopNode(v)
			}
			time.Sleep(500 * time.Millisecond)
			for i, v := range victims {
				if i > 0 && v == victims[0] {
					continue
				}
				if err := c.RestartNode(v); err != nil {
					t.Error(err)
				}
			}
			time.Sleep(500 * time.Millisecond)
		}
	})
	checkHistory(t, history)
}

// runWorkload has several clients send random operations for a while, with
// disturb running alongside. Afterwards each client gets some grace to finish
// its last operation.
//
// Half of the clients are loyal: they stay with a leader until it fails them.
// The others are new clients for every operation and start at a random node.
// Without them everybody would wait at a leader that was cut off, nobody would
// write at its successor, and so no read could be noticed to be outdated.
func runWorkload(addrs []string, length, grace time.Duration, disturb func()) []check.Operation {
	const clients, keys = 16, 4
	start := time.Now()
	var lastID atomic.Uint32 // client IDs must be unused, also on an old cluster
	lastID.Store(rand.Uint32N(1 << 31))
	run := lastID.Load()
	ctx, cancel := context.WithTimeout(context.Background(), length+grace)
	defer cancel()

	var mu sync.Mutex
	var history []check.Operation
	var wg sync.WaitGroup
	for n := range clients {
		wg.Go(func() {
			id := lastID.Add(1)
			client := newClient(id, addrs)
			loyal := n%2 == 0
			for i := 0; time.Since(start) < length; i++ {
				if !loyal {
					id = lastID.Add(1)
					client = newClient(id, addrs)
				}
				cmd := kv.Command{
					Op:    []kv.Op{kv.Get, kv.Get, kv.Put, kv.Put, kv.CAS, kv.Delete}[rand.IntN(6)],
					Key:   fmt.Sprintf("run%d-%d", run, rand.IntN(keys)),
					Value: fmt.Sprintf("%d-%d", id, i),
				}
				op := check.Operation{Client: uint64(id), Call: int64(time.Since(start))}
				var err error
				op.Command, op.Result, err = client.Do(ctx, cmd)
				op.Return, op.Done = int64(time.Since(start)), err == nil
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
				if err != nil {
					return
				}
				time.Sleep(time.Duration(rand.IntN(10)) * time.Millisecond)
			}
		})
	}
	disturb()
	wg.Wait()
	return history
}

func checkHistory(t *testing.T, history []check.Operation) {
	t.Helper()
	unanswered := 0
	for _, op := range history {
		if !op.Done {
			unanswered++
		}
	}
	t.Logf("%d operations, %d unanswered", len(history), unanswered)
	if len(history) < 100 {
		t.Errorf("only %d operations: the cluster was hardly available", len(history))
	}
	if unanswered > 0 {
		t.Errorf("%d operations had no answer after the disturbance ended", unanswered)
	}
	if err := check.Linearizable(history); err != nil {
		t.Error(err)
	}
}
