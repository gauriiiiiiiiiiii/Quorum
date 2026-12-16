//go:build chaos

package test

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const (
	chaosNodes   = 5
	toxiproxyAPI = "http://127.0.0.1:18474"
)

// Five containers with Toxiproxy between them, while links are cut and slowed
// down and containers are killed. The history that the clients see must still
// be linearizable.
//
//	go test -tags chaos -run TestDockerChaos -v ./test
func TestDockerChaos(t *testing.T) {
	// A project name of its own keeps this away from a cluster you care about.
	compose := func(args ...string) {
		t.Helper()
		args = append([]string{"compose", "-p", "quorum-chaos", "-f", "docker-compose.yml", "-f", "docker-compose.chaos.yml"}, args...)
		cmd := exec.Command("docker", args...)
		cmd.Dir = ".."
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}
	compose("down", "--volumes")
	t.Cleanup(func() { compose("down", "--volumes") })
	compose("up", "--build", "--detach", "--wait")

	var addrs []string
	for id := 1; id <= chaosNodes; id++ {
		addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", 18000+id))
	}
	c := chaos{t: t, addrs: addrs, compose: compose}
	disturbances := []func(){
		c.cutOffLeader, c.freezeLeader, c.killLeader, c.splitMinority, c.muteLeader, c.slowNetwork, c.resetConnections, c.killTwo,
	}
	const each, rest = 3 * time.Second, 2 * time.Second
	rounds := 3 * len(disturbances)
	length := time.Duration(rounds) * (each + rest)
	history := runWorkload(addrs, length, 30*time.Second, func() {
		for i := range rounds {
			c.until = time.Now().Add(each)
			disturbances[i%len(disturbances)]()
			c.reset()
			time.Sleep(rest)
		}
	})
	checkHistory(t, history)
}

type chaos struct {
	t       *testing.T
	addrs   []string
	compose func(...string)
	until   time.Time // end of the current disturbance
}

func (c *chaos) hold() { time.Sleep(time.Until(c.until)) }

// blackhole silently loses everything sent from one node to another.
func (c *chaos) blackhole(from, to int) {
	c.toxic(from, to, "timeout", map[string]int{"timeout": 0})
}

// cutOffLeader leaves the old leader running and reachable for clients. It must
// not answer them from its outdated state.
func (c *chaos) cutOffLeader() {
	leader := c.leader()
	c.t.Logf("cut off leader %d", leader)
	c.isolate(leader)
	c.hold()
}

func (c *chaos) isolate(node int) {
	for id := 1; id <= chaosNodes; id++ {
		if id != node {
			c.blackhole(node, id)
			c.blackhole(id, node)
		}
	}
}

// freezeLeader stops the leader's process for a while, as a virtual machine
// that is being moved might. It wakes up after others have taken over, still
// convinced that it leads, and with client requests waiting. This is the
// surest way to get an outdated read out of a server that does not confirm its
// leadership.
func (c *chaos) freezeLeader() {
	leader := c.leader()
	c.t.Logf("freeze leader %d", leader)
	name := fmt.Sprintf("node%d", leader)
	c.isolate(leader)
	c.compose("pause", name)
	time.Sleep(1500 * time.Millisecond)
	c.compose("unpause", name)
	c.hold()
}

func (c *chaos) splitMinority() {
	a, b := c.twoNodes()
	c.t.Logf("separate nodes %d and %d from the rest", a, b)
	for id := 1; id <= chaosNodes; id++ {
		if id != a && id != b {
			for _, cut := range []int{a, b} {
				c.blackhole(cut, id)
				c.blackhole(id, cut)
			}
		}
	}
	c.hold()
}

// muteLeader cuts one direction: the leader hears the others, but they do not
// hear it.
func (c *chaos) muteLeader() {
	leader := c.leader()
	c.t.Logf("mute leader %d", leader)
	for id := 1; id <= chaosNodes; id++ {
		if id != leader {
			c.blackhole(leader, id)
		}
	}
	c.hold()
}

func (c *chaos) slowNetwork() {
	c.t.Log("delay every message by 50 to 250 ms")
	c.everyLink("latency", map[string]int{"latency": 150, "jitter": 100})
	c.hold()
}

func (c *chaos) resetConnections() {
	c.t.Log("reset every connection after 200 ms")
	c.everyLink("reset_peer", map[string]int{"timeout": 200})
	c.hold()
}

func (c *chaos) killLeader() {
	leader := c.leader()
	c.t.Logf("kill leader %d", leader)
	c.kill(leader)
}

func (c *chaos) killTwo() {
	a, b := c.twoNodes()
	c.t.Logf("kill nodes %d and %d", a, b)
	c.kill(a, b)
}

// kill uses SIGKILL, so the nodes get no chance to save anything.
func (c *chaos) kill(ids ...int) {
	var names []string
	for _, id := range ids {
		names = append(names, fmt.Sprintf("node%d", id))
	}
	c.compose(append([]string{"kill"}, names...)...)
	c.hold()
	c.compose(append([]string{"start"}, names...)...)
}

func (c *chaos) twoNodes() (int, int) {
	order := rand.Perm(chaosNodes)
	return order[0] + 1, order[1] + 1
}

// leader asks the nodes and believes the highest term.
func (c *chaos) leader() int {
	best, term := 1, uint64(0)
	for _, addr := range c.addrs {
		client := http.Client{Timeout: time.Second}
		resp, err := client.Get("http://" + addr + "/status")
		if err != nil {
			continue
		}
		var st struct {
			Term   uint64
			Leader int
		}
		err = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if err == nil && st.Leader != 0 && st.Term > term {
			best, term = st.Leader, st.Term
		}
	}
	return best
}

func (c *chaos) everyLink(kind string, attributes map[string]int) {
	for from := 1; from <= chaosNodes; from++ {
		for to := 1; to <= chaosNodes; to++ {
			if from != to {
				c.toxic(from, to, kind, attributes)
			}
		}
	}
}

func (c *chaos) toxic(from, to int, kind string, attributes map[string]int) {
	body, err := json.Marshal(map[string]any{"type": kind, "stream": "upstream", "attributes": attributes})
	if err != nil {
		c.t.Fatal(err)
	}
	c.post(fmt.Sprintf("/proxies/%d-to-%d/toxics", from, to), string(body))
}

// reset removes all toxics.
func (c *chaos) reset() { c.post("/reset", "") }

func (c *chaos) post(path, body string) {
	resp, err := http.Post(toxiproxyAPI+path, "application/json", strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		text, _ := io.ReadAll(resp.Body)
		c.t.Fatalf("toxiproxy %s: %s %s", path, resp.Status, text)
	}
}
