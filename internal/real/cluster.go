package real

import (
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"time"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Cluster runs several nodes in this process, on localhost. Tests and the
// benchmark use it. The nodes share nothing but the process: they talk over
// TCP and have their own directories.
type Cluster struct {
	HTTPAddrs []string // HTTPAddrs[i] belongs to node i+1

	configs []Config
	nodes   []*Node // nil while stopped
	addrs   []string
}

// StartCluster starts size nodes with their data below dir.
func StartCluster(size int, dir string, tick time.Duration, snapshotEvery int, log *slog.Logger) (*Cluster, error) {
	c := &Cluster{nodes: make([]*Node, size)}
	peers := map[raft.NodeID]string{}
	var listeners [][2]net.Listener
	for i := range size {
		raftListener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		httpListener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		listeners = append(listeners, [2]net.Listener{raftListener, httpListener})
		c.addrs = append(c.addrs, raftListener.Addr().String())
		c.HTTPAddrs = append(c.HTTPAddrs, httpListener.Addr().String())
		peers[raft.NodeID(i+1)] = raftListener.Addr().String()
	}
	for i := range size {
		c.configs = append(c.configs, Config{
			ID: raft.NodeID(i + 1), Peers: peers, Dir: filepath.Join(dir, fmt.Sprintf("node%d", i+1)),
			RaftListener: listeners[i][0], HTTPListener: listeners[i][1],
			Tick: tick, SnapshotEvery: snapshotEvery, KeepEntries: snapshotEvery / 10,
			Log: log.With("node", i+1),
		})
		node, err := Start(c.configs[i])
		if err != nil {
			c.Close()
			return nil, err
		}
		c.nodes[i] = node
	}
	return c, nil
}

// StopNode takes node i+1 down. To the others this looks like a crash.
func (c *Cluster) StopNode(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Stop()
		c.nodes[i] = nil
	}
}

// RestartNode brings node i+1 back with its old addresses and data.
func (c *Cluster) RestartNode(i int) error {
	var err error
	if c.configs[i].RaftListener, err = net.Listen("tcp", c.addrs[i]); err != nil {
		return err
	}
	if c.configs[i].HTTPListener, err = net.Listen("tcp", c.HTTPAddrs[i]); err != nil {
		return err
	}
	c.nodes[i], err = Start(c.configs[i])
	return err
}

// Leader returns the position of the running leader of the highest term, or -1.
func (c *Cluster) Leader() int {
	best, term := -1, uint64(0)
	for i, n := range c.nodes {
		if n == nil {
			continue
		}
		if st := n.Status(); st.Role == raft.Leader && st.Term > term {
			best, term = i, st.Term
		}
	}
	return best
}

func (c *Cluster) Close() {
	for i := range c.nodes {
		c.StopNode(i)
	}
}
