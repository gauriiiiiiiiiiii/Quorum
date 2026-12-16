package real

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

const (
	heartbeatTicks = 5
	electionTicks  = 15

	// maxBatch caps the inputs that share one disk sync.
	maxBatch = 512
)

type Config struct {
	ID    raft.NodeID
	Peers map[raft.NodeID]string // Raft address of every member, including ID
	Dir   string                 // data directory

	RaftListener net.Listener
	HTTPListener net.Listener

	// Tick is the unit of time. Heartbeats go out every 5 ticks, and a
	// follower waits 15 to 29 ticks before it stands for election.
	Tick          time.Duration
	SnapshotEvery int
	KeepEntries   int
	Log           *slog.Logger
}

// Node is a running server.
type Node struct {
	cfg       Config
	driver    *driver.Driver // used only by the loop goroutine
	inputs    chan driver.Input
	transport *transport
	status    atomic.Pointer[raft.Status]
	stop      context.CancelFunc
	done      context.Context
	stopped   sync.WaitGroup

	lastID  atomic.Uint64
	mu      sync.Mutex
	waiting map[uint64]chan driver.Reply
}

// Start loads the node's data and begins serving.
func Start(cfg Config) (*Node, error) {
	if cfg.Peers[cfg.ID] == "" {
		return nil, fmt.Errorf("node %d is not in the peer list", cfg.ID)
	}
	disk, err := OpenDisk(cfg.Dir)
	if err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(context.Background())
	n := &Node{
		cfg: cfg, stop: stop, done: ctx,
		inputs:  make(chan driver.Input, 4*maxBatch),
		waiting: map[uint64]chan driver.Reply{},
	}
	fail := func(err error) (*Node, error) {
		stop()
		return nil, errors.Join(err, disk.Close())
	}
	n.transport, err = startTransport(ctx, cfg.RaftListener, cfg.ID, cfg.Peers, n.deliver, cfg.Log)
	if err != nil {
		return fail(err)
	}
	n.driver, err = driver.New(driver.Config{
		Raft: raft.Config{
			ID: cfg.ID, Peers: slices.Sorted(maps.Keys(cfg.Peers)),
			ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
			Rand: rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		},
		Disk: disk, Send: n.transport.send, Reply: n.answer,
		SnapshotEvery: cfg.SnapshotEvery, KeepEntries: cfg.KeepEntries,
	})
	if err != nil {
		n.transport.stop()
		return fail(err)
	}
	n.publishStatus()
	n.stopped.Go(func() {
		n.loop()
		n.transport.stop()
		if err := disk.Close(); err != nil {
			cfg.Log.Error("closing the data directory", "err", err)
		}
	})
	n.serveHTTP()
	return n, nil
}

// Stop ends the node at once. Nothing needs saving: whatever it has promised
// is on disk already.
func (n *Node) Stop() {
	n.stop()
	n.stopped.Wait()
}

// Status returns the node's latest state. It is safe to call at any time.
func (n *Node) Status() raft.Status { return *n.status.Load() }

// loop is the only goroutine that touches the driver. Like the simulator, it
// feeds in one batch of inputs at a time.
func (n *Node) loop() {
	ticker := time.NewTicker(n.cfg.Tick)
	defer ticker.Stop()
	n.finishSyncs()
	for {
		var batch []driver.Input
		select {
		case <-n.done.Done():
			return
		case <-ticker.C:
			batch = append(batch, driver.Input{Tick: true})
		case in := <-n.inputs:
			batch = append(batch, in)
		}
		n.driver.Handle(n.fill(batch)...)
		n.finishSyncs()
		n.publishStatus()
	}
}

// fill adds whatever else is waiting, so that it shares the disk sync.
func (n *Node) fill(batch []driver.Input) []driver.Input {
	for len(batch) < maxBatch {
		select {
		case in := <-n.inputs:
			batch = append(batch, in)
		default:
			return batch
		}
	}
	return batch
}

// finishSyncs completes syncs right away: Disk.Sync has already blocked until
// the data was stored.
func (n *Node) finishSyncs() {
	for n.driver.Syncing() {
		n.driver.SyncDone()
	}
}

func (n *Node) publishStatus() {
	now := n.driver.Status()
	before := n.status.Swap(&now)
	if before == nil || before.Role != now.Role || before.Leader != now.Leader {
		n.cfg.Log.Info("raft state", "role", now.Role.String(), "term", now.Term,
			"leader", uint64(now.Leader), "commit", now.Commit)
	}
}

// deliver passes on a peer's message. It waits if the loop is behind, which
// slows the peer down instead of filling memory.
func (n *Node) deliver(m raft.Message) {
	if m.To != n.cfg.ID || n.cfg.Peers[m.From] == "" {
		return // from a node that is set up wrongly
	}
	select {
	case n.inputs <- driver.Input{Message: &m}:
	case <-n.done.Done():
	}
}

// Do runs a command and waits for the answer. If ctx ends first, a write may
// still take effect later.
func (n *Node) Do(ctx context.Context, cmd kv.Command) (driver.Reply, error) {
	id := n.lastID.Add(1)
	answer := make(chan driver.Reply, 1)
	n.mu.Lock()
	n.waiting[id] = answer
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		delete(n.waiting, id)
		n.mu.Unlock()
	}()

	select {
	case n.inputs <- driver.Input{Request: &driver.Request{ID: id, Command: cmd}}:
	case <-ctx.Done():
		return driver.Reply{}, ctx.Err()
	case <-n.done.Done():
		return driver.Reply{}, errStopped
	}
	select {
	case r := <-answer:
		return r, nil
	case <-ctx.Done():
		return driver.Reply{}, ctx.Err()
	case <-n.done.Done():
		return driver.Reply{}, errStopped
	}
}

var errStopped = errors.New("node is stopping")

// answer passes a reply to the waiting Do, if it has not given up.
func (n *Node) answer(r driver.Reply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if answer := n.waiting[r.ID]; answer != nil {
		answer <- r // has room for the one reply that a request gets
		delete(n.waiting, r.ID)
	}
}
