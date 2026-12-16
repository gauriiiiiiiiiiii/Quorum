package sim

import (
	"fmt"

	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Timing of the simulated nodes. Election timeouts are 150 to 290 ms.
const (
	tickInterval   = 10 * Millisecond
	heartbeatTicks = 5
	electionTicks  = 15
)

// host is one simulated machine. Its disk outlives crashes; its driver, which
// holds everything in memory, does not.
type host struct {
	sim    *simulation
	id     raft.NodeID
	disk   *disk
	driver *driver.Driver // nil while crashed
	boot   uint64         // how often it has started
	config driver.Config

	accidents *dice // for faults that follow from what the node does
}

func newHost(s *simulation, id raft.NodeID, peers []raft.NodeID) *host {
	h := &host{sim: s, id: id}
	h.accidents = s.dice("node/%d/accidents", id)
	syncTimes := s.dice("disk/%d/sync", id)
	h.disk = newDisk(s.dice("disk/%d/crash", id), func() {
		r := syncTimes.roll()
		took := between(r, s.plan.MinSync, s.plan.MaxSync) + Time(r.Float64()*float64(s.net.slowSync(id)))
		s.queue.push(event{at: s.now + took, kind: evSyncDone, node: id, boot: h.boot})
		if h.accidents.IntN(100) < s.net.worst(CrashOnSync).Percent {
			s.queue.push(event{at: s.now + took/2, kind: evCrash, node: id, boot: h.boot})
		}
	})
	h.config = driver.Config{
		Raft: raft.Config{
			ID: id, Peers: peers,
			ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
			MaxEntries: s.plan.MaxEntries, SnapshotChunk: s.plan.SnapshotChunk,
			Rand:    s.dice("node/%d/timeout", id),
			Buggify: s.buggify(id),
			Bugs:    s.options.Bugs,
		},
		Disk:          h.disk,
		Send:          s.sendMessage,
		Reply:         func(r driver.Reply) { s.sendReply(id, r) },
		SnapshotEvery: s.plan.SnapshotEvery,
		KeepEntries:   s.plan.KeepEntries,
		Observer:      h,
	}
	return h
}

func (h *host) start() {
	h.boot++
	d, err := driver.New(h.config)
	if err != nil {
		h.sim.report(fmt.Errorf("n%d cannot restart: %w", h.id, err))
		return
	}
	h.driver = d
	h.sim.report(h.sim.replication.OnRestart(h.id, d.State()))
	// Real nodes do not tick in step, so each starts at a random phase.
	phase := between(h.sim.dice("node/%d/phase", h.id).roll(), 0, tickInterval-1)
	h.sim.queue.push(event{at: h.sim.now + phase, kind: evTick, node: h.id, boot: h.boot})
}

func (h *host) crash() {
	h.sim.trace.node(h.sim.now, h.id, "crashed", raft.Status{}, raft.Status{})
	h.driver = nil
	h.disk.crash(h.sim.plan.TornWrites)
	h.sim.updateAgreement()
}

func (h *host) restart() {
	h.start()
	h.sim.trace.node(h.sim.now, h.id, "restarted", raft.Status{}, h.status())
}

// crashBriefly takes the node down and brings it back by itself.
func (h *host) crashBriefly() {
	h.crash()
	back := h.sim.now + between(h.accidents.roll(), 5*Millisecond, 300*Millisecond)
	h.sim.queue.push(event{at: back, kind: evRestart, node: h.id, boot: h.boot})
}

func (h *host) status() raft.Status {
	if h.driver == nil {
		return raft.Status{ID: h.id}
	}
	return h.driver.Status()
}

// Persisted and Applied implement driver.Observer.
func (h *host) Persisted(rd raft.Ready) {
	if rd.Snapshot != nil {
		h.sim.report(h.sim.replication.OnLogReplaced(h.id, h.driver.State()))
		return
	}
	h.sim.report(h.sim.replication.OnPersisted(h.id, rd.Entries))
}

func (h *host) Applied(e raft.Entry, stateHash uint64) {
	h.sim.report(h.sim.replication.OnApplied(h.driver.Status(), e, stateHash))
}

// check looks at the node after an event. While a sync is running, its state
// is ahead of its disk and a crash could undo it, so there is nothing to judge.
func (h *host) check() {
	if h.driver == nil || h.driver.Syncing() {
		return
	}
	st := h.driver.Status()
	h.sim.report(h.sim.election.OnStatus(st))
	h.sim.report(h.sim.replication.OnStatus(st))
}

var _ driver.Observer = (*host)(nil)
