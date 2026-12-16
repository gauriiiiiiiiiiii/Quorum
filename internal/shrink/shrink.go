// Package shrink cuts a failing plan down to the few faults and operations
// that are needed to make it fail.
package shrink

import (
	"errors"
	"slices"

	"github.com/gauriiiiiiiiiiii/quorum/internal/check"
	"github.com/gauriiiiiiiiiiii/quorum/internal/sim"
)

var ErrPasses = errors.New("shrink: the plan does not fail")

type Result struct {
	Plan  sim.Plan
	Check string // the check that fails, before and after
	Runs  int    // simulations it took

	// Items are faults plus client operations.
	ItemsBefore, ItemsAfter int
	Before, After           sim.Result
}

// Shrink returns a plan that still fails the same check but from which nothing
// more can be removed. It does not promise the smallest such plan.
func Shrink(seed uint64, plan sim.Plan, opts sim.Options) (Result, error) {
	before := sim.Run(seed, plan, opts)
	name := check.Name(before.Violation)
	if name == "" {
		return Result{}, ErrPasses
	}
	res := Result{Check: name, Runs: 1, Before: before}
	fails := func(p sim.Plan) bool {
		res.Runs++
		return check.Name(sim.Run(seed, p, opts).Violation) == name
	}

	// Fewer kinds of trouble make a trace easier to follow.
	for _, simplify := range []func(*sim.Plan){
		func(p *sim.Plan) { p.Buggify = false },
		func(p *sim.Plan) { p.TornWrites = false },
	} {
		simpler := plan
		if simplify(&simpler); fails(simpler) {
			plan = simpler
		}
	}

	if name == check.Linearizability {
		plan = endEarly(plan, fails)
	}

	all := itemsOf(plan)
	keep := minimize(len(all), func(keep []bool) bool { return fails(without(plan, all, keep)) })
	res.Plan = without(plan, all, keep)
	res.ItemsBefore, res.ItemsAfter = len(all), len(itemsOf(res.Plan))
	res.After = sim.Run(seed, res.Plan, opts)
	return res, nil
}

// endEarly stops the run soon after the trouble. Linearizability is judged only
// at the end, so otherwise the trace would go on long after the mistake.
func endEarly(plan sim.Plan, fails func(sim.Plan) bool) sim.Plan {
	for end := sim.Second; end < plan.End; end += sim.Second {
		shorter := plan
		shorter.End = end
		if fails(shorter) {
			return shorter
		}
	}
	return plan
}

// item is one removable part of a plan: a fault, or an operation of a client.
type item struct {
	fault      int
	client, op int
	isOp       bool
}

func itemsOf(p sim.Plan) []item {
	var items []item
	for i := range p.Faults {
		items = append(items, item{fault: i})
	}
	for c, ops := range p.Clients {
		for i := range ops {
			items = append(items, item{client: c, op: i, isOp: true})
		}
	}
	return items
}

// without returns a copy of p with only the items to keep. A client that loses
// all its operations stays, so that the other clients keep their IDs and with
// them their random streams.
func without(p sim.Plan, items []item, keep []bool) sim.Plan {
	faults, clients := p.Faults, p.Clients
	p.Faults = nil
	p.Clients = make([][]sim.ClientOp, len(clients))
	for i, it := range items {
		switch {
		case !keep[i]:
		case it.isOp:
			p.Clients[it.client] = append(p.Clients[it.client], clients[it.client][it.op])
		default:
			p.Faults = append(p.Faults, faults[it.fault])
		}
	}
	return p
}

// minimize returns which of n items to keep, such that fails still holds and
// no single item can be removed. It removes big chunks first and halves the
// chunk size when none can go. This is a simple form of delta debugging.
func minimize(n int, fails func(keep []bool) bool) []bool {
	keep := make([]bool, n)
	for i := range keep {
		keep[i] = true
	}
	for size := max(n/2, 1); ; {
		removed := false
		for _, chunk := range chunks(keep, size) {
			attempt := slices.Clone(keep)
			for _, i := range chunk {
				attempt[i] = false
			}
			if fails(attempt) {
				keep, removed = attempt, true
			}
		}
		if size == 1 && !removed {
			return keep
		}
		size = max(size/2, 1)
	}
}

// chunks splits the indices still kept into groups of the given size.
func chunks(keep []bool, size int) [][]int {
	var kept []int
	for i, k := range keep {
		if k {
			kept = append(kept, i)
		}
	}
	return slices.Collect(slices.Chunk(kept, size))
}
