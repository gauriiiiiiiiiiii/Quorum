package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/real"
)

type benchConfig struct {
	addrs     []string
	nodes     int
	clients   int
	duration  time.Duration
	reads     int
	valueSize int
	failovers int
	dir       string
	tick      time.Duration
}

func newBenchCommand() *cobra.Command {
	var cfg benchConfig
	cmd := &cobra.Command{
		Use:   "bench",
		Short: "Measure throughput, latency and failover time of a real cluster",
		Long: `Without --addrs, bench starts a cluster in this process. The nodes use real
disks and real connections, but share one machine, so the numbers are not those
of a cluster spread over several. Failover is measured only in this mode.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cfg.clients < 1 || cfg.duration <= 0 || cfg.reads < 0 || cfg.reads > 100 || cfg.valueSize < 0 || cfg.nodes < 1 {
				return errors.New("bad benchmark settings, see --help")
			}
			return cfg.run(cmd.Context(), cmd.OutOrStdout())
		},
	}
	f := cmd.Flags()
	f.StringSliceVar(&cfg.addrs, "addrs", nil, "client addresses of a running cluster, in order of node ID")
	f.IntVar(&cfg.nodes, "nodes", 3, "size of the local cluster")
	f.IntVar(&cfg.clients, "clients", 32, "clients, each sending one request at a time")
	f.DurationVar(&cfg.duration, "duration", 10*time.Second, "length of the load test")
	f.IntVar(&cfg.reads, "reads", 50, "percentage of reads")
	f.IntVar(&cfg.valueSize, "value-size", 100, "bytes per value")
	f.IntVar(&cfg.failovers, "failovers", 10, "how often to stop the leader")
	f.DurationVar(&cfg.tick, "tick", 20*time.Millisecond, "tick of the local cluster")
	f.StringVar(&cfg.dir, "dir", "", "where the local cluster keeps its data (default: a temporary directory)")
	return cmd
}

func (cfg benchConfig) run(ctx context.Context, out io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var cluster *real.Cluster
	if len(cfg.addrs) == 0 {
		dir, err := os.MkdirTemp(cfg.dir, "quorum-bench")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		syncTime, err := measureSync(dir)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "one disk sync takes %v (median of 50)\n", syncTime.Round(time.Microsecond))
		cluster, err = real.StartCluster(cfg.nodes, dir, cfg.tick, 10000, slog.New(slog.DiscardHandler))
		if err != nil {
			return err
		}
		defer cluster.Close()
		cfg.addrs = cluster.HTTPAddrs
	}
	if err := cfg.load(ctx, out); err != nil {
		return err
	}
	if cluster != nil && cfg.failovers > 0 && cfg.nodes >= 3 {
		return cfg.failover(ctx, cluster, out)
	}
	return nil
}

// measureSync puts the write numbers into perspective.
func measureSync(dir string) (time.Duration, error) {
	f, err := os.Create(filepath.Join(dir, "sync-test"))
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var times []time.Duration
	for range 50 {
		start := time.Now()
		if _, err := f.Write(make([]byte, 128)); err != nil {
			return 0, err
		}
		if err := f.Sync(); err != nil {
			return 0, err
		}
		times = append(times, time.Since(start))
	}
	return percentile(times, 50), nil
}

func (cfg benchConfig) newClient() *real.Client {
	httpClient := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 2}}
	return real.NewClient(1+rand.Uint32N(1<<31), cfg.addrs, httpClient, time.Second)
}

func (cfg benchConfig) load(ctx context.Context, out io.Writer) error {
	value := strings.Repeat("x", cfg.valueSize)
	if _, _, err := cfg.newClient().Do(ctx, kv.Command{Op: kv.Put, Key: "bench-0", Value: value}); err != nil {
		return err // also waits for the first leader
	}
	var mu sync.Mutex
	var firstErr error
	latencies := map[kv.Op][]time.Duration{}
	var wg sync.WaitGroup
	start := time.Now()
	for range cfg.clients {
		wg.Go(func() {
			client := cfg.newClient()
			mine := map[kv.Op][]time.Duration{}
			var err error
			for time.Since(start) < cfg.duration && err == nil {
				cmd := kv.Command{Op: kv.Put, Key: fmt.Sprintf("bench-%d", rand.IntN(1000)), Value: value}
				if rand.IntN(100) < cfg.reads {
					cmd.Op = kv.Get
				}
				sent := time.Now()
				if _, _, err = client.Do(ctx, cmd); err == nil {
					mine[cmd.Op] = append(mine[cmd.Op], time.Since(sent))
				}
			}
			mu.Lock()
			defer mu.Unlock()
			firstErr = errors.Join(firstErr, err)
			for op, l := range mine {
				latencies[op] = append(latencies[op], l...)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	if firstErr != nil {
		return firstErr
	}
	fmt.Fprintf(out, "%d nodes, %d clients, %d%% reads, %d-byte values, %.1f s\n",
		len(cfg.addrs), cfg.clients, cfg.reads, cfg.valueSize, elapsed)
	for _, op := range []kv.Op{kv.Get, kv.Put} {
		if l := latencies[op]; len(l) > 0 {
			fmt.Fprintf(out, "%-4v %7.0f ops/s   p50 %v   p95 %v   p99 %v\n", op, float64(len(l))/elapsed,
				percentile(l, 50).Round(10*time.Microsecond), percentile(l, 95).Round(10*time.Microsecond),
				percentile(l, 99).Round(10*time.Microsecond))
		}
	}
	return nil
}

// failover stops the leader again and again and measures how long it takes
// until the next write succeeds.
func (cfg benchConfig) failover(ctx context.Context, cluster *real.Cluster, out io.Writer) error {
	var outages []time.Duration
	client := cfg.newClient()
	for i := range cfg.failovers {
		leader := cluster.Leader()
		if leader < 0 {
			time.Sleep(100 * time.Millisecond)
			leader = max(cluster.Leader(), 0)
		}
		start := time.Now()
		cluster.StopNode(leader)
		if _, _, err := client.Do(ctx, kv.Command{Op: kv.Put, Key: "failover", Value: fmt.Sprint(i)}); err != nil {
			return err
		}
		outages = append(outages, time.Since(start))
		if err := cluster.RestartNode(leader); err != nil {
			return err
		}
		time.Sleep(time.Second)
	}
	fmt.Fprintf(out, "failover, leader stopped %d times: next write done after p50 %v, worst %v\n", len(outages),
		percentile(outages, 50).Round(time.Millisecond), percentile(outages, 100).Round(time.Millisecond))
	return nil
}

func percentile(values []time.Duration, p int) time.Duration {
	slices.Sort(values)
	return values[min(len(values)*p/100, len(values)-1)]
}
