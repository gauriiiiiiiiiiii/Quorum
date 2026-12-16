package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/real"
)

func newNodeCommand() *cobra.Command {
	var id uint64
	var peers []string
	var listen, httpAddr string
	var cfg real.Config
	cmd := &cobra.Command{
		Use:   "node",
		Short: "Run one server of a real cluster",
		Example: `  quorum node --id 1 --data ./data/1 --listen :7001 --http :8001 \
    --peers 1=localhost:7001,2=localhost:7002,3=localhost:7003`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var err error
			if cfg.Peers, err = parsePeers(peers); err != nil {
				return err
			}
			if cfg.Tick <= 0 || cfg.SnapshotEvery < 0 || cfg.KeepEntries < 0 {
				return fmt.Errorf("--tick must be positive, --snapshot-every and --keep-entries not negative")
			}
			cfg.ID = raft.NodeID(id)
			cfg.Log = slog.New(slog.NewJSONHandler(cmd.ErrOrStderr(), nil)).With("node", id)
			if cfg.RaftListener, err = net.Listen("tcp", listen); err != nil {
				return err
			}
			if cfg.HTTPListener, err = net.Listen("tcp", httpAddr); err != nil {
				return err
			}
			node, err := real.Start(cfg)
			if err != nil {
				return err
			}
			cfg.Log.Info("started", "raft", listen, "http", httpAddr, "data", cfg.Dir)
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			<-ctx.Done()
			node.Stop()
			cfg.Log.Info("stopped")
			return nil
		},
	}
	f := cmd.Flags()
	f.Uint64Var(&id, "id", 0, "this node's number")
	f.StringSliceVar(&peers, "peers", nil, "every member, including this one, as id=host:port")
	f.StringVar(&listen, "listen", ":7000", "address for other nodes")
	f.StringVar(&httpAddr, "http", ":8000", "address for clients")
	f.StringVar(&cfg.Dir, "data", "./data", "data directory, one per node")
	f.DurationVar(&cfg.Tick, "tick", 20*time.Millisecond, "unit of time: heartbeats every 5 ticks, elections after 15 to 29")
	f.IntVar(&cfg.SnapshotEvery, "snapshot-every", 10000, "applied entries between snapshots, 0 for never")
	f.IntVar(&cfg.KeepEntries, "keep-entries", 1000, "entries to keep after a snapshot, for slow followers")
	for _, name := range []string{"id", "peers"} {
		if err := cmd.MarkFlagRequired(name); err != nil {
			panic(err)
		}
	}
	return cmd
}

func parsePeers(specs []string) (map[raft.NodeID]string, error) {
	peers := map[raft.NodeID]string{}
	for _, spec := range specs {
		left, addr, ok := strings.Cut(spec, "=")
		id, err := strconv.ParseUint(left, 10, 64)
		if !ok || err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("--peers: %q is not of the form id=host:port", spec)
		}
		if _, dup := peers[raft.NodeID(id)]; dup {
			return nil, fmt.Errorf("--peers: node %d is listed twice", id)
		}
		peers[raft.NodeID(id)] = addr
	}
	return peers, nil
}

// newHealthCommand exists for container health checks: the image has no shell
// and no curl.
func newHealthCommand() *cobra.Command {
	var addr string
	cmd := &cobra.Command{
		Use:   "health",
		Short: "Exit with 0 if a node is up and knows a leader",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client := http.Client{Timeout: 2 * time.Second}
			resp, err := client.Get("http://" + addr + "/healthz")
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("unhealthy: %s", resp.Status)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&addr, "addr", "localhost:8000", "the node's client address")
	return cmd
}
