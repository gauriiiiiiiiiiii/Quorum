package real

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/workload"
)

// Client talks to a cluster over HTTP. It finds the leader and retries safely,
// with the same logic as the simulated clients. It is not safe for concurrent
// use.
type Client struct {
	id      uint32
	addrs   []string // addrs[i] belongs to node i+1, like "127.0.0.1:8001"
	http    *http.Client
	logic   *workload.Client
	timeout time.Duration // per attempt
}

// NewClient returns a client. No two clients may ever use the same ID, because
// the cluster remembers each ID's last write. The first request goes to a
// random node.
func NewClient(id uint32, addrs []string, httpClient *http.Client, timeout time.Duration) *Client {
	return &Client{id: id, addrs: addrs, http: httpClient, timeout: timeout,
		logic: workload.NewClient(uint64(id), len(addrs), raft.NodeID(1+rand.IntN(len(addrs))))}
}

// Do runs an operation until it is answered or ctx ends. For a CAS, Expect is
// filled in with the value this client last saw. The command as sent is
// returned as well.
func (c *Client) Do(ctx context.Context, cmd kv.Command) (kv.Command, kv.Result, error) {
	c.logic.Begin(cmd)
	for {
		node, req := c.logic.Send()
		reply, err := c.attempt(ctx, c.addrs[node-1], req)
		if err != nil {
			c.logic.TimedOut(req.ID)
		} else if c.logic.Receive(reply) == workload.Done {
			return req.Command, reply.Result, nil
		}
		select {
		case <-ctx.Done():
			return req.Command, kv.Result{}, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *Client) attempt(ctx context.Context, addr string, req driver.Request) (driver.Reply, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	httpReq, err := newHTTPRequest(ctx, addr, req.Command)
	if err != nil {
		return driver.Reply{}, err
	}
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return driver.Reply{}, err
	}
	defer resp.Body.Close()
	var body response
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return driver.Reply{}, err
	}
	io.Copy(io.Discard, resp.Body) // lets the connection be reused

	reply := driver.Reply{ID: req.ID, Leader: body.Leader}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusNotFound:
		reply.Status = driver.OK
		reply.Result.OK = body.OK
		if body.Value != nil {
			reply.Result.Found, reply.Result.Value = true, *body.Value
		}
	case http.StatusMisdirectedRequest:
		reply.Status = driver.NotLeader
	case http.StatusServiceUnavailable:
		reply.Status = driver.Unknown
	default:
		return reply, fmt.Errorf("%s: %s", resp.Status, body.Error)
	}
	return reply, nil
}

// escapeKey makes a key safe in a path. A key of one or two dots needs extra
// care, because it would mean a directory.
func escapeKey(key string) string {
	if key == "." || key == ".." {
		return strings.ReplaceAll(key, ".", "%2E")
	}
	return url.PathEscape(key)
}

func newHTTPRequest(ctx context.Context, addr string, cmd kv.Command) (*http.Request, error) {
	method, path, body := http.MethodGet, "/kv/", []byte(nil)
	switch cmd.Op {
	case kv.Put:
		method, body = http.MethodPut, []byte(cmd.Value)
	case kv.Delete:
		method = http.MethodDelete
	case kv.CAS:
		method, path = http.MethodPost, "/cas/"
		var err error
		if body, err = json.Marshal(casRequest{Expect: cmd.Expect, Value: &cmd.Value}); err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path+escapeKey(cmd.Key), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if cmd.Op != kv.Get {
		req.Header.Set(HeaderClient, strconv.FormatUint(cmd.Client, 10))
		req.Header.Set(HeaderSeq, strconv.FormatUint(cmd.Seq, 10))
	}
	return req, nil
}
