package real

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/gauriiiiiiiiiiii/quorum/internal/driver"
	"github.com/gauriiiiiiiiiiii/quorum/internal/kv"
	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
)

// Headers that make a write safe to retry. See kv.Command.
const (
	HeaderClient = "Quorum-Client"
	HeaderSeq    = "Quorum-Seq"
)

const (
	requestTimeout = 5 * time.Second
	maxKeyBytes    = 1 << 10
	maxBodyBytes   = 1 << 20
)

// response is the JSON body of every answer about a key.
type response struct {
	OK    bool    `json:"ok"`
	Value *string `json:"value,omitempty"`

	// Set only if the request failed.
	Error  string      `json:"error,omitempty"`
	Leader raft.NodeID `json:"leader,omitempty"`
}

// casRequest is the body of POST /cas/{key}.
type casRequest struct {
	Expect *string `json:"expect"` // null means "must not exist"
	Value  *string `json:"value"`  // required
}

// parseCAS is strict. A misspelt or missing field would otherwise be taken for
// null, and the command would do something else than the client meant.
func parseCAS(body []byte) (casRequest, error) {
	var req casRequest
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(&req); err != nil {
		return req, fmt.Errorf("body: %w", err)
	}
	if _, err := d.Token(); err != io.EOF {
		return req, errors.New("body: more than one JSON value")
	}
	if req.Value == nil {
		return req, errors.New(`body: "value" is missing`)
	}
	return req, nil
}

func (n *Node) serveHTTP() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", n.handleKey(kv.Get))
	mux.HandleFunc("PUT /kv/{key}", n.handleKey(kv.Put))
	mux.HandleFunc("DELETE /kv/{key}", n.handleKey(kv.Delete))
	mux.HandleFunc("POST /cas/{key}", n.handleKey(kv.CAS))
	mux.HandleFunc("GET /status", n.handleStatus)
	mux.HandleFunc("GET /healthz", n.handleHealth)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second}
	n.stopped.Go(func() {
		if err := server.Serve(n.cfg.HTTPListener); !errors.Is(err, http.ErrServerClosed) {
			n.cfg.Log.Error("HTTP server failed", "err", err)
		}
	})
	n.stopped.Go(func() {
		<-n.done.Done()
		server.Close()
	})
}

func (n *Node) handleKey(op kv.Op) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cmd, err := parseCommand(w, r, op)
		if err != nil {
			status := http.StatusBadRequest
			if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			writeJSON(w, status, response{Error: err.Error()})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		reply, err := n.Do(ctx, cmd)
		if err != nil {
			writeJSON(w, http.StatusGatewayTimeout, response{Error: "no answer in time; a write may still take effect"})
			return
		}
		status, body := describeReply(op, reply)
		writeJSON(w, status, body)
	}
}

func parseCommand(w http.ResponseWriter, r *http.Request, op kv.Op) (kv.Command, error) {
	cmd := kv.Command{Op: op, Key: r.PathValue("key")}
	if len(cmd.Key) > maxKeyBytes {
		return cmd, fmt.Errorf("key is longer than %d bytes", maxKeyBytes)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		return cmd, err
	}
	// JSON answers could not carry anything else. The body is checked as a whole,
	// because the JSON decoder would quietly replace bad bytes in it.
	if !utf8.ValidString(cmd.Key) || !utf8.Valid(body) {
		return cmd, errors.New("keys and values must be valid UTF-8")
	}
	switch op {
	case kv.Put:
		cmd.Value = string(body)
	case kv.CAS:
		req, err := parseCAS(body)
		if err != nil {
			return cmd, err
		}
		cmd.Expect, cmd.Value = req.Expect, *req.Value
	}
	client, seq := r.Header.Get(HeaderClient), r.Header.Get(HeaderSeq)
	if op == kv.Get || client == "" && seq == "" {
		return cmd, nil
	}
	var clientErr, seqErr error
	cmd.Client, clientErr = strconv.ParseUint(client, 10, 64)
	cmd.Seq, seqErr = strconv.ParseUint(seq, 10, 64)
	if clientErr != nil || seqErr != nil || cmd.Client == 0 || cmd.Seq == 0 {
		return cmd, fmt.Errorf("%s and %s must both be positive integers, or both be absent", HeaderClient, HeaderSeq)
	}
	return cmd, nil
}

func describeReply(op kv.Op, r driver.Reply) (int, response) {
	switch r.Status {
	case driver.NotLeader:
		return http.StatusMisdirectedRequest, response{Error: "not the leader", Leader: r.Leader}
	case driver.Unknown:
		return http.StatusServiceUnavailable, response{
			Error: "lost leadership; a write may still take effect", Leader: r.Leader}
	}
	if r.Result.Stale {
		return http.StatusConflict, response{Error: "this client has already sent a later sequence number"}
	}
	body := response{OK: r.Result.OK}
	if r.Result.Found {
		body.Value = &r.Result.Value
	}
	if op == kv.Get && !r.Result.Found {
		return http.StatusNotFound, body
	}
	return http.StatusOK, body
}

func (n *Node) handleStatus(w http.ResponseWriter, _ *http.Request) {
	st := n.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"id": st.ID, "role": st.Role.String(), "term": st.Term, "leader": st.Leader,
		"lastIndex": st.LastIndex, "commit": st.Commit,
	})
}

// handleHealth reports whether the node takes part in a working cluster.
func (n *Node) handleHealth(w http.ResponseWriter, _ *http.Request) {
	if n.Status().Leader == raft.None {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "no leader"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body) // an error here means the client is gone
}
