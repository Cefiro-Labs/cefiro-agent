//go:build integration

// liveprobe is an opt-in fault-injection peer for an isolated test agent. It is
// not an API replacement: report ACKs are synthetic and must never be used as
// evidence of database persistence. The control listener is loopback-only.
package main

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

type peer struct {
	v1.UnimplementedAgentCommandServer
	clientID string
	commands chan *v1.Command
	mu       sync.Mutex
	results  map[string]json.RawMessage
	dropped  []string
	discard  bool
	streams  int
}

func (p *peer) authenticate(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	h := md.Get("authorization")
	if len(h) != 1 || !strings.HasPrefix(h[0], "Bearer ") {
		return status.Error(codes.Unauthenticated, "bearer required")
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://127.0.0.1:4445/admin/oauth2/introspect", strings.NewReader(url.Values{"token": {strings.TrimPrefix(h[0], "Bearer ")}}.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return status.Error(codes.Unavailable, "identity provider unreachable")
	}
	defer r.Body.Close()
	var identity struct {
		Active   bool   `json:"active"`
		ClientID string `json:"client_id"`
	}
	if json.NewDecoder(r.Body).Decode(&identity) != nil || !identity.Active || identity.ClientID != p.clientID {
		return status.Error(codes.Unauthenticated, "unexpected test identity")
	}
	return nil
}
func (p *peer) CommandStream(s v1.AgentCommand_CommandStreamServer) error { // NOSONAR -- explicit orchestration and fail-closed branches preserve this workflow's invariants.
	if err := p.authenticate(s.Context()); err != nil {
		return err
	}
	p.mu.Lock()
	p.streams++
	p.mu.Unlock()
	defer func() { p.mu.Lock(); p.streams--; p.mu.Unlock() }()
	done := make(chan error, 1)
	go func() {
		for {
			r, err := s.Recv()
			if err != nil {
				done <- err
				return
			}
			if r.CommandId == "" || r.GetPongResponse() != nil || r.GetHeartbeat() != nil || r.GetAgentStatus() != nil || r.GetScrapedMetrics() != nil {
				continue
			}
			b, err := protojson.Marshal(r)
			if err != nil {
				done <- err
				return
			}
			p.mu.Lock()
			drop := p.discard
			if drop {
				p.discard = false
				p.dropped = append(p.dropped, r.CommandId)
			} else {
				p.results[r.CommandId] = b
			}
			p.mu.Unlock()
			if drop {
				done <- status.Error(codes.Unavailable, "injected lost command response")
				return
			}
		}
	}()
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-s.Context().Done():
			return s.Context().Err()
		case err := <-done:
			return err
		case c := <-p.commands:
			if err := s.Send(c); err != nil {
				return err
			}
		case <-tick.C:
			if err := s.Send(&v1.Command{Id: "probe-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}); err != nil {
				return err
			}
		}
	}
}
func (p *peer) ReportChanges(s v1.AgentCommand_ReportChangesServer) error {
	if err := p.authenticate(s.Context()); err != nil {
		return err
	}
	if err := s.Send(&v1.ChangeResponse{Status: agentwire.StatusCapabilities, Capabilities: []string{changewire.Capability}}); err != nil {
		return err
	}
	assembler := &changewire.Assembler{}
	defer assembler.Close()
	for {
		cs, err := s.Recv()
		if err != nil {
			return err
		}
		full, err := assembler.Accept(cs)
		if err != nil {
			return err
		}
		if full == nil {
			continue
		}
		if err = s.Send(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: full.GetMetadata().GetMessageId()}); err != nil {
			return err
		}
	}
}

// The policy the probe stamps, as the stream owner, on a command posted
// without one. The agent refuses a Kubernetes write that does not carry a
// synchronized management policy; the API stamps the agent's stored policy
// on every command it sends (sendLeasedCommand), and this peer has no store,
// so it stamps one fixed imperative policy.
const (
	probeManagementMode = "imperative"
	probePolicyRevision = 1
)

// stampPolicy gives cmd the probe's policy unless the operator set one.
func stampPolicy(cmd *v1.Command) {
	if cmd.ManagementMode == "" && cmd.PolicyRevision == 0 && len(cmd.ResourceManagementModes) == 0 {
		cmd.ManagementMode, cmd.PolicyRevision = probeManagementMode, probePolicyRevision
	}
}

// A loopback listener alone does not prevent a web page from posting commands
// or using DNS rebinding. Only local CLI clients address this control endpoint.
func localControl(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "127.0.0.1:34444" || r.Header.Get("Origin") != "" ||
			(r.Method != http.MethodGet && r.Header.Get("X-Cefiro-Live-Probe") != "1") {
			http.Error(w, "local CLI control only", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func main() {
	addr := flag.String("listen", "", "private IPv4 address:port for the test pod")
	id := flag.String("client-id", "", "dedicated OAuth client ID")
	flag.Parse()
	if *addr == "" || *id == "" {
		log.Fatal("explicit listen address and dedicated client ID required")
	}
	host, _, err := net.SplitHostPort(*addr)
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsPrivate() {
		log.Fatal("gRPC listener must be an explicit private IP")
	}
	p := &peer{clientID: *id, commands: make(chan *v1.Command, 1), results: map[string]json.RawMessage{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /command", func(w http.ResponseWriter, r *http.Request) {
		var body json.RawMessage
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		cmd := &v1.Command{}
		if err := protojson.Unmarshal(body, cmd); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		stampPolicy(cmd)
		select {
		case p.commands <- cmd:
			w.WriteHeader(202)
		default:
			http.Error(w, "command queue occupied", http.StatusConflict)
		}
	})
	mux.HandleFunc("POST /discard-next", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.discard = true
		p.mu.Unlock()
		w.WriteHeader(204)
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		json.NewEncoder(w).Encode(map[string]interface{}{"streams": p.streams, "results": p.results, "dropped": p.dropped})
	})
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, p)
	go func() { log.Fatal(server.Serve(listener)) }()
	fmt.Println("isolated live probe ready; control=127.0.0.1:34444")
	log.Fatal((&http.Server{Addr: "127.0.0.1:34444", Handler: localControl(mux), ReadHeaderTimeout: 5 * time.Second}).ListenAndServe())
}
