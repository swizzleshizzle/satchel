package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"satchel/internal/compat"
	"satchel/internal/job"
	"satchel/internal/snapshot"
)

// The control API.

// factsTimeout is below the client's own limit, so that it hears why.
const factsTimeout = 25 * time.Second

// Gate says whether the sender of a request may control the agent.
type Gate func(r *http.Request) bool

// access is a Gate that can also say that it could not tell, which is no answer
// either way.
type access func(r *http.Request) (allowed bool, err error)

// handler serves the API to those gate lets through.
func (s *Server) handler(gate Gate) http.Handler {
	return s.guarded(func(r *http.Request) (bool, error) { return gate(r), nil })
}

func (s *Server) guarded(may access) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		writeReply(w, http.StatusOK, s.status())
	})
	mux.HandleFunc("POST "+provePath, s.handleProve)
	mux.HandleFunc("GET /v1/facts", s.handleFacts)
	mux.HandleFunc("POST /v1/configure", s.handleConfigure)
	mux.HandleFunc("GET /v1/secrets", s.needConfigured(s.handleFetchSecrets))
	for path, h := range map[string]http.HandlerFunc{
		"/v1/secrets":    s.handleSecrets,
		"/v1/restore":    s.handleRestore,
		"/v1/snapshot":   s.handleSnapshot,
		"/v1/promote":    s.handlePromote,
		"/v1/job/start":  s.handleStart,
		"/v1/job/resume": s.handleResume,
		"/v1/job/stop":   s.handleStop,
	} {
		mux.HandleFunc("POST "+path, s.needConfigured(h))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch allowed, err := may(r); {
		case err != nil:
			// The caller may well be allowed, so it is told to try again.
			writeReply(w, http.StatusServiceUnavailable, Failure{Message: "could not check who is asking"})
			return
		case !allowed:
			writeReply(w, http.StatusForbidden, Failure{Message: "not allowed to control this agent"})
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// needConfigured answers before the request is looked at.
func (s *Server) needConfigured(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.configured() == nil {
			s.refuse(w, http.StatusConflict, ErrNotConfigured)
			return
		}
		h(w, r)
	}
}

// refuse answers with err. code is used unless err says that the request came
// at the wrong time.
func (s *Server) refuse(w http.ResponseWriter, code int, err error) {
	for _, conflict := range []error{ErrNotConfigured, ErrBusy, errOtherSession, errClosing, errRestoreNeeded, job.ErrRunning, job.ErrNoJob} {
		if errors.Is(err, conflict) {
			code = http.StatusConflict
		}
	}
	writeReply(w, code, s.failure(err))
}

// decode reads a body of at most limit bytes into v, and answers if it cannot.
// The decoder's own message is not passed on: it may quote a key.
func (s *Server) decode(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit)).Decode(v)
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		s.refuse(w, http.StatusRequestEntityTooLarge, fmt.Errorf("the request is larger than %d bytes", limit))
	case err != nil:
		s.refuse(w, http.StatusBadRequest, errors.New("the request is not the JSON expected"))
	}
	return err == nil
}

// done answers a request that has been carried out, or says why it was not.
func (s *Server) done(w http.ResponseWriter, code int, err error) {
	if err != nil {
		s.refuse(w, http.StatusInternalServerError, err)
		return
	}
	writeReply(w, code, struct{}{})
}

// handleSnapshot starts a save; its result is in the status.
func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	var req snapshotRequest
	if r.ContentLength != 0 && !s.decode(w, r, maxBody, &req) {
		return
	}
	s.done(w, http.StatusAccepted, s.snapshotNow(req.ReadBack))
}

// handleRestore takes only a pinned snapshot: which one is the newest is nothing
// that the storage can be asked, as a past host can add some.
func (s *Server) handleRestore(w http.ResponseWriter, r *http.Request) {
	var ref snapshot.Ref
	if !s.decode(w, r, maxBody, &ref) {
		return
	}
	if !ref.Pinned() {
		s.refuse(w, http.StatusBadRequest, errors.New("the request does not say which snapshot to restore"))
		return
	}
	s.done(w, http.StatusAccepted, s.restore(ref))
}

type arrivedKey struct{}

// arrivedAt notes with each connection to n what the proof is tied to on it.
func arrivedAt(n Node) func(ctx context.Context, conn net.Conn) context.Context {
	return func(ctx context.Context, conn net.Conn) context.Context {
		peer, ok := n.ProofPeer(conn)
		if !ok {
			return ctx
		}
		return context.WithValue(ctx, arrivedKey{}, peer)
	}
}

// handleProve shows home that this is the agent it started. The address the
// question arrived at, or whatever the network has for it, is part of the answer, so an impostor cannot use it.
func (s *Server) handleProve(w http.ResponseWriter, r *http.Request) {
	var req proofRequest
	if !s.decode(w, r, maxBody, &req) {
		return
	}
	peer, _ := r.Context().Value(arrivedKey{}).(string)
	answer, err := s.proof.Answer(req.Nonce, peer)
	if err != nil {
		s.refuse(w, http.StatusBadRequest, err)
		return
	}
	writeReply(w, http.StatusOK, proofReply{answer})
}

func (s *Server) handleConfigure(w http.ResponseWriter, r *http.Request) {
	var wire wireSettings
	if !s.decode(w, r, maxBody, &wire) {
		return
	}
	settings, err := wire.settings()
	if err == nil {
		err = s.configure(settings)
	}
	if err != nil {
		s.refuse(w, http.StatusBadRequest, err)
		return
	}
	writeReply(w, http.StatusOK, struct{}{})
}

func (s *Server) handleSecrets(w http.ResponseWriter, r *http.Request) {
	var req secretsRequest
	if !s.decode(w, r, maxSecretsBody, &req) {
		return
	}
	// A restore would write over them. Holding opGate keeps one from starting
	// while they are written.
	s.opGate.Lock()
	defer s.opGate.Unlock()
	if s.status().State == stateRestoring {
		s.refuse(w, http.StatusConflict, ErrBusy)
		return
	}
	c := s.configured()
	inMemory, err := secretsInMemory(c.Holder)
	if err == nil {
		err = checkSecrets(s.Root, s.ShmDir, c.SecretFiles, req.Files)
	}
	if err != nil {
		s.refuse(w, http.StatusBadRequest, err)
		return
	}
	if inMemory {
		err = writeSecrets(s.Root, s.ShmDir, req.Files)
	} else {
		err = storeSecrets(s.Root, req.Files)
	}
	s.done(w, http.StatusOK, err)
}

// handleFetchSecrets hands over the files that the settings list, and no others.
func (s *Server) handleFetchSecrets(w http.ResponseWriter, _ *http.Request) {
	files, err := readSecrets(s.Root, s.ShmDir, s.configured().SecretFiles)
	if err != nil {
		s.refuse(w, http.StatusInternalServerError, err)
		return
	}
	writeReply(w, http.StatusOK, secretsRequest{files})
}

func (s *Server) handlePromote(w http.ResponseWriter, r *http.Request) {
	var req promoteRequest
	if !s.decode(w, r, maxBody, &req) {
		return
	}
	if !validHostname.MatchString(req.Hostname) {
		s.refuse(w, http.StatusBadRequest, fmt.Errorf("%q is not a hostname", req.Hostname))
		return
	}
	s.done(w, http.StatusOK, s.rename(r.Context(), req.Hostname))
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	var spec job.Spec
	if !s.decode(w, r, maxBody, &spec) {
		return
	}
	if len(spec.Command) == 0 {
		s.refuse(w, http.StatusBadRequest, errors.New("empty command"))
		return
	}
	s.done(w, http.StatusOK, s.startJob(func() error { return s.jobs.Start(spec) }))
}

func (s *Server) handleResume(w http.ResponseWriter, _ *http.Request) {
	s.done(w, http.StatusOK, s.startJob(s.jobs.Resume))
}

func (s *Server) handleStop(w http.ResponseWriter, r *http.Request) {
	var req stopRequest
	if r.ContentLength != 0 && !s.decode(w, r, maxBody, &req) {
		return
	}
	if len(req.ID) > maxStopID {
		s.refuse(w, http.StatusBadRequest, fmt.Errorf("the stop's ID is longer than %d bytes", maxStopID))
		return
	}
	done, err := s.stopJob(req.ID)
	switch {
	case err != nil:
		s.refuse(w, http.StatusInternalServerError, err)
	case done != nil:
		writeReply(w, http.StatusOK, stopReply{done})
	default:
		writeReply(w, http.StatusAccepted, stopReply{})
	}
}

func (s *Server) handleFacts(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), factsTimeout)
	defer cancel()
	cpuinfo, err := os.Open(s.cpuinfo)
	if err != nil {
		s.refuse(w, http.StatusInternalServerError, err)
		return
	}
	defer cpuinfo.Close()
	facts, err := compat.Collect(ctx, s.run, cpuinfo)
	if err != nil {
		s.refuse(w, http.StatusInternalServerError, err)
		return
	}
	writeReply(w, http.StatusOK, facts)
}
