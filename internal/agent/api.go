package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"unicode"

	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/envdiff"
	"satchel/internal/job"
	"satchel/internal/snapshot"
	"satchel/internal/store"
)

// What the agent and its client say to each other.

// MaxSecretSize is the most that one secret file may hold.
const MaxSecretSize = 1 << 20

const (
	controlPort = "7777"

	maxSecretFiles = config.MaxSecretFiles
	maxSecretSize  = MaxSecretSize
	// maxSecretsBody holds that many files of that size in base64, with their
	// paths; maxBody is for every other request.
	maxSecretsBody = maxSecretFiles*(maxSecretSize/3*4+8<<10) + 1<<10
	maxBody        = 64 << 10
	maxAuthKey     = 1 << 10
	maxStopID      = 64
	maxProofReply  = 1 << 10

	provePath = "/v1/prove"

	// The states of an agent.
	stateIdle         = "idle" // nothing has been restored or saved since it started
	stateRestoring    = "restoring"
	stateSnapshotting = "snapshotting"
	stateStopping     = "stopping"
	stateReady        = "ready"
	stateError        = "error"
)

// Settings is what the home machine tells an agent about its session. It holds
// keys, so it is kept in memory only.
type Settings struct {
	Session string
	// Domain has the session's keys only. The root key never leaves home.
	Domain        crypt.Domain
	ChunkerPol    uint64
	Replicas      []config.ReplicaConfig
	BaseImage     string
	AllowedLogins []string
	// NewSession is set for a session that has never been saved.
	NewSession bool
	// Holder says which copy the agent is, as the lease would name it: "local"
	// or "vast:<id>". Status echoes it, as copies are otherwise alike, and it
	// decides where secret files are kept.
	Holder string
	// ForwardPorts are the tailnet ports passed on to localhost. nil means the
	// default ones, an empty list none.
	ForwardPorts []int
	// SecretFiles are the user's own secrets, by clean absolute path, which are
	// kept out of snapshots as the built-in credentials are.
	SecretFiles []string
}

// Format keeps the keys out of logs and error messages.
func (s Settings) Format(f fmt.State, _ rune) { fmt.Fprintf(f, "agent.Settings(%q)", s.Session) }

type wireDomain struct {
	Enc []byte `json:"enc"`
	ID  []byte `json:"id"`
}

type wireSettings struct {
	Session       string                 `json:"session"`
	Domain        wireDomain             `json:"domain"`
	ChunkerPol    uint64                 `json:"chunkerPol"`
	Replicas      []config.ReplicaConfig `json:"replicas"`
	BaseImage     string                 `json:"baseImage"`
	AllowedLogins []string               `json:"allowedLogins"`
	NewSession    bool                   `json:"newSession"`
	ForwardPorts  []int                  `json:"forwardPorts"`
	Holder        string                 `json:"holder,omitempty"`
	SecretFiles   []string               `json:"secretFiles"`
}

func (s Settings) wire() wireSettings {
	return wireSettings{
		Session:    s.Session,
		Domain:     wireDomain{Enc: s.Domain.Enc[:], ID: s.Domain.IDKey[:]},
		ChunkerPol: s.ChunkerPol, Replicas: s.Replicas, BaseImage: s.BaseImage,
		AllowedLogins: s.AllowedLogins, NewSession: s.NewSession, ForwardPorts: s.ForwardPorts, Holder: s.Holder,
		SecretFiles: s.SecretFiles,
	}
}

func (w wireSettings) settings() (Settings, error) {
	s := Settings{
		Session: w.Session, ChunkerPol: w.ChunkerPol, Replicas: w.Replicas, BaseImage: w.BaseImage,
		AllowedLogins: w.AllowedLogins, NewSession: w.NewSession, ForwardPorts: w.ForwardPorts, Holder: w.Holder,
		SecretFiles: w.SecretFiles,
	}
	if len(w.Domain.Enc) != len(s.Domain.Enc) || len(w.Domain.ID) != len(s.Domain.IDKey) {
		return Settings{}, errors.New("domain: each key must be 32 bytes")
	}
	copy(s.Domain.Enc[:], w.Domain.Enc)
	copy(s.Domain.IDKey[:], w.Domain.ID)
	return s, nil
}

// SecretFile is a file that is sent to the session by itself, as no snapshot
// holds it. A rented machine keeps it in memory, the user's own on disk.
type SecretFile struct {
	Path string      `json:"path"`
	Mode fs.FileMode `json:"mode"` // not applied: only the owner may read a secret
	Data []byte      `json:"data"`
	// UID and GID are who it belongs to. In memory it is the agent's, so of one
	// that comes from there they are NoOwner.
	UID int `json:"uid"`
	GID int `json:"gid"`
}

// NoOwner is the UID and GID of a file whose owner the agent does not know.
const NoOwner = -1

// secretsRequest is also the reply to who asks for them, who reads it as a
// secretsReply.
type secretsRequest struct {
	Files []SecretFile `json:"files"`
}

type secretsReply struct {
	Files secretList `json:"files"`
}

// secretList stops decoding at the most files there can be. A reply of the size
// allowed can list millions of empty ones, which take far more memory.
type secretList []SecretFile

// UnmarshalJSON implements json.Unmarshaler.
func (l *secretList) UnmarshalJSON(data []byte) error {
	*l = nil
	if string(data) == "null" {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if start, err := dec.Token(); err != nil || start != json.Delim('[') {
		return errors.Join(errors.New("the secret files are not a list"), err)
	}
	for dec.More() {
		if len(*l) == maxSecretFiles {
			return fmt.Errorf("the agent sent more than %d secret files", maxSecretFiles)
		}
		var f SecretFile
		if err := dec.Decode(&f); err != nil {
			return err
		}
		*l = append(*l, f)
	}
	return nil
}

// proofRequest asks the agent to prove which one it is. See package proof.
type proofRequest struct {
	Nonce []byte `json:"nonce"`
}

type proofReply struct {
	Proof []byte `json:"proof"`
}

// snapshotRequest may be missing, and an agent from before it ignores it.
type snapshotRequest struct {
	ReadBack bool `json:"readBack"` // see store.ReadBack
}

type stopRequest struct {
	ID string `json:"id"`
}

type stopReply struct {
	Done *Stopped `json:"done"` // set if the stop asked about is over
}

type rekeyReply struct {
	Joined bool `json:"joined"`
}

type promoteRequest struct {
	Hostname string `json:"hostname"`
}

// Status is what an agent is doing.
type Status struct {
	NeedsRestore bool   `json:"needsRestore"`
	State        string `json:"state"`
	Snapshot     string `json:"snapshot"` // the one last saved or restored
	// Digest pins Snapshot, as in a snapshot.Ref. An agent forgets it when it is
	// started again.
	Digest   string     `json:"digest,omitempty"`
	Error    *Failure   `json:"error"` // why the state is "error"
	Job      job.Status `json:"job"`
	Stop     *Stopped   `json:"stop"` // how the last stop ended, once it has
	Session  string     `json:"session"`
	Hostname string     `json:"hostname"`
	Holder   string     `json:"holder,omitempty"` // of the Settings; "" if never told
	// NotSaved are the files that Snapshot lacks, as they hold a secret of the agent's.
	NotSaved []string `json:"notSaved,omitempty"`
	// JobRuns counts the jobs started since the agent did.
	JobRuns int `json:"jobRuns,omitempty"`
	// LeftOut is how many bytes a restore did not also copy to the replicas on this
	// machine, for lack of room.
	LeftOut int64 `json:"leftOutBytes,omitempty"`
	// ReadBack is what the last save found in the storage, or nil if it did not
	// read what is there: it was not asked to, or the agent is from before that.
	ReadBack *ReadBack `json:"readBack,omitempty"`
}

// ReadBack is a store.Reading on its way through the API.
type ReadBack struct {
	Repaired int64    `json:"repaired"`
	Failed   int64    `json:"failed"`
	Why      *Failure `json:"why,omitempty"` // of the first that failed
}

// Notes tells the user what was found, a line each. There are none if all is well.
func (r *ReadBack) Notes() []string {
	if r == nil {
		return nil
	}
	var notes []string
	if r.Repaired > 0 {
		notes = append(notes, fmt.Sprintf("Damaged copies in the storage that were repaired: %d. If you rented from someone you don't trust, "+
			"they may have done the damage: replace the storage key", r.Repaired))
	}
	if r.Failed > 0 {
		notes = append(notes, fmt.Sprintf("WARNING: copies in the storage that could not be checked or repaired: %d. A restore may fail. "+
			"The first: %v", r.Failed, r.Why.Err()))
	}
	return notes
}

// Saved is the snapshot last saved or restored, with what is in it.
func (st Status) Saved() snapshot.Ref { return snapshot.Ref{ID: st.Snapshot, Digest: st.Digest} }

// maxNotSaved is how many files a warning names.
const maxNotSaved = 20

// NotSavedWarning tells the user which files the snapshot lacks, or is "" if none.
func (st Status) NotSavedWarning() string {
	if len(st.NotSaved) == 0 {
		return ""
	}
	names, more := st.NotSaved, ""
	if len(names) > maxNotSaved {
		names, more = names[:maxNotSaved], fmt.Sprintf(" and %d more", len(names)-maxNotSaved)
	}
	return fmt.Sprintf("WARNING: the snapshot lacks %s%s: each holds a secret of the agent's own, as when a program writes "+
		"its environment to a file. If you need more of what is in there, keep that in another file",
		strings.Join(names, ", "), more)
}

// Stopped is the result of a stop.
type Stopped struct {
	ID         string   `json:"id"` // the one its request gave
	WasRunning bool     `json:"wasRunning"`
	Error      *Failure `json:"error"`
}

// Failure is an error on its way through the API.
type Failure struct {
	Message string `json:"error"`
	Kind    string `json:"kind,omitempty"`
}

// The errors that a caller tells apart.
var kinds = []struct {
	name string
	err  error
}{
	{"storage_limit", store.ErrStorageLimit},
	{"corrupt", store.ErrCorrupt},
	{"no_space", store.ErrNoSpace},
	{"stop_timeout", job.ErrStopTimeout},
	{"not_saved", job.ErrNotSaved},
	{"no_snapshot", snapshot.ErrNoSnapshot},
	{"busy", envdiff.ErrBusy},
	{"job_running", job.ErrRunning},
	{"no_job", job.ErrNoJob},
	{"operation_running", ErrBusy},
	{"not_configured", ErrNotConfigured},
}

func kindOf(err error) string {
	for _, k := range kinds {
		if errors.Is(err, k.err) {
			return k.name
		}
	}
	return ""
}

// Err returns f as an error that matches, with errors.Is, what it matched in the
// agent. It is nil if f is.
func (f *Failure) Err() error {
	if f == nil {
		return nil
	}
	e := &remoteError{message: clean(f.Message)}
	for _, k := range kinds {
		if f.Kind == k.name {
			e.kind = k.err
		}
	}
	return e
}

type remoteError struct {
	message string
	kind    error
}

func (e *remoteError) Error() string { return e.message }
func (e *remoteError) Unwrap() error { return e.kind }

const maxMessage = 1000

// clean makes text from the other end fit to print: short, and unable to steer
// a terminal.
func clean(text string) string {
	if len(text) > maxMessage {
		text = text[:maxMessage] + "..."
	}
	return strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, text)
}
