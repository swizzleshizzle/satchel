package cli

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"

	"github.com/restic/chunker"

	"satchel/internal/backend"
	"satchel/internal/config"
	"satchel/internal/crypt"
	"satchel/internal/session"
	"satchel/internal/store"
)

// env is what a command needs from the installation.
type env struct {
	config     config.Config
	configPath string
	replicas   []backend.Backend
	store      *store.Store
	// domain gives a session's keys, having checked its name. It alone holds the
	// root key: fmt cannot redact one kept in an unexported field.
	domain func(name string) (crypt.Domain, error)
	// book says which snapshots count, sealed with keys that no agent gets.
	book session.Book
}

// confirmedFolder is where satchel's own folder has its notes of which snapshots count.
const confirmedFolder = "confirmed"

// loadEnv also warns, on errOut, of what in the config puts the user's data at
// risk. It is called once by each command.
func loadEnv(errOut io.Writer) (env, error) {
	dir := config.Dir()
	c, err := config.Load(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return env{}, fmt.Errorf("satchel is not set up here, run `satchel init` first: %w", err)
	}
	if err != nil {
		return env{}, err
	}
	path := config.Path(dir)
	// A store over no replicas would report every write as done.
	if len(c.Replicas) == 0 {
		return env{}, fmt.Errorf("%s has no replicas, so there is nowhere to keep data", path)
	}
	if c.ChunkerPol == 0 {
		return env{}, fmt.Errorf("chunker_pol is missing from %s: restore the line that was there, "+
			"for example from a backup. Do not make up a new value: with a different one everything would be stored again", path)
	}
	replicas, err := backend.Open(c.Replicas)
	if err != nil {
		return env{}, fmt.Errorf("open replicas: %w", err)
	}
	warnUnprotected(errOut, c.Replicas)
	root, err := crypt.LoadRoot(filepath.Join(dir, rootKeyName))
	if err != nil {
		return env{}, err
	}
	st := store.New(replicas, store.LimitsFor(c.Replicas), chunker.Pol(c.ChunkerPol))
	return env{
		config:     c,
		configPath: path,
		replicas:   replicas,
		store:      st,
		domain: func(name string) (crypt.Domain, error) {
			if err := session.ValidName(name); err != nil {
				return crypt.Domain{}, err
			}
			return crypt.SessionDomain(root, name), nil
		},
		book: session.Book{Store: st, Dir: filepath.Join(dir, confirmedFolder), Warn: func(line string) { fmt.Fprintln(errOut, line) }, Keys: func(name string) (crypt.Domain, error) {
			if err := session.ValidName(name); err != nil {
				return crypt.Domain{}, err
			}
			return crypt.HomeDomain(root, name), nil
		}},
	}, nil
}

// warnUnprotected warns of replicas that are reached without encryption. The
// secret key itself is never sent, only what is signed with it.
func warnUnprotected(w io.Writer, replicas []config.ReplicaConfig) {
	for _, r := range replicas {
		if r.Unprotected() {
			fmt.Fprintf(w, "WARNING: replica %q is reached over plain http://, so anyone on the way there can read the "+
				"access key ID and the names of what is stored, repeat a signed request while its signature is valid, "+
				"and change or hold back what is sent: use an https:// endpoint\n", r.Name)
		}
	}
}
