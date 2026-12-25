package move

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"satchel/internal/backend"
	"satchel/internal/provider/vast"
	"satchel/internal/session"
)

// A machine that lost power during a move can leave a rented one behind. It is
// only ever pointed out: another move may be using what looks left over.

// labelPrefix starts the label of every machine satchel rents.
const labelPrefix = "satchel-"

var rentedLabel = regexp.MustCompile(`^` + labelPrefix + `(.+)-[0-9a-f]{8}$`)

// LabelSession returns the session that a machine with this label was rented
// for. The label is from Vast, and the name becomes a file's.
func LabelSession(label string) (name string, ok bool) {
	m := rentedLabel.FindStringSubmatch(label)
	if m == nil || session.ValidName(m[1]) != nil {
		return "", false
	}
	return m[1], true
}

// Held returns the instance each rented session is on, by instance. It fails if
// any lease cannot be read: the machine it names must not look left over.
func Held(ctx context.Context, names []string, leases Leases) (map[int64]string, error) {
	held := map[int64]string{}
	for _, name := range names {
		l, err := leases.Get(ctx, name)
		if errors.Is(err, backend.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if number, rented := strings.CutPrefix(l.Holder, "vast:"); rented {
			id, err := strconv.ParseInt(number, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("the lease of %q: %w", name, err)
			}
			held[id] = name
		}
	}
	return held, nil
}

var _ Leases = Stored{}

// WarnStrays prints a line for each rented machine of satchel's that no session
// holds.
func WarnStrays(w io.Writer, all []vast.Instance, held map[int64]string) {
	for _, in := range all {
		if _, ok := held[in.ID]; ok || !strings.HasPrefix(in.Label, labelPrefix) {
			continue
		}
		label := strings.Map(func(r rune) rune {
			if unicode.IsPrint(r) {
				return r
			}
			return ' '
		}, in.Label)
		// A terminal that is gone must not stop the command.
		_, _ = fmt.Fprintf(w, "WARNING: rented machine %d (%s, $%.3f/hr) belongs to no session and is still billing: "+
			"`satchel destroy %d` ends it\n", in.ID, label, in.DPH, in.ID)
	}
}

// WayOut says how to end a rented machine that a session is on when nothing else
// works any more.
func WayOut(id, name string) string {
	return fmt.Sprintf("If its agent cannot be reached for good, `satchel destroy %s --force` ends the machine and "+
		"loses the work since the last snapshot; `satchel up %s --take-over` then starts that snapshot here", id, name)
}

// DestroyStray ends a rented machine of satchel's that no session holds, or with
// force also one that does.
func (m *Mover) DestroyStray(ctx context.Context, id int64, held map[int64]string, force bool) error {
	name, isHeld := held[id]
	if isHeld && !force {
		return fmt.Errorf("session %q runs on instance %d: `satchel move %s --to local` brings it back. %s",
			name, id, name, WayOut(strconv.FormatInt(id, 10), name))
	}
	all, err := m.Provider.List(ctx)
	if err != nil {
		return m.clean(err)
	}
	i := slices.IndexFunc(all, func(in vast.Instance) bool { return in.ID == id })
	switch {
	case i < 0:
		return fmt.Errorf("there is no instance %d", id)
	case !strings.HasPrefix(all[i].Label, labelPrefix):
		return fmt.Errorf("instance %d was not rented by satchel: its label is %q", id, all[i].Label)
	}
	if isHeld {
		m.say("Session %q is on instance %d: its work since its last snapshot is lost.", name, id)
	}
	if err := m.destroy(ctx, id, all[i].Label); err != nil {
		return m.clean(err)
	}
	if isHeld {
		m.say("`satchel up %s --take-over` starts the last snapshot here.", name)
	}
	return nil
}
