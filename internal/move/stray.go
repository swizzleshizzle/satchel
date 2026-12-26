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
	"satchel/internal/starts"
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

// Anothers reports whether a label shows that the machine was not rented for the
// session: it names another one, or is none of satchel's. One that is missing
// shows nothing.
func Anothers(label, name string) bool {
	if owner, ok := LabelSession(label); ok {
		return owner != name
	}
	return label != "" && !strings.HasPrefix(label, labelPrefix)
}

// Held returns the sessions whose lease names an instance, by instance. They can
// be several, as a rented host can write any number in its own. It fails if
// any lease cannot be read: the machine it names must not look left over.
func Held(ctx context.Context, names []string, leases Leases) (map[int64][]string, error) {
	held := map[int64][]string{}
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
			held[id] = append(held[id], name)
		}
	}
	return held, nil
}

var _ Leases = Stored{}

// WarnStrays prints a line for each rented machine of satchel's that no session
// holds.
func WarnStrays(w io.Writer, all []vast.Instance, held map[int64][]string) {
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
// works any more. holder is who its lease names. That a rented host can have
// written, so the command that ends a machine is only named outright for one that
// home noted as rented for the session.
func WayOut(known *starts.Store, holder, name string) string {
	id := strings.TrimPrefix(holder, "vast:")
	all, err := known.Of(name)
	if err == nil && slices.ContainsFunc(all, func(st starts.Start) bool { return st.Holder == holder }) {
		return forceOut(id, name)
	}
	return fmt.Sprintf("The lease of %[1]q names instance %[2]s, but satchel has no record of starting that machine for it, so "+
		"it may be another's: look in the Vast console for the one that the session is on, whose label starts with %[3]s%[1]s-. "+
		"If its agent cannot be reached for good, end it there, which loses the work since the last snapshot; "+
		"`satchel up %[1]s --take-over` then starts that snapshot here. If instance %[2]s has such a label, "+
		"`satchel destroy %[2]s --force` ends it too", name, id, labelPrefix)
}

func forceOut(id, name string) string {
	return fmt.Sprintf("If its agent cannot be reached for good, `satchel destroy %s --force` ends the machine and "+
		"loses the work since the last snapshot; `satchel up %s --take-over` then starts that snapshot here", id, name)
}

// DestroyStray ends a rented machine of satchel's that no session holds, or with
// force also one that does. It is satchel's if home noted its start or its label
// says so, as a label can be changed in Vast. Not even that ends one that was rented for a session
// if the lease of another names it: the other's host may have written that, to
// have it ended.
func (m *Mover) DestroyStray(ctx context.Context, id int64, held map[int64][]string, force bool) error {
	names := held[id]
	all, err := m.Provider.List(ctx)
	if err != nil {
		return m.clean(err)
	}
	i := slices.IndexFunc(all, func(in vast.Instance) bool { return in.ID == id })
	if i < 0 {
		return fmt.Errorf("there is no instance %d", id)
	}
	var owners []string // more than one only if the label and home's record differ
	if owner, ok := LabelSession(all[i].Label); ok {
		owners = append(owners, owner)
	}
	recorded, unread := m.Starts.All()
	for name, of := range recorded {
		if slices.ContainsFunc(of, starts.Rented(id, all[i].Label)) {
			owners = append(owners, name)
		}
	}
	if len(owners) == 0 && !strings.HasPrefix(all[i].Label, labelPrefix) {
		return errors.Join(fmt.Errorf("instance %d was not rented by satchel: its label is %q, and there is no record of "+
			"starting it. If it is to go, end it in the Vast console", id, all[i].Label), unread)
	}
	for _, owner := range owners {
		for _, name := range names {
			if name != owner {
				return fmt.Errorf("instance %d was rented for session %q, but the lease of session %q names it, which only a "+
					"mistake or the machine that %[3]q is on can have written. Nothing was destroyed: if instance %[1]d is to go, "+
					"end it in the Vast console, and look there for the machine labelled %[4]s%[3]s-..., which may be billing",
					id, owner, name, labelPrefix)
			}
		}
	}
	if len(names) > 0 && !force {
		return fmt.Errorf("session %q runs on instance %d: `satchel move %s --to local` brings it back. %s",
			names[0], id, names[0], forceOut(strconv.FormatInt(id, 10), names[0]))
	}
	for _, name := range names {
		m.say("Session %q is on instance %d: its work since its last snapshot is lost.", name, id)
	}
	if err := m.destroy(ctx, id, all[i].Label); err != nil {
		return m.clean(err)
	}
	for _, name := range names {
		m.say("`satchel up %s --take-over` starts the last snapshot here.", name)
	}
	return nil
}
