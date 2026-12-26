package cli

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode"

	"satchel/internal/mesh"
	"satchel/internal/move"
	"satchel/internal/provider/vast"
	"satchel/internal/session"
	"satchel/internal/starts"
)

// maxDeviceName is more than any DNS name has.
const maxDeviceName = 260

// warnUnknown points out the session devices in the tailnet from which no agent
// that satchel started has proved itself, as a rented host can leave one behind.
// It is beside what the command is for, so it takes a few seconds at most and a
// failure is only said. rentals may be nil.
func (h home) warnUnknown(ctx context.Context, w io.Writer, list func(ctx context.Context) ([]mesh.SessionDevice, error),
	rentals move.Provider) {
	ctx, cancel := context.WithTimeout(ctx, straysWait)
	defer cancel()
	unknown, err := h.unknownDevices(ctx, list, rentals)
	if err != nil {
		what := "could not look for tailnet devices that satchel does not know"
		if len(unknown) > 0 {
			what = "some of the devices named below may be known"
		}
		fmt.Fprintf(w, "satchel: %s: %v\n", what, err)
	}
	for _, d := range unknown {
		fmt.Fprintf(w, "WARNING: the tailnet device %s (%s) has the tag of a session, but satchel knows no agent on it. "+
			"If you cannot explain it, remove it in the Tailscale admin console\n", plainName(d.Name), plainName(d.ID))
	}
}

// unknownDevices may return devices beside an error: it is then not known which of
// them are those of the sessions whose records it is about.
func (h home) unknownDevices(ctx context.Context, list func(ctx context.Context) ([]mesh.SessionDevice, error),
	rentals move.Provider) ([]mesh.SessionDevice, error) {
	all, err := list(ctx)
	// Before the starts are read: a command that is over by now has noted the
	// device there. One that still runs may be waiting for it.
	all = slices.DeleteFunc(all, func(d mesh.SessionDevice) bool {
		name := strings.TrimSuffix(strings.TrimPrefix(d.Hostname, containerName("")), "-incoming")
		return session.ValidName(name) == nil && h.locked(name)
	})
	if err != nil || len(all) == 0 {
		return nil, err
	}
	started, unread := h.starts.All()
	known := map[string]bool{}
	var there []vast.Instance
	asked := false
	for _, ofSession := range started {
		for _, st := range ofSession {
			if len(st.Devices) == 0 {
				continue
			}
			// The device of a machine that is gone should be gone too.
			if !starts.Here(st) && rentals != nil {
				if !asked {
					if there, err = rentals.List(ctx); err != nil {
						return nil, err
					}
					asked = true
				}
				if !slices.ContainsFunc(there, func(in vast.Instance) bool { return starts.Rented(in.ID, in.Label)(st) }) {
					continue
				}
			}
			for _, id := range st.Devices {
				known[id] = true
			}
		}
	}
	all = slices.DeleteFunc(all, func(d mesh.SessionDevice) bool { return known[d.ID] })
	if len(all) == 0 {
		return nil, unread
	}
	// A command that ended meanwhile may have deleted its device and then what was
	// noted of it. If this fails, a device too many is better than none.
	if now, err := list(ctx); err == nil {
		all = slices.DeleteFunc(all, func(d mesh.SessionDevice) bool {
			return !slices.ContainsFunc(now, func(still mesh.SessionDevice) bool { return still.ID == d.ID })
		})
	}
	return all, unread
}

// plainName makes a name that a stranger chose fit for a terminal.
func plainName(name string) string {
	if len(name) > maxDeviceName {
		name = name[:maxDeviceName] + "..."
	}
	return strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, name)
}
