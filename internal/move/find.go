package move

import (
	"context"
	"errors"
	"fmt"

	"satchel/internal/agent"
)

// A session's agent is called satchel-<name>. Until a move has given it that
// name it is called satchel-<name>-incoming, and a move that could not leaves it
// so. An agent proves with the secret of its start on which machine it is, so a
// client for one copy hears no other; that it also says so itself is only looked
// at to tell whether it was ever configured.

// Named is what finding an agent and giving it its name takes.
type Named interface {
	Status(ctx context.Context) (agent.Status, error)
	Promote(ctx context.Context, hostname string) error
}

// Find returns the agent of the copy that holder has, and the hostname that it
// answers to. Under the session's own name an agent that was never told which
// copy it is passes too, as does any if holder is "", which means unknown; under
// the other only the very one does, as a move's new agent is there as well.
func Find[A Named](ctx context.Context, agents func(hostname, holder string) A, name, holder string) (
	a A, hostname string, st agent.Status, err error) {
	own := containerName(name)
	var missed []error
	for _, h := range []string{own, own + incoming} {
		a = agents(h, holder)
		st, err = a.Status(ctx)
		switch {
		case err != nil:
			missed = append(missed, fmt.Errorf("%s: %w", h, err))
		case holder != "" && st.Holder == holder, h == own && (holder == "" || st.Holder == ""):
			return a, h, st, nil
		default:
			missed = append(missed, fmt.Errorf("%s is answered by another copy of the session (%q, not %q)", h, st.Holder, holder))
		}
	}
	var none A
	return none, "", agent.Status{}, errors.Join(missed...)
}

// Adopt gives the agent that Find found under the other name the session's own.
// forget deletes whatever tailnet device still holds that.
func Adopt[A Named](ctx context.Context, agents func(hostname, holder string) A, name, holder string,
	forget func(ctx context.Context, hostname string) error) error {
	own := containerName(name)
	if err := forget(ctx, own); err != nil {
		return err
	}
	if err := agents(own+incoming, holder).Promote(ctx, own); err != nil {
		return err
	}
	return answersAs(ctx, agents, own, holder)
}

// answersAs makes sure that it is the holder's agent that has the name: a
// rename to a name that another still has looks done to the one who asked.
func answersAs[A Named](ctx context.Context, agents func(hostname, holder string) A, own, holder string) error {
	st, err := agents(own, holder).Status(ctx)
	if err != nil {
		return err
	}
	if st.Holder != holder {
		return fmt.Errorf("another machine still answers as %s", own)
	}
	return nil
}

// locate is Find and Adopt at the start of a move, which needs the session under
// its own name: the new agent takes the other.
func (m *Mover) locate(ctx context.Context, name, holder string) (AgentAPI, error) {
	var a AgentAPI
	var hostname string
	err := m.retry(ctx, func() (err error) {
		a, hostname, _, err = Find(ctx, m.Agents, name, holder)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("reach the session's agent: %w", err)
	}
	if hostname == containerName(name) {
		return a, nil
	}
	m.say("The session was never given its name on the tailnet; doing that now...")
	if err := Adopt(ctx, m.Agents, name, holder, m.Mesh.DeleteDeviceByHostname); err != nil {
		return nil, fmt.Errorf("give the session its name: %w", err)
	}
	return m.Agents(containerName(name), holder), nil
}

// promote gives a new agent the session's name, once its lease has moved.
func (m *Mover) promote(ctx context.Context, p *patience, name, holder string) error {
	own := containerName(name)
	m.say("Giving the session its name on the tailnet...")
	return m.persist(ctx, p, "give the session its name", agentRefused, func(ctx context.Context) error {
		// A client that has been told the new name would ask whoever has it.
		if a := m.Agents(own+incoming, holder); answers(ctx, a) {
			if err := a.Promote(ctx, own); err != nil {
				return err
			}
		}
		return answersAs(ctx, m.Agents, own, holder)
	})
}

func answers(ctx context.Context, a Named) bool {
	_, err := a.Status(ctx)
	return err == nil
}

// keptName is the error for a session that was not renamed, as the old device
// could not be deleted.
func keptName(own string, err error) error {
	return fmt.Errorf("delete the old tailnet device %s: the session stays reachable as %s%s until the next satchel "+
		"command for it gives it its name: %w", own, own, incoming, err)
}

// whereIs says, for an error, which name a session's agent can be reached by.
func (m *Mover) whereIs(ctx context.Context, name, holder string) string {
	if _, hostname, _, err := Find(ctx, m.Agents, name, holder); err == nil {
		return "answers as " + hostname
	}
	return fmt.Sprintf("answers neither as %s nor as %s%s", containerName(name), containerName(name), incoming)
}
