package move

import (
	"fmt"
	"slices"
	"strings"

	"satchel/internal/config"
	"satchel/internal/runtime"
)

// ReplicaTarget is where a container has this machine's local replicas, a number
// appended.
const ReplicaTarget = "/opt/satchel/replica-"

// ReplicasChanged is what to say when ContainerReplicas reports a change.
const ReplicasChanged = "The local replicas in the config are not the ones this container was made with, which it " +
	"goes on using; a new container is needed for the new ones."

// ContainerReplicas returns the replicas for the agent of a container that was
// made with these mounts. The folders it has were fixed then, so only limits and
// remote replicas follow the config; a local replica keeps its place and name but
// stays in the folder the container has. changed says that the config's local
// replicas are no longer the container's.
func ContainerReplicas(all []config.ReplicaConfig, mounts []runtime.Mount) (sent []config.ReplicaConfig, changed bool) {
	left := slices.DeleteFunc(slices.Clone(mounts), func(m runtime.Mount) bool {
		return !strings.HasPrefix(m.Target, ReplicaTarget)
	})
	take := func(i int) string {
		target := left[i].Target
		left = slices.Delete(left, i, i+1)
		return target
	}
	// The unchanged ones first, so that none of theirs is taken for another.
	targets := map[int]string{}
	for n, r := range all {
		i := slices.IndexFunc(left, func(m runtime.Mount) bool { return m.Source == r.Path })
		if r.Kind == "local" && i >= 0 {
			targets[n] = take(i)
		}
	}
	for n, r := range all {
		if r.Kind == "local" {
			target, same := targets[n]
			if !same {
				changed = true
				if len(left) == 0 {
					continue
				}
				target = take(0)
			}
			r.Path = target
		}
		sent = append(sent, r)
	}
	for i, m := range left {
		changed = true
		sent = append(sent, config.ReplicaConfig{Name: fmt.Sprintf("mounted-%d", i+1), Kind: "local", Path: m.Target})
	}
	return sent, changed
}
