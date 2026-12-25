package backend

import (
	"fmt"

	"satchel/internal/config"
)

// Open returns a backend for each replica, in the order given. Names must be
// present and distinct because storage caps are looked up by name.
func Open(rcs []config.ReplicaConfig) ([]Backend, error) {
	backends := make([]Backend, 0, len(rcs))
	seen := make(map[string]bool, len(rcs))
	for i, rc := range rcs {
		if rc.Name == "" {
			return nil, fmt.Errorf("replica %d has no name", i+1)
		}
		if seen[rc.Name] {
			return nil, fmt.Errorf("replica %q is configured twice", rc.Name)
		}
		seen[rc.Name] = true
		b, err := open(rc)
		if err != nil {
			return nil, err
		}
		backends = append(backends, b)
	}
	return backends, nil
}

func open(rc config.ReplicaConfig) (Backend, error) {
	switch rc.Kind {
	case "s3":
		s, err := NewS3(rc)
		if err != nil {
			// Returning s would put a nil *S3 in a non-nil Backend.
			return nil, err
		}
		return s, nil
	case "local":
		if rc.Path == "" {
			return nil, fmt.Errorf("replica %q: path is empty", rc.Name)
		}
		return NewLocal(rc.Name, rc.Path), nil
	default:
		return nil, fmt.Errorf("replica %q: unknown kind %q: want \"s3\" or \"local\"", rc.Name, rc.Kind)
	}
}
