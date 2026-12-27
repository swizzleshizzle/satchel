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
	case AzureKind, "s3", "local":
		if err := foreign(rc); err != nil {
			return nil, err
		}
	}
	switch rc.Kind {
	case AzureKind:
		a, err := NewAzure(rc)
		if err != nil {
			return nil, err // as below
		}
		return a, nil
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
		return nil, fmt.Errorf("replica %q: unknown kind %q: want \"s3\", \"azure-blob\" or \"local\"", rc.Name, rc.Kind)
	}
}

// foreign refuses settings that another kind of replica has, which would
// otherwise be ignored.
func foreign(rc config.ReplicaConfig) error {
	s3 := []struct{ key, value string }{
		{"bucket", rc.Bucket}, {"access_key", rc.AccessKey}, {"secret_key", rc.SecretKey}, {"region", rc.Region},
	}
	azure := []struct{ key, value string }{
		{"account", rc.Account}, {"container", rc.Container}, {"account_key", rc.AccountKey},
	}
	others := azure
	if rc.Kind == AzureKind {
		others = s3
	}
	for _, o := range others {
		if o.value != "" {
			return fmt.Errorf("replica %q: a replica of kind %q has no %s", rc.Name, rc.Kind, o.key)
		}
	}
	return nil
}
