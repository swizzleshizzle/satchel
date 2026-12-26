//go:build !linux

package backend

import "context"

// Space does not know the disk here.
func (l *Local) Space(context.Context) (s Space, known bool, err error) { return Space{}, false, nil }
