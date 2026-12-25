//go:build !unix

package backend

import "io/fs"

// ownerOf finds no owner where files have none to pass on.
func ownerOf(fs.FileInfo) (uid, gid int, ok bool) { return 0, 0, false }
