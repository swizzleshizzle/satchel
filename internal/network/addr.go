package network

import (
	"net"
	"reflect"
)

// RemoteAddr returns the address of the other end of conn, and false if it has
// none, in which case the connection must be refused. gVisor's connections
// return nil once reset.
func RemoteAddr(conn net.Conn) (string, bool) { return AddrText(conn.RemoteAddr()) }

// AddrText is the text of an address that may be missing.
func AddrText(addr net.Addr) (string, bool) {
	if addr == nil {
		return "", false
	}
	// An interface can be non-nil and still hold a nil pointer.
	if v := reflect.ValueOf(addr); v.Kind() == reflect.Pointer && v.IsNil() {
		return "", false
	}
	return addr.String(), true
}
