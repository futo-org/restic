package rest

import (
	"context"
	"net"
	"net/http/httptrace"
	"sync/atomic"
)

// resetOnCancel returns a context for an upload that resets its connection
// instead of closing it once parent is cancelled. A closed connection still
// delivers what its socket buffers hold, up to several MiB, and a server that
// limits the upload rate then spends it on an upload nobody waits for. TLS
// connections are only closed, as they can carry other HTTP/2 streams.
func resetOnCancel(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))

	var conn atomic.Pointer[net.TCPConn]
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if tcp, ok := info.Conn.(*net.TCPConn); ok {
				conn.Store(tcp)
			}
		},
	})

	stop := context.AfterFunc(parent, func() {
		if tcp := conn.Load(); tcp != nil {
			_ = tcp.SetLinger(0)
		}
		cancel()
	})
	return ctx, func() {
		stop()
		cancel()
	}
}
