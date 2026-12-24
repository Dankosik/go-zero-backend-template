package identity

import (
	"context"
	"net"
)

func (t *Trust) SetDialContextForTest(dial func(context.Context, string, string) (net.Conn, error)) {
	t.transport.DialContext = dial
}
