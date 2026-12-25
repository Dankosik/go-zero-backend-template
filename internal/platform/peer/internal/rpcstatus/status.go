package rpcstatus

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func Public(err error) error {
	if err == nil {
		return nil
	}
	code := status.Code(err)
	if code == codes.Unknown {
		code = status.FromContextError(err).Code()
	}
	return status.Error(code, code.String())
}
