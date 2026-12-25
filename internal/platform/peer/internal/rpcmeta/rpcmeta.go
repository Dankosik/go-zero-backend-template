package rpcmeta

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func PublicStatus(err error) error {
	if err == nil {
		return nil
	}
	code := status.Code(err)
	if code == codes.Unknown {
		code = status.FromContextError(err).Code()
	}
	return status.Error(code, code.String())
}
