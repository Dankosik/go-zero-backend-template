package rpcmeta

import (
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const ScopeName = "example.com/backend/internal/platform/peer"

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

type Method struct {
	Full    string
	Service string
	Name    string
}

func ParseFullMethod(fullMethod string) Method {
	trimmed := strings.TrimPrefix(fullMethod, "/")
	service, name, ok := strings.Cut(trimmed, "/")
	if !ok {
		return Method{Full: fullMethod, Name: trimmed}
	}
	return Method{Full: fullMethod, Service: service, Name: name}
}
