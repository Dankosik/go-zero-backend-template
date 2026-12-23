package local

import (
	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/internal/platform/runtime/safelog"
)

func NewSafeLogWriter(inner logx.Writer) logx.Writer {
	return safelog.NewWriter(inner)
}

func InstallSafeLogger() {
	safelog.Install()
}
