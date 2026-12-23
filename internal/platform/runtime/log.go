package local

import "example.com/backend/internal/platform/runtime/safelog"

func InstallSafeLogger() {
	safelog.Install()
}
