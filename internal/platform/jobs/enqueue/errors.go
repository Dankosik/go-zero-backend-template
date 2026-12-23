package enqueue

import "errors"

var (
	ErrConfig   = errors.New("worker_config_invalid")
	ErrRegistry = errors.New("job_registry_invalid")
	ErrAccess   = errors.New("job_access_check_failed")
)
