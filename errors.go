package flowx

import "errors"

var (
	ErrTooManySteps     = errors.New("workflow: too many steps")
	ErrNoRoute          = errors.New("workflow: no edge matched")
	ErrTaskNotFound     = errors.New("workflow: task not found")
	ErrTaskNotPending   = errors.New("workflow: task not pending")
	ErrForbidden        = errors.New("workflow: forbidden")
	ErrStaleToken       = errors.New("workflow: stale token")
	ErrNotRunning       = errors.New("workflow: instance not running")
	ErrInvariant        = errors.New("workflow: invariant violated")
	ErrConflict         = errors.New("workflow: version conflict")
	ErrInstanceNotFound = errors.New("workflow: instance not found")
	ErrInvalidAction    = errors.New("workflow: invalid action")
)
