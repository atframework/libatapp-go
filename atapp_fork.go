package libatapp

import (
	"os"
	"time"

	libatapp_types "github.com/atframework/libatapp-go/types"
)

// ForkMode specifies how a forked child process will be used.
type ForkMode = libatapp_types.ForkMode

const (
	ForkModeExecChild         ForkMode = libatapp_types.ForkModeExecChild
	ForkModeReinitializeChild ForkMode = libatapp_types.ForkModeReinitializeChild
)

// IsForkChild reports whether the current OS process PID differs from the app's creator PID.
func (app *AppInstance) IsForkChild() bool {
	ownerPID := app.ownerPID.Load()
	return ownerPID != 0 && int(ownerPID) != os.Getpid()
}

// PrepareFork prepares the application instance before a POSIX fork+exec sequence.
func (app *AppInstance) PrepareFork(mode ForkMode, deadline time.Time) error {
	return app.prepareForkPlatform(mode, deadline)
}

// FinishFork clears fork-prepared state after a POSIX fork completes in the parent.
func (app *AppInstance) FinishFork(reinitEvLoop ...bool) error {
	reinit := len(reinitEvLoop) == 0 || reinitEvLoop[0]
	return app.finishForkPlatform(reinit)
}
