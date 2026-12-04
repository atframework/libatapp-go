//go:build unix

package libatapp

import (
	"time"

	libatapp_types "github.com/atframework/libatapp-go/types"
)

func (app *AppInstance) prepareForkPlatform(mode ForkMode, deadline time.Time) error {
	if app.IsForkChild() {
		return libatapp_types.EN_ATAPP_ERR_FORK_STATE
	}
	if mode != ForkModeExecChild {
		return libatapp_types.EN_ATAPP_ERR_FORK_UNSUPPORTED
	}
	if !app.IsInited() || app.IsClosing() {
		return libatapp_types.EN_ATAPP_ERR_FORK_STATE
	}
	if !app.GetSysNow().Before(deadline) {
		return libatapp_types.EN_ATAPP_ERR_OPERATION_TIMEOUT
	}
	if app.SetFlag(libatapp_types.AppFlagForkPrepared, true) {
		return libatapp_types.EN_ATAPP_ERR_FORK_STATE
	}
	return nil
}

func (app *AppInstance) finishForkPlatform(_ bool) error {
	if !app.SetFlag(libatapp_types.AppFlagForkPrepared, false) {
		return libatapp_types.EN_ATAPP_ERR_FORK_STATE
	}
	return nil
}
