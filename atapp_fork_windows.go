//go:build !unix

package libatapp

import (
	"time"

	libatapp_types "github.com/atframework/libatapp-go/types"
)

func (app *AppInstance) prepareForkPlatform(_ ForkMode, _ time.Time) error {
	return libatapp_types.EN_ATAPP_ERR_FORK_UNSUPPORTED
}

func (app *AppInstance) finishForkPlatform(_ bool) error {
	return libatapp_types.EN_ATAPP_ERR_FORK_UNSUPPORTED
}
