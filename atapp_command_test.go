package libatapp

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSetupOptionsCommandForwarding(t *testing.T) {
	// Pin the remote command spelling independently of the flag definitions.
	for _, tt := range []struct {
		name       string
		args, want []string
	}{
		{"upgrade before stop", []string{"--upgrade", "stop"}, []string{"stop", "--upgrade"}},
		{"upgrade after reload", []string{"reload", "--upgrade"}, []string{"reload", "--upgrade"}},
		{"upgrade once", []string{"--upgrade", "reload", "--upgrade"}, []string{"reload", "--upgrade"}},
		{"ordinary stop", []string{"stop"}, []string{"stop"}},
		{"custom command", []string{"run", "list-discovery", "1", "3"}, []string{"list-discovery", "1", "3"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			app := CreateAppInstance()
			err := app.setupOptions(tt.args)
			require.NoError(t, err)
			require.Equal(t, tt.want, app.lastCommand)
		})
	}
}
