package libatapp

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkAppCreation(b *testing.B) {
	for i := 0; i < b.N; i++ {
		app := CreateAppInstance()
		_ = app
	}
}

func BenchmarkTick(b *testing.B) {
	app := CreateAppInstance().(*AppInstance)
	dir := b.TempDir()
	conf := filepath.Join(dir, "bench.yaml")
	require.NoError(b, os.WriteFile(conf, []byte("atapp:\n  id: '42'\n  name: bench\n"), 0600))
	require.NoError(b, app.Init([]string{"--config", conf, "--pid", filepath.Join(dir, "bench.pid"), "start"}))
	b.Cleanup(func() {
		require.NoError(b, app.Stop())
		for app.IsInited() {
			require.NoError(b, app.RunOnce(app.tickTimer))
		}
	})

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := app.tick(); err != nil {
			b.Fatal(err)
		}
	}
}

// func BenchmarkModuleAdd(b *testing.B) {
// 	app := CreateAppInstance().(*AppInstance)

// 	b.ResetTimer()
// 	for i := 0; i < b.N; i++ {
// 		module := NewExampleModule("benchmark")
// 		AtappAddModule(app, module)
// 	}
// }

func BenchmarkEventTrigger(b *testing.B) {
	app := CreateAppInstance().(*AppInstance)
	app.SetEventHandler("test", func(app AppImpl, args *AppActionSender) int {
		return 0
	})

	b.ResetTimer()
	action := app.MakeAction(func(action *AppActionData) error {
		return nil
	}, nil, nil)
	for i := 0; i < b.N; i++ {
		app.TriggerEvent("test", action)
	}
}
