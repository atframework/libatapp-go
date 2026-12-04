# libatapp-go

A Go implementation of the atapp application framework, inspired by the C++ libatapp.

## Features

- **Application Lifecycle Management**: Complete application lifecycle with Init, Run, Stop, and Reload phases
- **Module System**: Plugin-like architecture for extensible functionality
- **Event System**: Event-driven architecture with custom event handlers
- **Configuration Management**: Command-line flag parsing and configuration file support
- **Signal Handling**: Graceful shutdown on OS signals (SIGINT, SIGTERM)
- **Concurrency Safe**: Thread-safe operations using mutexes and atomic operations
- **Logging**: Built-in logging with configurable levels
- **Performance Optimized**: Efficient implementation with minimal allocations

## Quick Start

### Prepare

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install "github.com/bufbuild/buf/cmd/buf@latest"

# go generate ./...
buf generate
```

### Basic Usage

```go
package main

import (
    "context"
    "log"
    "os"

    atapp "github.com/atframework/libatapp-go"
)

type MyModule struct {
    atapp.AppModuleBase
    name string
}

func (m *MyModule) Name() string { return m.name }

func (m *MyModule) Init(context.Context) error {
    log.Printf("Module %s initialized", m.name)
    return nil
}

func main() {
    app := atapp.CreateAppInstance()
    module := &MyModule{
        AppModuleBase: atapp.CreateAppModuleBase(app),
        name:          "MyCustomModule",
    }
    if err := atapp.AtappAddModule(app, module); err != nil {
        log.Fatal(err)
    }

    app.SetEventHandler("custom_event", func(_ atapp.AppImpl, args *atapp.AppActionSender) int {
        log.Printf("Custom event: %v", args.Data.PrivateData)
        return 0
    })
    app.TriggerEvent("custom_event", &atapp.AppActionSender{
        Data: atapp.AppActionData{App: app, PrivateData: "hello"},
    })

    // Run initializes the application when needed and blocks until shutdown.
    // Pass the same arguments accepted by Init, for example --config app.yaml start.
    if err := app.Run(os.Args[1:]); err != nil {
        log.Fatal(err)
    }
}
```

### Configuration Management

```go
app.GetConfig().ConfigFile = "config.yaml"
app.SetAppVersion("1.0.0")
app.SetMetadataLabel("generation", "two")

// Identity and metadata are available after configuration is loaded.
id := app.GetId()
metadata := app.GetMetadata()
_, _ = id, metadata
```

### Command Handling

```go
app.GetCommandManager().RegisterCommandWithResponse(
    "echo",
    func(_ *atapp.AppInstance, _ string, args []string) ([]string, error) {
        return args, nil
    },
)

response, err := app.GetCommandManager().ExecuteCommandWithResponse(
    app,
    "echo",
    []string{"hello"},
)
_, _ = response, err

// Built-in local commands use the same registry.
err = app.RunCommand([]string{"reload"})
```

Remote custom commands sent through the atbus command channel use the same registry and return the registered response lines.

## Architecture

The framework follows a modular architecture pattern:

1. **AppInstance**: Main application container managing lifecycle and modules
2. **AppModuleImpl**: Interface for pluggable modules with lifecycle callbacks
3. **AppConfig**: Configuration management with flag parsing
4. **Event System**: Asynchronous event handling with custom handlers
5. **Signal Processing**: OS signal handling for graceful shutdown

## Performance

The implementation is optimized for performance:

- **App Creation**: ~1150 ns/op with minimal allocations
- **Event Triggering**: ~20 ns/op 
- **Module Operations**: Efficient module management
- **Tick Processing**: Low-latency periodic operations

## Testing

Run the test suite from the module directory:

```bash
GOWORK=off go test ./...
```

Run benchmarks:

```bash
go test -bench=. -benchmem
```

`TestLiveEtcdDiscovery` starts an isolated etcd process when `ATAPP_TEST_ETCD` points to an etcd binary;
otherwise it is skipped. Set `ATAPP_TEST_CPP_ECHO` to a compatible C++ echo sample to enable the additional
cross-language checks, and `ATAPP_TEST_CPP_PROTOSET` to compare the schema with a C++ descriptor set directly.

## TODO List (Future Enhancements)

- [x] app 层管理和 module 结构
- [x] 协议和配置管理
- [x] connector 抽象、libatbus-go/loopback connector、endpoint 管理和消息缓存
- [x] etcd 模块和服务发现模块接入
- [x] 策略路由
- [x] 完整 worker pool 和 fork 生命周期
- [ ] C ABI binding
- [ ] mem/shm 通道（atapp 当前明确返回 channel-not-support）

## License

This project follows the same license as the original libatapp C++ implementation.
