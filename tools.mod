module github.com/atframework/libatapp-go/tools

go 1.27.4

tool (
	github.com/atframework/atframe-utils-go/buildkit/cmd/atbuild
	github.com/atframework/atframe-utils-go/protoc-gen-mutable
	google.golang.org/protobuf/cmd/protoc-gen-go
)

require (
	github.com/atframework/atframe-utils-go v1.0.5 // indirect
	github.com/atframework/atframe-utils-go/buildkit v0.0.0-20261220160710-ea0b1c76b58e // indirect
	golang.org/x/sync v0.25.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)
