package connectors

// Address schemes used by the built-in connectors.
const (
	SchemeUnix         = "unix"
	SchemePipe         = "pipe"
	SchemeIPv4         = "ipv4"
	SchemeIPv6         = "ipv6"
	SchemeATCP         = "atcp"
	SchemeDNS          = "dns"
	SchemeLoopback     = "loopback"
	schemeMemory       = "mem"
	schemeSharedMemory = "shm"
)

const (
	connectorNameAtbus    = "atapp::connector.atbus"
	connectorNameLoopback = "atapp::connector.loopback"
)
