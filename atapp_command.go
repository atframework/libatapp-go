package libatapp

// FlagSet registers names without the option prefix.
const (
	cliFlagUpgrade          = "upgrade"
	cliFlagVersion          = "version"
	cliFlagHelp             = "help"
	cliFlagConfig           = "config"
	cliFlagPID              = "pid"
	cliFlagStartupLog       = "startup-log"
	cliFlagStartupErrorFile = "startup-error-file"
	cliFlagCrashOutputFile  = "crash-output-file"
	cliFlagID               = "id"
	cliFlagIDMask           = "id-mask"
	cliFlagInfo             = "info"
	cliBoolTrue             = "true"
	cliAliasConfig          = "c"
	cliAliasConf            = "conf"
	cliAliasPID             = "p"
)

// Commands can also receive options after the first positional argument.
const (
	cliArgUpgrade   = "--" + cliFlagUpgrade
	cliArgInfo      = "--" + cliFlagInfo
	cliArgInfoShort = "-" + cliFlagInfo
)

const (
	commandStart            = "start"
	commandStop             = "stop"
	commandReload           = "reload"
	commandRun              = "run"
	commandHelp             = "help"
	commandVersion          = "version"
	commandOnError          = "@OnError"
	commandEnableDiscovery  = "enable-discovery"
	commandDisableDiscovery = "disable-discovery"
	commandListDiscovery    = "list-discovery"
)
