package libatapp_types

import "fmt"

type ErrorType int32

func (c ErrorType) Error() string { return fmt.Sprintf("atapp error %d", int32(c)) }
func (c ErrorType) Err() error {
	if c == 0 {
		return nil
	}
	return c
}

const (
	EN_ATAPP_ERR_SUCCESS                         ErrorType = 0
	EN_ATAPP_ERR_NOT_INITED                      ErrorType = -1001
	EN_ATAPP_ERR_ALREADY_INITED                  ErrorType = -1002
	EN_ATAPP_ERR_WRITE_PID_FILE                  ErrorType = -1003
	EN_ATAPP_ERR_SETUP_TIMER                     ErrorType = -1004
	EN_ATAPP_ERR_ALREADY_CLOSED                  ErrorType = -1005
	EN_ATAPP_ERR_MISSING_CONFIGURE_FILE          ErrorType = -1006
	EN_ATAPP_ERR_LOAD_CONFIGURE_FILE             ErrorType = -1007
	EN_ATAPP_ERR_OPERATION_TIMEOUT               ErrorType = -1008
	EN_ATAPP_ERR_RECURSIVE_CALL                  ErrorType = -1009
	EN_ATAPP_ERR_SETUP_SIGNAL                    ErrorType = -1010
	EN_ATAPP_ERR_FORK_UNSUPPORTED                ErrorType = -1011
	EN_ATAPP_ERR_FORK_STATE                      ErrorType = -1012
	EN_ATAPP_ERR_SETUP_ATBUS                     ErrorType = -1101
	EN_ATAPP_ERR_SEND_FAILED                     ErrorType = -1102
	EN_ATAPP_ERR_DISCOVERY_DISABLED              ErrorType = -1103
	EN_ATAPP_ERR_TOPOLOGY_UNKNOWN                ErrorType = -1104
	EN_ATAPP_ERR_DISCOVERY_NOT_FOUND             ErrorType = -1105
	EN_ATAPP_ERR_TOPOLOGY_DENY                   ErrorType = -1106
	EN_ATAPP_ERR_WORKER_POOL_BUSY                ErrorType = -1201
	EN_ATAPP_ERR_WORKER_POOL_NO_AVAILABLE_WORKER ErrorType = -1202
	EN_ATAPP_ERR_WORKER_POOL_CLOSED              ErrorType = -1203
	EN_ATAPP_ERR_COMMAND_IS_NULL                 ErrorType = -1801
	EN_ATAPP_ERR_NO_AVAILABLE_ADDRESS            ErrorType = -1802
	EN_ATAPP_ERR_CONNECT_ATAPP_FAILED            ErrorType = -1803
	EN_ATAPP_ERR_TRY_NEXT                        ErrorType = -1804
	EN_ATAPP_ERR_MIN                             ErrorType = -1999
)
