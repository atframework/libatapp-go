package etcdcli

// RangeEndPrefix requests the exclusive upper bound of the key prefix.
// RangeEnd translates the marker before the range is sent to etcd.
const RangeEndPrefix = "+1"

const (
	apiKVRange        = "/v3/kv/range"
	apiKVPut          = "/v3/kv/put"
	apiKVDeleteRange  = "/v3/kv/deleterange"
	apiWatch          = "/v3/watch"
	apiLeaseGrant     = "/v3/lease/grant"
	apiLeaseKeepalive = "/v3/lease/keepalive"
	apiLeaseRevoke    = "/v3/kv/lease/revoke"
	apiMemberList     = "/v3/cluster/member/list"
	apiAuthenticate   = "/v3/auth/authenticate"
	apiUserGet        = "/v3/auth/user/get"
)

const (
	headerContentType       = "Content-Type"
	headerAuthorization     = "Authorization"
	headerUserAgent         = "User-Agent"
	contentTypeJSON         = "application/json"
	grpcCodeUnauthenticated = 16
	authErrorFragment       = "authenticat"
	httpNotFoundSuffix      = "returned HTTP 404"
)

const (
	jsonNull       = "null"
	jsonTrue       = "true"
	fieldClusterID = "cluster_id"
	fieldMemberID  = "member_id"
	fieldRaftTerm  = "raft_term"
)

const (
	fieldKey            = "key"
	fieldValue          = "value"
	fieldRangeEnd       = "range_end"
	fieldLimit          = "limit"
	fieldRevision       = "revision"
	fieldCreateRevision = "create_revision"
	fieldModRevision    = "mod_revision"
	fieldVersion        = "version"
	fieldLease          = "lease"
	fieldPrevKV         = "prev_kv"
	fieldIgnoreLease    = "ignore_lease"
	fieldIgnoreValue    = "ignore_value"
)

const (
	fieldStartRevision  = "start_revision"
	fieldProgressNotify = "progress_notify"
	fieldCreateRequest  = "create_request"
	watchEventDelete    = "DELETE"
	watchEventPut       = "PUT"
)

const (
	fieldLeaseID  = "ID"
	fieldLeaseTTL = "TTL"
	fieldUserName = "name"
	fieldPassword = "password"
)
