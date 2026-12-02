package connectors

import (
	"slices"
	"testing"
	"time"
	"unsafe"

	app "github.com/atframework/libatapp-go/types"
)

type failingConnector struct {
	ConnectorLoopback
	code Code
}

func (c *failingConnector) OnSendForwardRequest(h *ConnectionHandle, m *app.Message) Code {
	if c.code != 0 {
		return c.code
	}
	return c.ConnectorLoopback.OnSendForwardRequest(h, m)
}
func TestEndpointRetryOrderAndExpiry(t *testing.T) {
	now := time.Unix(42, 0)
	var failures []Code
	e := NewEndpoint(time.Second, 3, 2, func(_ app.Message, c Code) { failures = append(failures, c) })
	c := &failingConnector{code: NoConnection}
	h := &ConnectionHandle{Connector: c}
	h.SetReady(true)
	e.AddConnectionHandle(h)
	b := []byte{1}
	for _, v := range []byte{1, 2} {
		b[0] = v
		if code := e.PushForwardMessage(&app.Message{Data: b}, now); code != 0 {
			t.Fatal(code)
		}
	}
	if code := e.PushForwardMessage(&app.Message{Data: b}, now); code != BufferLimit {
		t.Fatal(code)
	}
	c.code = OK
	if got := e.RetryPendingMessages(now.Add(time.Second), 1); got != 1 {
		t.Fatal(got)
	}
	h.SetReady(false)
	if got := e.RetryPendingMessages(now.Add(time.Second), 1); got != 1 {
		t.Fatal(got)
	}
	var data []byte
	c.Process(10, func(m app.Message) { data = append(data, m.Data...) })
	if !slices.Equal(data, []byte{1}) || !slices.Equal(failures, []Code{BufferLimit, NodeTimeout}) {
		t.Fatal(data, failures)
	}
	h.SetReady(false)
	e.PushForwardMessage(&app.Message{Data: b}, now)
	e.Reset()
	if len(failures) != 2 || e.GetPendingMessageCount() != 0 {
		t.Fatal(failures)
	}
}
func TestLoopbackCallbackReentry(t *testing.T) {
	var c ConnectorLoopback
	var values []int32
	c.OnSendForwardRequest(&ConnectionHandle{}, &app.Message{Type: 1, Data: []byte{1}})
	c.Process(10, func(m app.Message) {
		values = append(values, m.Type)
		c.OnSendForwardRequest(&ConnectionHandle{}, &app.Message{Type: 2, Data: []byte{2}})
	})
	c.Process(10, func(m app.Message) { values = append(values, m.Type) })
	if !slices.Equal(values, []int32{1, 2}) {
		t.Fatal(values)
	}
}

func TestEndpointWakeOnReadyCancelAndGC(t *testing.T) {
	now := time.Now()
	var w EndpointWaker
	e := NewEndpoint(time.Hour, 0, 0, nil, &w)
	e.SetGCTimepoint(now.Add(time.Hour))
	h := &ConnectionHandle{Connector: &ConnectorLoopback{}}
	e.AddConnectionHandle(h)
	if due := w.PopDue(now.Add(2 * time.Hour)); len(due) != 0 {
		t.Fatal("connected idle endpoint scheduled", due)
	}
	e.PushForwardMessage(&app.Message{Data: []byte("wait")}, now)
	if due := w.PopDue(now.Add(time.Minute)); len(due) != 0 {
		t.Fatal("queued message woke before its deadline", due)
	}
	h.SetReady(true)
	if due := w.PopDue(time.Now()); len(due) != 1 || due[0] != e {
		t.Fatal("pending send did not wake", due)
	}
	e.RetryPendingMessages(time.Now(), 1)
	e.RemoveConnectionHandle(h)
	if due := w.PopDue(now.Add(time.Hour)); len(due) != 1 || due[0] != e {
		t.Fatal("handle removal did not schedule collection", due)
	}
	e.SetGCTimepoint(now)
	e.Reset()
	if due := w.PopDue(now); len(due) != 0 {
		t.Fatal("closed endpoint retained", due)
	}
}

func TestEndpointWakerAndHandleLifetime(t *testing.T) {
	w := new(EndpointWaker)
	ep := NewEndpoint(time.Second, 0, 0, nil, w)
	h := NewConnectionHandle(new(ConnectorLoopback), 1)
	ep.AddConnectionHandle(h)
	if !ep.HasConnectionHandle() {
		t.Fatal("handle not bound")
	}
	now := time.Now()
	ep.AddWaker(now.Add(2 * time.Second))
	ep.AddWaker(now)
	if due := w.PopDue(now); len(due) != 1 || due[0] != ep || len(w.PopDue(now)) != 0 {
		t.Fatal(due)
	}
	ep.PushForwardMessage(&app.Message{Data: []byte{1}}, now)
	if !ep.GetNextPendingMessageTimeout().Equal(now.Add(time.Second)) {
		t.Fatal(ep.GetNextPendingMessageTimeout())
	}
	value := 42
	h.SetPrivateDataPtr(unsafe.Pointer(&value))
	if h.GetPrivateDataPtr() != unsafe.Pointer(&value) {
		t.Fatal("opaque pointer")
	}
	h.SetPrivateDataIPtr(-1)
	if h.GetPrivateDataI64() != -1 || h.GetPrivateDataPtr() != nil {
		t.Fatal("opaque int")
	}
	fired := 0
	h.SetOnDestroy(func(h *ConnectionHandle) {
		fired++
		if h.IsClosing() {
			t.Fatal("destroy hook ordering")
		}
	})
	h.SetReady()
	h.Destroy()
	h.Destroy()
	if fired != 1 || !h.IsClosing() || h.GetConnector() != nil || ep.HasConnectionHandle() {
		t.Fatal("handle lifetime", fired)
	}
	ep.Reset()
}
