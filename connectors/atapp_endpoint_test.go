package connectors

import (
	"fmt"
	"slices"
	"testing"
	"time"
	"unsafe"

	app "github.com/atframework/libatapp-go/types"
)

type failingConnector struct {
	ConnectorLoopback
	code   Code
	onSend func()
}

func (c *failingConnector) OnSendForwardRequest(h *ConnectionHandle, m *app.Message) Code {
	if c.onSend != nil {
		c.onSend()
	}
	if c.code != OK {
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
		if code := e.PushForwardMessage(&app.Message{Data: b}, now); code != OK {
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
func TestEndpointRetryDuringDirectSend(t *testing.T) {
	// A concurrent tick can consume the wakeup while a direct send is in flight.
	var w EndpointWaker
	e := NewEndpoint(time.Hour, 0, 0, nil, &w)
	c := new(failingConnector)
	h := NewConnectionHandle(c, 1)
	h.SetReady()
	e.AddConnectionHandle(h)
	now := time.Now()
	c.onSend = func() {
		c.onSend = nil
		if code := e.PushForwardMessage(&app.Message{Data: []byte{2}}, now); code != OK {
			t.Fatal(code)
		}
		if due := w.PopDue(time.Now()); len(due) != 1 || due[0].RetryPendingMessages(now, 1) != 0 {
			t.Fatal("direct send was interrupted")
		}
	}
	if code := e.PushForwardMessage(&app.Message{Data: []byte{1}}, now); code != OK {
		t.Fatal(code)
	}
	if due := w.PopDue(time.Now()); len(due) != 1 || due[0].RetryPendingMessages(now, 1) != 1 {
		t.Fatal("pending message lost its wakeup")
	}
}

type responseConnector struct {
	failingConnector
	responses []Code
}

func (c *responseConnector) OnReceiveForwardResponse(h *ConnectionHandle, msg *app.Message, result Code) {
	c.responses = append(c.responses, result)
}

func TestEndpointRetryHoldsBufferUntilCallbackReturns(t *testing.T) {
	now := time.Now()
	for _, limits := range [][2]uint64{{1, 0}, {0, 1}} {
		c := new(responseConnector)
		e := NewEndpoint(time.Second, limits[0], limits[1], func(app.Message, Code) { t.Error("connector response was bypassed") })
		h := NewConnectionHandle(c, 1)
		e.AddConnectionHandle(h)
		msg := &app.Message{Data: []byte{1}}
		if code := e.PushForwardMessage(msg, now); code != OK {
			t.Fatal(code)
		}
		h.SetReady()
		c.code = InvalidParams
		c.onSend = func() {
			if code := e.PushForwardMessage(msg, now); code != BufferLimit {
				t.Error("retry released the buffer too early", code)
			}
		}
		e.RetryPendingMessages(now, 1)
		if !slices.Equal(c.responses, []Code{BufferLimit, InvalidParams}) || e.GetPendingMessageCount() != 0 || e.GetPendingMessageSize() != 0 {
			t.Error("unexpected failures or retained buffer", c.responses)
		}
	}
}

func TestLoopbackCloseDetachesHandles(t *testing.T) {
	var c ConnectorLoopback
	e := NewEndpoint(time.Second, 0, 0, nil)
	h := NewConnectionHandle(&c, 1)
	if code, ok := c.OnStartConnect(nil, e, "", h); code != OK || !ok || !h.IsReady() {
		t.Fatal("failed to connect", code)
	}
	e.AddConnectionHandle(h)
	c.Close()
	if h.GetPrivateDataU64() == 0 || !h.IsClosing() || e.HasConnectionHandle() {
		t.Fatal("missing loopback key or retained handle after close")
	}
	if code, ok := c.OnStartConnect(nil, e, "", NewConnectionHandle(&c, 1)); code != Closing || ok {
		t.Fatal("accepted connection after close")
	}
}

func TestLoopbackBufferLimitDuringCallback(t *testing.T) {
	// The current message still occupies its buffer until the callback returns.
	var c ConnectorLoopback
	c.SetBufferLimits(1, 1)
	h := NewConnectionHandle(&c, 1)
	msg := &app.Message{Data: []byte{1}}
	if code := c.OnSendForwardRequest(h, msg); code != OK {
		t.Fatal(code)
	}
	c.Process(1, func(app.Message) {
		if code := c.OnSendForwardRequest(h, msg); code != BufferLimit {
			t.Fatal("in-flight message did not count towards the limit", code)
		}
	})
	if code := c.OnSendForwardRequest(h, msg); code != OK {
		t.Fatal("buffer was not released", code)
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

func TestLoopbackBatchProgress(t *testing.T) {
	for _, limits := range [][2]uint64{{3, 0}, {0, 3}} {
		var c ConnectorLoopback
		c.SetBufferLimits(limits[0], limits[1])
		h := NewConnectionHandle(&c, 1)
		send := func(id int32) Code {
			return c.OnSendForwardRequest(h, &app.Message{Type: id, Data: []byte{1}})
		}
		if send(1) != OK || send(2) != OK || send(3) != OK {
			t.Fatal("initial enqueue failed")
		}
		if n := c.Process(2, func(m app.Message) {
			if c.Process(1, nil) != 0 {
				t.Fatal("nested delivery")
			}
			if m.Type == 2 && send(4) != OK {
				t.Fatal("completed message still counted against limit")
			}
			if send(5) != BufferLimit {
				t.Fatal("in-flight message was released early")
			}
		}); n != 2 {
			t.Fatal(n)
		}
		var got []int32
		c.Process(0, func(m app.Message) { got = append(got, m.Type) })
		if !slices.Equal(got, []int32{3, 4}) || c.bytes != 0 {
			t.Fatal(got, c.bytes)
		}
	}
}

func TestLoopbackCloseDuringBatch(t *testing.T) {
	var c ConnectorLoopback
	h := NewConnectionHandle(&c, 1)
	for range 3 {
		c.OnSendForwardRequest(h, &app.Message{Data: []byte{1}})
	}
	if n := c.Process(0, func(app.Message) { c.Close() }); n != 1 || c.Process(0, nil) != 0 {
		t.Fatal("delivery continued after close", n)
	}
}

func TestLoopbackInterruptedBatch(t *testing.T) {
	var c ConnectorLoopback
	h := NewConnectionHandle(&c, 1)
	for id := range int32(3) {
		c.OnSendForwardRequest(h, &app.Message{Type: id, Data: []byte{1}})
	}
	func() {
		defer func() {
			if recover() != "interrupted" {
				t.Fatal("callback panic was not propagated")
			}
		}()
		c.Process(0, func(m app.Message) {
			if m.Type == 1 {
				panic("interrupted")
			}
		})
	}()
	var got []int32
	c.Process(0, func(m app.Message) { got = append(got, m.Type) })
	if !slices.Equal(got, []int32{1, 2}) {
		t.Fatal(got)
	}
}

func BenchmarkLoopbackProcess(b *testing.B) {
	for _, size := range []int{1, 32, 256, 1000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			var c ConnectorLoopback
			c.SetBufferLimits(1024, 1<<20)
			queue := make([]app.Message, size)
			msg := app.Message{Data: []byte{1}}
			var received int
			deliver := func(m app.Message) { received += len(m.Data) }
			b.ReportAllocs()
			for b.Loop() {
				for i := range queue {
					queue[i] = msg
				}
				c.queue, c.bytes = queue, uint64(size)
				c.Process(size, deliver)
			}
			if received != b.N*size {
				b.Fatal(received)
			}
		})
	}
}

func TestEndpointWakeOnReadyCancelAndGC(t *testing.T) {
	now := time.Now()
	var w EndpointWaker
	e := NewEndpoint(time.Hour, 0, 0, nil, &w)
	e.SetGCTimeout(2 * time.Hour)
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
	gc := e.GetGCTimepoint()
	if !gc.After(now.Add(time.Hour)) {
		t.Fatal("last handle removal did not restart collection deadline", gc)
	}
	if due := w.PopDue(now.Add(time.Hour)); len(due) != 0 {
		t.Fatal("endpoint retained its stale collection deadline", due)
	}
	if due := w.PopDue(gc); len(due) != 1 || due[0] != e {
		t.Fatal("renewed collection deadline was not scheduled", due)
	}
	e.SetGCTimepoint(now)
	e.Reset()
	if due := w.PopDue(now); len(due) != 0 {
		t.Fatal("closed endpoint retained", due)
	}
}

func TestEndpointLastHandleRemovalRestartsGC(t *testing.T) {
	// A stale deadline must not collect messages in the same tick that a long-lived connection closes.
	now := time.Now()
	var w EndpointWaker
	e := NewEndpoint(time.Hour, 0, 0, nil, &w)
	e.SetGCTimeout(time.Hour)
	e.SetGCTimepoint(now.Add(-time.Second))
	h := &ConnectionHandle{Connector: &ConnectorLoopback{}}
	e.AddConnectionHandle(h)
	if code := e.PushForwardMessage(&app.Message{Data: []byte("pending")}, now); code != OK {
		t.Fatal(code)
	}
	e.RemoveConnectionHandle(h)
	if due := w.PopDue(time.Now()); len(due) != 0 {
		t.Fatal("endpoint was collected using its pre-disconnect deadline", due)
	}
	if e.GetPendingMessageCount() != 1 || !e.GetGCTimepoint().After(now) {
		t.Fatal("pending message or renewed GC deadline was lost")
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
