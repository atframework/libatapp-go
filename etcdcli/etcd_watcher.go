package etcdcli

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

type WatchOptions struct {
	RetryInterval, RequestTimeout, GetRequestTimeout, StartupDelayMin, StartupDelayMax time.Duration
	PrevKV, ProgressNotify                                                             bool
}
type EtcdWatcher struct {
	mu        sync.Mutex
	owner     *EtcdCluster
	path, end string
	options   WatchOptions
	callback  func(WatchResponse)
	cancel    context.CancelFunc
	active    bool
}

func NewEtcdWatcher(owner *EtcdCluster, path string, rangeEnd ...string) *EtcdWatcher {
	end := "+1"
	if len(rangeEnd) > 0 {
		end = rangeEnd[0]
	}
	return &EtcdWatcher{owner: owner, path: path, end: end, options: WatchOptions{RetryInterval: 15 * time.Second, RequestTimeout: time.Hour, GetRequestTimeout: 3 * time.Minute, ProgressNotify: true}}
}
func (w *EtcdWatcher) GetPath() string           { return w.path }
func (w *EtcdWatcher) GetOwner() *EtcdCluster    { return w.owner }
func (w *EtcdWatcher) GetOptions() WatchOptions  { w.mu.Lock(); defer w.mu.Unlock(); return w.options }
func (w *EtcdWatcher) SetOptions(o WatchOptions) { w.mu.Lock(); w.options = o; w.mu.Unlock() }
func (w *EtcdWatcher) SetConfFromProtobuf(c *pb.AtappEtcdWatcher) {
	w.mu.Lock()
	defer w.mu.Unlock()
	o := &w.options
	o.RetryInterval = duration(c.GetRetryInterval().AsDuration(), 15*time.Second)
	o.RequestTimeout = duration(c.GetRequestTimeout().AsDuration(), time.Hour)
	o.GetRequestTimeout = duration(c.GetGetRequestTimeout_().AsDuration(), 3*time.Minute)
	o.StartupDelayMin = c.GetStartupRandomDelayMin().AsDuration()
	o.StartupDelayMax = c.GetStartupRandomDelayMax().AsDuration()
}
func (w *EtcdWatcher) SetEvtHandle(fn func(WatchResponse)) { w.SetEventHandler(fn) }
func (w *EtcdWatcher) SetEventHandler(fn func(WatchResponse)) {
	w.mu.Lock()
	w.callback = fn
	w.mu.Unlock()
}
func (w *EtcdWatcher) emit(ctx context.Context, r WatchResponse) {
	w.mu.Lock()
	fn := w.callback
	w.mu.Unlock()
	if ctx.Err() == nil && fn != nil {
		fn(r)
	}
}
func (c *EtcdCluster) AddWatcher(w *EtcdWatcher) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || w == nil || w.owner != c || slices.Contains(c.watchers, w) {
		return false
	}
	c.watchers = append(c.watchers, w)
	return true
}
func (c *EtcdCluster) RemoveWatcher(w *EtcdWatcher) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := slices.Index(c.watchers, w)
	if i < 0 {
		return false
	}
	c.watchers = slices.Delete(c.watchers, i, i+1)
	w.Close()
	return true
}
func (w *EtcdWatcher) Close() {
	w.mu.Lock()
	if w.cancel != nil {
		w.cancel()
	}
	w.callback = nil
	w.mu.Unlock()
}
func (w *EtcdWatcher) Active() {
	if w.owner != nil {
		w.start(w.owner)
	}
}
func (w *EtcdWatcher) IsProgressNotifyEnabled() bool { return w.GetOptions().ProgressNotify }
func (w *EtcdWatcher) SetProgressNotifyEnabled(v bool) {
	w.mu.Lock()
	w.options.ProgressNotify = v
	w.mu.Unlock()
}
func (w *EtcdWatcher) IsPrevKVEnabled() bool   { return w.GetOptions().PrevKV }
func (w *EtcdWatcher) SetPrevKVEnabled(v bool) { w.mu.Lock(); w.options.PrevKV = v; w.mu.Unlock() }
func (w *EtcdWatcher) start(c *EtcdCluster) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || !slices.Contains(c.watchers, w) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active {
		return
	}
	ctx, cancel := context.WithCancel(c.ctx)
	w.cancel = cancel
	w.active = true
	c.jobs.Add(1)
	go func() {
		defer c.jobs.Done()
		defer cancel()
		w.run(ctx)
		w.mu.Lock()
		w.active = false
		w.cancel = nil
		w.mu.Unlock()
	}()
}
func waitFor(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func (w *EtcdWatcher) run(ctx context.Context) {
	o := w.GetOptions()
	if delay := o.StartupDelayMin; delay > 0 {
		if o.StartupDelayMax > delay {
			delay = time.Duration(rand.Int64N(int64(o.StartupDelayMax - delay)))
		}
		if !waitFor(ctx, delay) {
			return
		}
	}
	var revision int64
	retry := false
	for ctx.Err() == nil {
		o = w.GetOptions()
		var err error
		if revision == 0 || retry {
			end := w.end
			if retry {
				end = ""
			}
			var snapshot RangeResponse
			getCtx, cancel := context.WithTimeout(ctx, duration(o.GetRequestTimeout, 3*time.Minute))
			err = w.owner.request(getCtx, "/v3/kv/range", PackKeyRange(w.path, end), func(d *json.Decoder) error { return d.Decode(&snapshot) })
			cancel()
			if err == nil && !retry {
				revision = snapshot.Header.Revision
				if revision <= 0 {
					err = errors.New("missing etcd snapshot revision")
				} else {
					events := make([]WatchEvent, len(snapshot.KVs))
					for i, kv := range snapshot.KVs {
						events[i] = WatchEvent{KV: kv}
					}
					w.emit(ctx, WatchResponse{Header: snapshot.Header, Snapshot: true, Events: events})
				}
			}
			if err == nil {
				retry = false
			}
		}
		if err == nil && revision > 0 {
			watchCtx, cancel := context.WithTimeout(ctx, duration(o.RequestTimeout, time.Hour))
			req, createErr := w.owner.CreateRequestWatch(watchCtx, w.path, w.end, revision+1, o.PrevKV, o.ProgressNotify)
			if createErr != nil {
				cancel()
				return
			}
			_ = w.owner.ExecuteRequest(req, func(d *json.Decoder) error {
				for watchCtx.Err() == nil {
					var r WatchResponse
					if e := d.Decode(&r); e != nil {
						return e
					}
					previous := revision
					if r.Header.Revision > 0 {
						revision = r.Header.Revision
					}
					w.emit(watchCtx, r)
					if r.Canceled {
						if previous < r.CompactRevision {
							revision = 0
						}
						return errors.New("etcd watch canceled")
					}
				}
				return watchCtx.Err()
			})
			cancel()
			retry = revision > 0
		}
		if !waitFor(ctx, duration(o.RetryInterval, 15*time.Second)) {
			return
		}
	}
}

func (w *EtcdWatcher) SetConfRetryInterval(v time.Duration) {
	w.mu.Lock()
	w.options.RetryInterval = v
	w.mu.Unlock()
}
func (w *EtcdWatcher) GetConfRetryInterval() time.Duration { return w.GetOptions().RetryInterval }

func (w *EtcdWatcher) SetConfRequestTimeout(v time.Duration) {
	w.mu.Lock()
	w.options.RequestTimeout = v
	w.mu.Unlock()
}
func (w *EtcdWatcher) GetConfRequestTimeout() time.Duration { return w.GetOptions().RequestTimeout }

func (w *EtcdWatcher) SetConfGetRequestTimeout(v time.Duration) {
	w.mu.Lock()
	w.options.GetRequestTimeout = v
	w.mu.Unlock()
}
func (w *EtcdWatcher) GetConfGetRequestTimeout() time.Duration {
	return w.GetOptions().GetRequestTimeout
}

func (w *EtcdWatcher) SetConfStartupRandomDelayMin(v time.Duration) {
	w.mu.Lock()
	w.options.StartupDelayMin = v
	w.mu.Unlock()
}
func (w *EtcdWatcher) GetConfStartupRandomDelayMin() time.Duration {
	return w.GetOptions().StartupDelayMin
}

func (w *EtcdWatcher) SetConfStartupRandomDelayMax(v time.Duration) {
	w.mu.Lock()
	w.options.StartupDelayMax = v
	w.mu.Unlock()
}
func (w *EtcdWatcher) GetConfStartupRandomDelayMax() time.Duration {
	return w.GetOptions().StartupDelayMax
}

func (w *EtcdWatcher) SetConfRetryIntervalSec(v int64) {
	w.SetConfRetryInterval(time.Duration(v) * time.Second)
}

func (w *EtcdWatcher) SetConfRequestTimeoutSec(v int64) {
	w.SetConfRequestTimeout(time.Duration(v) * time.Second)
}

func (w *EtcdWatcher) SetConfRequestTimeoutMin(v int64) {
	w.SetConfRequestTimeout(time.Duration(v) * time.Minute)
}

func (w *EtcdWatcher) SetConfRequestTimeoutHour(v int64) {
	w.SetConfRequestTimeout(time.Duration(v) * time.Hour)
}
