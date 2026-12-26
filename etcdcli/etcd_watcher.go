package etcdcli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

const (
	defaultWatchRetryInterval = 15 * time.Second
	defaultWatchTimeout       = time.Hour
	defaultSnapshotTimeout    = 3 * time.Minute
)

type WatchOptions struct {
	RetryInterval, RequestTimeout, GetRequestTimeout, StartupDelayMin, StartupDelayMax time.Duration
	PrevKV, ProgressNotify                                                             bool
}
type EtcdWatcher struct {
	mu        sync.Mutex
	owner     *EtcdCluster
	index     int // guarded by owner.mu
	path, end string
	options   WatchOptions
	callback  func(WatchResponse)
	cancel    context.CancelFunc
	active    bool
}

func NewEtcdWatcher(owner *EtcdCluster, path string, rangeEnd ...string) *EtcdWatcher {
	end := RangeEndPrefix
	if len(rangeEnd) > 0 {
		end = rangeEnd[0]
	}
	return &EtcdWatcher{owner: owner, path: path, end: end, options: WatchOptions{
		RetryInterval:     defaultWatchRetryInterval,
		RequestTimeout:    defaultWatchTimeout,
		GetRequestTimeout: defaultSnapshotTimeout,
		ProgressNotify:    true,
	}}
}
func (w *EtcdWatcher) GetPath() string           { return w.path }
func (w *EtcdWatcher) GetOwner() *EtcdCluster    { return w.owner }
func (w *EtcdWatcher) GetOptions() WatchOptions  { w.mu.Lock(); defer w.mu.Unlock(); return w.options }
func (w *EtcdWatcher) SetOptions(o WatchOptions) { w.mu.Lock(); w.options = o; w.mu.Unlock() }
func (w *EtcdWatcher) SetConfFromProtobuf(c *pb.AtappEtcdWatcher) {
	w.mu.Lock()
	defer w.mu.Unlock()
	o := &w.options
	o.RetryInterval = duration(c.GetRetryInterval().AsDuration(), defaultWatchRetryInterval)
	o.RequestTimeout = duration(c.GetRequestTimeout().AsDuration(), defaultWatchTimeout)
	o.GetRequestTimeout = duration(c.GetGetRequestTimeout_().AsDuration(), defaultSnapshotTimeout)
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
		defer w.owner.enterCallback()()
		fn(r)
	}
}
func (c *EtcdCluster) hasWatcher(w *EtcdWatcher) bool {
	return w.owner == c && w.index < len(c.watchers) && c.watchers[w.index] == w
}

func (c *EtcdCluster) scheduleWatcher(w *EtcdWatcher) {
	if c.pendingWatchers == nil {
		c.pendingWatchers = make(map[*EtcdWatcher]struct{})
	}
	c.pendingWatchers[w] = struct{}{}
}

func (c *EtcdCluster) AddWatcher(w *EtcdWatcher) bool {
	c.mu.Lock()
	c.initLocked()
	if c.closing || w == nil || w.owner != c || c.hasWatcher(w) {
		c.mu.Unlock()
		return false
	}
	w.index = len(c.watchers)
	c.watchers = append(c.watchers, w)
	active := c.running
	if !active {
		c.scheduleWatcher(w)
	}
	c.mu.Unlock()
	if active {
		w.Active()
	}
	return true
}
func (c *EtcdCluster) RemoveWatcher(w *EtcdWatcher) bool {
	c.mu.Lock()
	if w == nil || !c.hasWatcher(w) {
		c.mu.Unlock()
		return false
	}
	last := len(c.watchers) - 1
	c.watchers[w.index] = c.watchers[last]
	c.watchers[w.index].index = w.index
	c.watchers[last] = nil
	c.watchers = c.watchers[:last]
	delete(c.pendingWatchers, w)
	c.mu.Unlock()
	// Cancellation follows membership removal and never runs under the cluster
	// lock, so a watcher callback can remove itself or close the cluster.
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
	if c.closing || !c.hasWatcher(w) {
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
		c.mu.Lock()
		w.mu.Lock()
		w.active = false
		w.cancel = nil
		w.mu.Unlock()
		if c.hasWatcher(w) {
			c.scheduleWatcher(w)
		}
		c.mu.Unlock()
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
func watcherStartupDelay(o WatchOptions) time.Duration {
	delay := o.StartupDelayMin
	if o.StartupDelayMax > delay {
		delay += time.Duration(rand.Int64N(int64(o.StartupDelayMax - delay)))
	}
	return delay
}

func (w *EtcdWatcher) run(ctx context.Context) {
	o := w.GetOptions()
	if delay := watcherStartupDelay(o); delay > 0 {
		if !waitFor(ctx, delay) {
			return
		}
	}
	var revision int64
	retry := false
	for ctx.Err() == nil {
		o = w.GetOptions()
		var err error
		immediate := false
		if revision == 0 || retry {
			end := w.end
			timeout := duration(o.GetRequestTimeout, defaultSnapshotTimeout)
			if retry {
				end = ""
				// A retry range only refreshes authorization/revision state. It
				// must not inherit the potentially huge initial snapshot timeout.
				timeout = time.Duration(w.owner.GetHTTPTimeoutMs()) * time.Millisecond
			}
			var snapshot RangeResponse
			getCtx, cancel := context.WithTimeout(ctx, timeout)
			err = w.owner.request(getCtx, apiKVRange, PackKeyRange(w.path, end), func(d *json.Decoder) error { return d.Decode(&snapshot) })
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
			watchCtx, cancel := context.WithTimeout(ctx, duration(o.RequestTimeout, defaultWatchTimeout))
			req, createErr := w.owner.CreateRequestWatch(watchCtx, w.path, w.end, revision+1, o.PrevKV, o.ProgressNotify)
			if createErr != nil {
				cancel()
				return
			}
			canceled := false
			err = w.owner.executeRequest(req, func(d *json.Decoder) error {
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
						canceled = true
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
			// Scheduled timeout, clean HTTP EOF, and server cancellation are
			// normal watch lifecycles; waiting RetryInterval would needlessly
			// leave a gap in discovery updates.
			immediate = canceled || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF)
		}
		if immediate {
			continue
		}
		if !waitFor(ctx, duration(o.RetryInterval, defaultWatchRetryInterval)) {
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
