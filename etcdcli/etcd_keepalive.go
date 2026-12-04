package etcdcli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
)

type EtcdKeepalive struct {
	mu                       sync.Mutex
	owner                    *EtcdCluster
	path                     string
	value                    string
	checker                  func(string) bool
	generation, applied      uint64
	lease                    int64
	checked, passed, hasData bool
	attempts                 int
	cancel                   context.CancelFunc
	closedEpoch              uint64
	removed                  bool
	running, queued          bool
}

func NewEtcdKeepalive(owner *EtcdCluster, path string) *EtcdKeepalive {
	return &EtcdKeepalive{owner: owner, path: path, generation: 1}
}
func (a *EtcdKeepalive) GetPath() string        { return a.path }
func (a *EtcdKeepalive) GetOwner() *EtcdCluster { return a.owner }
func (a *EtcdKeepalive) GetValue() string       { a.mu.Lock(); defer a.mu.Unlock(); return a.value }
func (a *EtcdKeepalive) SetValue(value string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if value != a.value {
		a.value = value
		a.generation++
	}
}
func (a *EtcdKeepalive) ResetValueChanged() { a.mu.Lock(); a.generation++; a.mu.Unlock() }
func (a *EtcdKeepalive) SetChecker(fn func(string) bool) {
	a.mu.Lock()
	a.checker = fn
	a.checked = false
	a.passed = false
	a.generation++
	a.mu.Unlock()
}
func (a *EtcdKeepalive) SetCheckerValue(value string) {
	var expected struct{ Identity string }
	_ = json.Unmarshal([]byte(value), &expected)
	a.SetChecker(func(old string) bool {
		if old == "" {
			return true
		}
		if expected.Identity != "" {
			var other struct{ Identity string }
			if json.NewDecoder(bytes.NewBufferString(old)).Decode(&other) == nil {
				return other.Identity == "" || other.Identity == expected.Identity
			}
		}
		return old == value
	})
}
func (a *EtcdKeepalive) CheckStatus() (checked, passed, hasData bool, attempts int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.checked, a.passed, a.hasData, a.attempts
}
func (a *EtcdKeepalive) IsCheckRun() bool    { checked, _, _, _ := a.CheckStatus(); return checked }
func (a *EtcdKeepalive) IsCheckPassed() bool { _, passed, _, _ := a.CheckStatus(); return passed }
func (a *EtcdKeepalive) HasData() bool       { _, _, data, _ := a.CheckStatus(); return data }
func (a *EtcdKeepalive) GetCheckTimes() int  { _, _, _, tries := a.CheckStatus(); return tries }
func (a *EtcdKeepalive) Close(resetHasData bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cancel != nil {
		a.cancel()
	}
	a.closedEpoch++
	a.generation++
	a.checked = false
	a.passed = false
	a.checker = nil
	a.attempts = 0
	if resetHasData {
		a.hasData = false
	}
}
func (a *EtcdKeepalive) Active() {
	if a.owner != nil {
		a.owner.Tick()
	}
}

func (a *EtcdKeepalive) refresh(ctx context.Context, c *EtcdCluster, lease int64) error {
	a.mu.Lock()
	if a.removed {
		a.mu.Unlock()
		return nil
	}
	value, gen, fn, check := a.value, a.generation, a.checker, !a.checked || !a.passed
	clean := a.lease == lease && gen == a.applied
	if !check && clean {
		a.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	a.cancel = cancel
	epoch := a.closedEpoch
	a.mu.Unlock()
	defer func() {
		cancel()
		a.mu.Lock()
		a.cancel = nil
		a.mu.Unlock()
	}()
	if check {
		a.mu.Lock()
		a.attempts++
		a.mu.Unlock()
		var old string
		if fn != nil {
			r, err := c.Range(ctx, a.path, "", 1, 0)
			if err != nil {
				return err
			}
			if len(r.KVs) > 0 {
				old = string(r.KVs[0].Value)
			}
		}
		passed := fn == nil || fn(old)
		a.mu.Lock()
		if a.generation != gen {
			a.mu.Unlock()
			return nil
		}
		a.checked = true
		a.passed = passed
		a.mu.Unlock()
		if !passed {
			return errors.New("etcd registration identity conflict")
		}
	}
	if err := c.Put(ctx, a.path, []byte(value), lease, false, false, false); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a.mu.Lock()
	removed := a.closedEpoch != epoch
	if !removed {
		a.applied = gen
		a.lease = lease
		a.hasData = true
	}
	a.mu.Unlock()
	if removed && !slices.Contains(c.actors, a) {
		c.queueDelete(a.path)
	}
	return nil
}
func (c *EtcdCluster) queueDelete(path string) {
	for _, actor := range c.actors {
		if actor.path == path {
			return
		}
	}
	c.deletions[path] = 0
}
func (c *EtcdCluster) AddKeepalive(a *EtcdKeepalive) bool {
	c.mu.Lock()
	c.initLocked()
	if c.closing || a == nil || a.owner != c || slices.Contains(c.actors, a) {
		c.mu.Unlock()
		return false
	}
	delete(c.deletions, a.path)
	a.mu.Lock()
	a.removed = false
	a.checked = false
	a.passed = false
	a.generation++
	a.mu.Unlock()
	if !c.enableLease {
		c.enableLease = true
		c.leaseEpoch++
	}
	c.actors = append(c.actors, a)
	c.ready = false
	active := c.running && c.lease != 0
	c.mu.Unlock()
	if active {
		c.startActor(a)
	} else {
		c.Tick()
	}
	return true
}
func (c *EtcdCluster) RemoveKeepalive(a *EtcdKeepalive) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if a == nil {
		return false
	}
	retryIndex := slices.Index(c.retryActors, a)
	if retryIndex >= 0 {
		c.retryActors = slices.Delete(c.retryActors, retryIndex, retryIndex+1)
	}
	i := slices.Index(c.actors, a)
	if i < 0 && retryIndex < 0 {
		return false
	}
	if i >= 0 {
		c.actors = slices.Delete(c.actors, i, i+1)
	}
	_, _, hasData, _ := a.CheckStatus()
	if hasData {
		c.queueDelete(a.path)
	}
	a.mu.Lock()
	a.removed = true
	a.mu.Unlock()
	a.Close(hasData)
	return true
}

func (c *EtcdCluster) AddRetryKeepalive(a *EtcdKeepalive) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || a == nil || a.owner != c || slices.Contains(c.retryActors, a) {
		return false
	}
	c.enableLease = true
	a.mu.Lock()
	a.removed = false
	a.mu.Unlock()
	c.retryActors = append(c.retryActors, a)
	return true
}
