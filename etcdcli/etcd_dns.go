package etcdcli

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"time"
)

const dualStackNetwork = "ip"

type resolvedHost struct {
	addresses []netip.Addr
	expires   time.Time
}

// registryDialer caches successful lookups for the configured libcurl DNS cache lifetime.
func registryDialer(d *net.Dialer, ttl time.Duration) func(context.Context, string, string) (net.Conn, error) {
	if ttl == 0 {
		return d.DialContext
	}
	resolver := d.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	cache := make(map[string]resolvedHost)
	var mu sync.Mutex
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		if _, err := netip.ParseAddr(host); err == nil {
			return d.DialContext(ctx, network, addr)
		}
		if d.Timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, d.Timeout)
			defer cancel()
		}
		now := time.Now()
		mu.Lock()
		entry, ok := cache[host]
		mu.Unlock()
		if !ok || ttl > 0 && !now.Before(entry.expires) {
			ips, err := resolver.LookupNetIP(ctx, dualStackNetwork, host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, &net.DNSError{Name: host, Err: "empty address list", IsNotFound: true}
			}
			entry = resolvedHost{addresses: ips, expires: now.Add(ttl)}
			mu.Lock()
			if ttl > 0 {
				for k, v := range cache {
					if !now.Before(v.expires) {
						delete(cache, k)
					}
				}
			}
			cache[host] = entry
			mu.Unlock()
		}
		var last error
		for _, ip := range entry.addresses {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			conn, err := d.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if err == nil {
				return conn, nil
			}
			last = err
		}
		return nil, last
	}
}
