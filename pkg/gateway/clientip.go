package gateway

import (
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
)

// ── Trusted client identity ─────────────────────────────────────────────────
//
// The live topology is Cloudflare → Caddy (same host, :443) → this process.
// The origin also answers directly on its own address, so a caller can skip
// Cloudflare and send any CF-Connecting-IP it likes. The header is therefore
// honoured only when the hop that reached Caddy is itself a Cloudflare edge:
//
//   - gin trusts only loopback as a proxy (ConfigureClientIP), and reads only
//     X-Forwarded-For. Production's Caddy (2.6, no trusted_proxies setting)
//     REPLACES X-Forwarded-For with the address of its direct peer. A Caddy
//     that lists Cloudflare under trusted_proxies would APPEND the peer
//     instead. Either way the last entry is the address Caddy saw connect,
//     and c.ClientIP(), which walks X-Forwarded-For from the right and stops
//     at the first untrusted entry, returns exactly that: the Cloudflare
//     edge for real traffic, the caller itself for a direct hit.
//   - If that hop is inside Cloudflare's published ranges, CF-Connecting-IP
//     (which Cloudflare overwrites) is the visitor. Otherwise the hop is.
//
// X-Real-IP is deliberately not read: Caddy passes it through untouched, so
// a direct caller could set it. gin's TrustedPlatform stays empty because
// gin.PlatformCloudflare trusts CF-Connecting-IP from anyone.

// CloudflareRangesFetched is the date DefaultCloudflareRanges was copied from
// https://www.cloudflare.com/ips-v4 and https://www.cloudflare.com/ips-v6
// (the same list as deploy/Caddyfile.example). Re-check it quarterly; set
// PDI_CLOUDFLARE_RANGES to override without a rebuild.
const CloudflareRangesFetched = "2026-11-30"

// DefaultCloudflareRanges are Cloudflare's published edge ranges as of
// CloudflareRangesFetched.
var DefaultCloudflareRanges = []string{
	"173.245.48.0/20", "103.21.244.0/22", "103.22.200.0/22", "103.31.4.0/22",
	"141.101.64.0/18", "108.162.192.0/18", "190.93.240.0/20", "188.114.96.0/20",
	"197.234.240.0/22", "198.41.128.0/17", "162.158.0.0/15", "104.16.0.0/13",
	"104.24.0.0/14", "172.64.0.0/13", "131.0.72.0/22",
	"2400:cb00::/32", "2606:4700::/32", "2803:f800::/32", "2405:b500::/32",
	"2405:8100::/32", "2a06:98c0::/29", "2c0f:f248::/32",
}

// EnvCloudflareRanges overrides DefaultCloudflareRanges (comma-separated CIDRs).
const EnvCloudflareRanges = "PDI_CLOUDFLARE_RANGES"

var cloudflareNets atomic.Pointer[[]*net.IPNet]

func init() {
	nets, err := parseCIDRs(DefaultCloudflareRanges)
	if err != nil {
		panic(err) // compiled-in list; a typo here is a programming error
	}
	cloudflareNets.Store(&nets)
}

func parseCIDRs(cidrs []string) ([]*net.IPNet, error) {
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, c := range cidrs {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		_, n, err := net.ParseCIDR(c)
		if err != nil {
			return nil, fmt.Errorf("cloudflare range %q: %w", c, err)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no cloudflare ranges given")
	}
	return out, nil
}

// SetCloudflareRanges replaces the trusted Cloudflare ranges.
func SetCloudflareRanges(cidrs []string) error {
	nets, err := parseCIDRs(cidrs)
	if err != nil {
		return err
	}
	cloudflareNets.Store(&nets)
	return nil
}

// CloudflareRangesFromEnv applies PDI_CLOUDFLARE_RANGES when set. It returns
// a description of what is in force, for the startup log.
func CloudflareRangesFromEnv() (string, error) {
	v := strings.TrimSpace(os.Getenv(EnvCloudflareRanges))
	if v == "" {
		return fmt.Sprintf("%d compiled-in ranges fetched %s", len(DefaultCloudflareRanges), CloudflareRangesFetched), nil
	}
	parts := strings.Split(v, ",")
	if err := SetCloudflareRanges(parts); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d ranges from %s", len(*cloudflareNets.Load()), EnvCloudflareRanges), nil
}

// IsCloudflareIP reports whether ip is inside the trusted Cloudflare ranges.
func IsCloudflareIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	for _, n := range *cloudflareNets.Load() {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// ConfigureClientIP sets the engine up so c.ClientIP() is the address the
// local reverse proxy saw connect: only the given proxies are trusted, only
// X-Forwarded-For is read, and no platform header is trusted.
func ConfigureClientIP(r *gin.Engine, trustedProxies []string) error {
	r.ForwardedByClientIP = true
	r.RemoteIPHeaders = []string{"X-Forwarded-For"}
	r.TrustedPlatform = ""
	return r.SetTrustedProxies(trustedProxies)
}

// ClientKey resolves the per-client budget bucket for a request, returning
// the key and where it came from ("CF-Connecting-IP", "peer", "RemoteIP" or
// "none"). See the comment at the top of this file for the trust rule.
//
// Keys are normalised: IPv4-mapped IPv6 folds to IPv4, alternate spellings
// collapse, and IPv6 is keyed by its /64 (one home connection is usually a
// whole /64, so per-address keys let one household mint unlimited buckets).
func ClientKey(c *gin.Context) (key string, source string) {
	hop := c.ClientIP()
	if IsCloudflareIP(net.ParseIP(strings.TrimSpace(hop))) {
		if ip := parseIPKey(c.GetHeader("CF-Connecting-IP")); ip != "" {
			return ip, "CF-Connecting-IP"
		}
	}
	if ip := parseIPKey(hop); ip != "" {
		if c.GetHeader("CF-Connecting-IP") != "" {
			warnSharedBucket(hop)
		}
		return ip, "peer"
	}
	if ip := parseIPKey(c.RemoteIP()); ip != "" {
		return ip, "RemoteIP"
	}
	return UnknownClientKey, "none"
}

// lastSharedBucketWarn rate-limits warnSharedBucket (unix seconds).
var lastSharedBucketWarn atomic.Int64

// warnSharedBucket logs, at most once an hour, that a request carried
// CF-Connecting-IP but its hop was not a Cloudflare address, so the budget
// key fell back to the hop. When the hop is loopback or private, the local
// proxy is not sending X-Forwarded-For (every visitor then shares one
// bucket); when it is public, Cloudflare may have added a range the
// compiled-in list lacks (set PDI_CLOUDFLARE_RANGES). The visitor's address
// is never logged, only the hop.
func warnSharedBucket(hop string) {
	now := time.Now().Unix()
	last := lastSharedBucketWarn.Load()
	if now-last < 3600 || !lastSharedBucketWarn.CompareAndSwap(last, now) {
		return
	}
	kind := "a public address outside the Cloudflare ranges (a new Cloudflare range? set " + EnvCloudflareRanges + ")"
	if ip := net.ParseIP(strings.TrimSpace(hop)); ip != nil && (ip.IsLoopback() || ip.IsPrivate()) {
		kind = "loopback or private: the proxy is not sending X-Forwarded-For, so visitors may share one chat budget"
	}
	log.Printf("gateway: a request carried CF-Connecting-IP but its hop %s is %s; keyed by the hop (warning at most hourly)", hop, kind)
}

func parseIPKey(v string) string {
	v = strings.TrimSpace(v)
	if v == "" || len(v) > 64 {
		return ""
	}
	ip := net.ParseIP(v)
	if ip == nil {
		return ""
	}
	if v4 := ip.To4(); v4 != nil {
		return v4.String()
	}
	return ip.Mask(net.CIDRMask(64, 128)).String() + "/64"
}
