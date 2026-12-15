package security

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

var (
	ErrInvalidURL  = errors.New("invalid webhook url")
	ErrBlockedHost = errors.New("target ip is blocked by ssrf policy")
)

var blockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),      // "This" network / unspecified
	netip.MustParsePrefix("10.0.0.0/8"),     // RFC1918 private
	netip.MustParsePrefix("100.64.0.0/10"),  // CGNAT
	netip.MustParsePrefix("127.0.0.0/8"),    // IPv4 loopback
	netip.MustParsePrefix("169.254.0.0/16"), // Link-local / cloud metadata
	netip.MustParsePrefix("172.16.0.0/12"),  // RFC1918 private
	netip.MustParsePrefix("192.0.0.0/24"),   // IETF protocol assignments
	netip.MustParsePrefix("192.168.0.0/16"), // RFC1918 private
	netip.MustParsePrefix("198.18.0.0/15"),  // Benchmarking
	netip.MustParsePrefix("224.0.0.0/4"),    // IPv4 multicast
	netip.MustParsePrefix("240.0.0.0/4"),    // Reserved
	netip.MustParsePrefix("::/128"),         // IPv6 unspecified
	netip.MustParsePrefix("::1/128"),        // IPv6 loopback
	netip.MustParsePrefix("fc00::/7"),       // IPv6 unique local
	netip.MustParsePrefix("fe80::/10"),      // IPv6 link-local
	netip.MustParsePrefix("ff00::/8"),       // IPv6 multicast
}

// ValidateWebhookURL checks URL syntax, scheme, and (when allowPrivate is false)
// rejects literal private/loopback/metadata IP hosts at registration time.
// Connection-time checking is still enforced by SafeDialContext to block DNS rebinding.
func ValidateWebhookURL(rawURL string, allowPrivate bool) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidURL, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("%w: scheme must be http or https", ErrInvalidURL)
	}
	host := parsed.Hostname()
	if host == "" {
		return fmt.Errorf("%w: missing host", ErrInvalidURL)
	}
	if !allowPrivate {
		if strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost") {
			return fmt.Errorf("%w: localhost is not allowed", ErrBlockedHost)
		}
		if addr, err := netip.ParseAddr(host); err == nil && IsBlockedAddr(addr) {
			return fmt.Errorf("%w: %s", ErrBlockedHost, addr)
		}
	}
	return nil
}

// IsBlockedAddr normalizes IPv4-mapped IPv6 addresses (e.g. ::ffff:127.0.0.1)
// and checks whether the address falls inside any non-public range.
func IsBlockedAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsMulticast() || addr.IsUnspecified() {
		return true
	}
	for _, prefix := range blockedPrefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// NewSafeHTTPClient returns an http.Client with strict timeout, redirect disabling,
// and a DNS-rebinding-resistant DialContext when allowPrivate is false.
func NewSafeHTTPClient(timeout time.Duration, allowPrivate bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}

	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if allowPrivate {
				return dialer.DialContext(ctx, network, addr)
			}
			return safeDialContext(ctx, dialer, net.DefaultResolver, network, addr)
		},
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: timeout,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		// Do not follow redirects; prevents 302 bounces into internal hosts.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// safeDialContext resolves DNS once, validates EVERY resolved IP, and dials the
// exact validated IP literal—preventing DNS rebinding (TOCTOU) attacks.
func safeDialContext(ctx context.Context, dialer *net.Dialer, resolver *net.Resolver, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("%w: split host/port: %v", ErrInvalidURL, err)
	}

	var candidates []netip.Addr
	if parsed, err := netip.ParseAddr(host); err == nil {
		if IsBlockedAddr(parsed) {
			return nil, fmt.Errorf("%w: %s", ErrBlockedHost, parsed)
		}
		candidates = append(candidates, parsed.Unmap())
	} else {
		ips, err := resolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("resolve host %s: %w", host, err)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("%w: no ips resolved for %s", ErrBlockedHost, host)
		}
		for _, ip := range ips {
			parsed, ok := netip.AddrFromSlice(ip.IP)
			if !ok {
				return nil, fmt.Errorf("%w: invalid resolved ip for %s", ErrBlockedHost, host)
			}
			parsed = parsed.Unmap()
			if IsBlockedAddr(parsed) {
				return nil, fmt.Errorf("%w: %s resolved to %s", ErrBlockedHost, host, parsed)
			}
			candidates = append(candidates, parsed)
		}
	}

	var lastErr error
	for _, candidate := range candidates {
		conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(candidate.String(), port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}
