package security

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
)

func TestIsBlockedAddr(t *testing.T) {
	tests := []struct {
		ip      string
		blocked bool
	}{
		{"127.0.0.1", true},
		{"10.0.0.1", true},
		{"172.16.5.10", true},
		{"192.168.1.1", true},
		{"169.254.169.254", true},
		{"100.64.0.1", true},
		{"0.0.0.0", true},
		{"224.0.0.1", true},
		{"::1", true},
		{"fe80::1", true},
		{"fc00::1", true},
		{"::ffff:127.0.0.1", true},
		{"::ffff:169.254.169.254", true},
		{"93.184.216.34", false},
		{"1.1.1.1", false},
		{"2606:2800:220:1:248:1893:25c8:1946", false},
	}

	for _, tc := range tests {
		addr := netip.MustParseAddr(tc.ip)
		got := IsBlockedAddr(addr)
		if got != tc.blocked {
			t.Errorf("IsBlockedAddr(%s) = %v, want %v", tc.ip, got, tc.blocked)
		}
	}
}

func TestValidateWebhookURL(t *testing.T) {
	blocked := []string{
		"http://127.0.0.1:5432/hook",
		"http://localhost:8080/hook",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.5/internal",
		"http://[::1]:8080/hook",
		"ftp://example.com/hook",
		"not-a-url",
	}
	for _, u := range blocked {
		if err := ValidateWebhookURL(u, false); err == nil {
			t.Errorf("expected ValidateWebhookURL(%q, false) to fail", u)
		}
	}

	if err := ValidateWebhookURL("https://example.com/webhooks", false); err != nil {
		t.Errorf("expected public https url to pass, got %v", err)
	}
	if err := ValidateWebhookURL("http://127.0.0.1:9090/webhook", true); err != nil {
		t.Errorf("expected localhost url to pass when allowPrivate=true, got %v", err)
	}
}

func TestSafeDialContextBlocksLiteralPrivateIPs(t *testing.T) {
	dialer := &net.Dialer{}
	_, err := safeDialContext(context.Background(), dialer, net.DefaultResolver, "tcp", "127.0.0.1:80")
	if !errors.Is(err, ErrBlockedHost) {
		t.Fatalf("expected ErrBlockedHost for 127.0.0.1, got %v", err)
	}
	_, err = safeDialContext(context.Background(), dialer, net.DefaultResolver, "tcp", "169.254.169.254:80")
	if !errors.Is(err, ErrBlockedHost) {
		t.Fatalf("expected ErrBlockedHost for metadata ip, got %v", err)
	}
}
