package collector

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/probe"
)

// TestIsSandboxListener pins the loopback rule shared with the backend's
// service discovery: only Docker's non-canonical loopback sockets are the
// host's sandbox, and every other address — including one that cannot be
// parsed — is left for attribution.
func TestIsSandboxListener(t *testing.T) {
	cases := []struct {
		name    string
		address string
		want    bool
	}{
		{name: "docker resolver", address: "127.0.0.11", want: true},
		{name: "other loopback", address: "127.0.0.2", want: true},
		{name: "ipv4-mapped loopback", address: "::ffff:127.0.0.11", want: true},
		{name: "loopback with prefix", address: "127.0.0.11/8", want: true},
		{name: "loopback with zone", address: "127.0.0.11%eth0", want: true},
		{name: "canonical ipv4 loopback", address: "127.0.0.1", want: false},
		{name: "canonical ipv6 loopback", address: "::1", want: false},
		{name: "mapped canonical loopback", address: "::ffff:127.0.0.1", want: false},
		{name: "wildcard", address: "0.0.0.0", want: false},
		{name: "interface address", address: "10.0.0.5", want: false},
		{name: "link-local with zone", address: "fe80::1%eth0", want: false},
		{name: "unparseable", address: "not-an-address", want: false},
		{name: "empty", address: "", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			port := ListeningPort{Protocol: "tcp", Address: tc.address, Port: 8080}
			if got := isSandboxListener(port); got != tc.want {
				t.Errorf("isSandboxListener(%q) = %v, want %v", tc.address, got, tc.want)
			}
		})
	}
}

// TestInferServicesSkipsSandboxListenersAndAttributesCataloguePorts covers the
// simulated host's shape: nginx binds 8080 as root and redis 6379 on loopback,
// so as an unprivileged agent it cannot name either socket's owner, and Docker's
// embedded resolver holds a UDP and a TCP socket on 127.0.0.11. nginx's port
// comes from the catalogue and the resolver sockets produce no generic row.
func TestInferServicesSkipsSandboxListenersAndAttributesCataloguePorts(t *testing.T) {
	c := &Collector{
		probe: func(_ context.Context, checks []probe.Check) []probe.Result {
			results := make([]probe.Result, len(checks))
			for i, check := range checks {
				results[i] = probe.Result{Name: check.Name, Status: probe.StatusOK}
			}
			return results
		},
		clock: func() time.Time { return time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC) },
	}
	inv := &Inventory{
		Systemd:   false,
		Processes: []Process{{PID: 21, Name: "nginx"}, {PID: 55, Name: "redis-server"}},
		ListeningPorts: []ListeningPort{
			{Protocol: "tcp", Address: "0.0.0.0", Port: 8080},
			{Protocol: "tcp", Address: "127.0.0.1", Port: 6379},
			{Protocol: "udp", Address: "127.0.0.11", Port: 35041},
			{Protocol: "tcp", Address: "127.0.0.11", Port: 46713},
		},
	}

	services := c.inferServices(context.Background(), inv)

	if len(services) != 2 {
		t.Fatalf("inferServices = %+v, want exactly nginx and redis and no generic row", services)
	}
	bySignature := make(map[string]Service, len(services))
	for _, service := range services {
		bySignature[service.Signature] = service
	}
	nginx, ok := bySignature["nginx"]
	if !ok {
		t.Fatalf("inferServices = %+v, want an nginx row", services)
	}
	if !slices.Equal(nginx.Ports, []int{8080}) {
		t.Errorf("nginx ports = %v, want [8080] from the catalogue", nginx.Ports)
	}
	if nginx.State != "active" {
		t.Errorf("nginx state = %q, want active", nginx.State)
	}
	redis, ok := bySignature["redis"]
	if !ok {
		t.Fatalf("inferServices = %+v, want a redis row", services)
	}
	if !slices.Equal(redis.Ports, []int{6379}) {
		t.Errorf("redis ports = %v, want [6379]", redis.Ports)
	}
	if _, generic := bySignature[serviceSignatureGeneric]; generic {
		t.Errorf("inferServices reported a generic row for the sandbox resolver: %+v", services)
	}
}
