package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/fleetview/fleetview/agent/internal/config"
	"github.com/fleetview/fleetview/agent/internal/probe"
	gopsutil "github.com/shirou/gopsutil/v4/net"
)

// socketRow is one socket-table row under construction: the fields /proc/net
// and gopsutil populate, named so a table reads as the host it describes.
type socketRow struct {
	family   uint32
	sockType uint32
	status   string
	laddr    string
	lport    uint32
	raddr    string
	rport    uint32
	pid      int32
}

// stat renders the row as gopsutil reports it.
func (r socketRow) stat() gopsutil.ConnectionStat {
	return gopsutil.ConnectionStat{
		Family: r.family,
		Type:   r.sockType,
		Status: r.status,
		Laddr:  gopsutil.Addr{IP: r.laddr, Port: r.lport},
		Raddr:  gopsutil.Addr{IP: r.raddr, Port: r.rport},
		Pid:    r.pid,
	}
}

// familyFor picks the address family a literal belongs to, the way the kernel's
// two tables do: a literal carrying a colon is AF_INET6.
func familyFor(address string) uint32 {
	if strings.Contains(address, ":") {
		return syscall.AF_INET6
	}
	return syscall.AF_INET
}

func tcpRow(status, laddr string, lport uint32, raddr string, rport uint32, pid int32) socketRow {
	return socketRow{
		family:   familyFor(laddr),
		sockType: syscall.SOCK_STREAM,
		status:   status,
		laddr:    laddr,
		lport:    lport,
		raddr:    raddr,
		rport:    rport,
		pid:      pid,
	}
}

func udpRow(laddr string, lport uint32, raddr string, rport uint32, pid int32) socketRow {
	return socketRow{
		family:   familyFor(laddr),
		sockType: syscall.SOCK_DGRAM,
		status:   "NONE",
		laddr:    laddr,
		lport:    lport,
		raddr:    raddr,
		rport:    rport,
		pid:      pid,
	}
}

func statsFrom(rows ...socketRow) []gopsutil.ConnectionStat {
	out := make([]gopsutil.ConnectionStat, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.stat())
	}
	return out
}

func staticSource(stats []gopsutil.ConnectionStat) connSource {
	return func(context.Context) ([]gopsutil.ConnectionStat, error) { return stats, nil }
}

// ownerNames is the process table index a collection passes in: pid to name, as
// processNamesByPID builds it.
func ownerNames(pairs ...any) map[int32]string {
	owners := make(map[int32]string, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		owners[pairs[i].(int32)] = pairs[i+1].(string)
	}
	return owners
}

// TestCollectPortsClassification pins what one socket table becomes: a TCP
// listener, an IPv6 listener, a bound UDP socket, two established connections
// and a listener whose owner the agent may not name — with the rows that belong
// in neither list (a UNIX socket, a TCP socket in TIME_WAIT, a connected UDP
// socket, a TCP LISTEN row whose local port is 0 and an ESTABLISHED row with an
// empty remote IP) left out, and the sort order that makes two reports
// comparable.
//
// The last two rows are classifySocket's ignored sub-branches, and both guards
// change the outcome rather than only a diagnostic: portRepresentable(0) is
// true, so the nonzero-local-port guard is the only thing keeping a port-0
// listener out of the listening list, and only the non-empty-remote-IP guard
// keeps an ESTABLISHED row from being reported with an empty remote address.
func TestCollectPortsClassification(t *testing.T) {
	rows := []socketRow{
		tcpRow(listenState, "0.0.0.0", 80, "", 0, 21),
		tcpRow(establishedState, "10.0.0.5", 44100, "10.0.0.6", 8080, 30),
		udpRow("127.0.0.1", 53, "", 0, 55),
		// A listener bound to a specific address, owned by a process the agent
		// cannot see: reported with pid 0 and no name, never dropped. Dropping
		// it would hide every service running as another user — a root-owned
		// socket is invisible to an unprivileged agent's /proc read — from both
		// the Services tab and the topology graph.
		tcpRow(listenState, "127.0.0.1", 6379, "", 0, 0),
		// An IPv6 listener reports protocol "tcp": the backend's Literal admits
		// only tcp and udp, so the address family travels in the address.
		tcpRow(listenState, "::", 443, "", 0, 21),
		tcpRow(establishedState, "10.0.0.5", 44101, "10.0.0.6", 5432, 31),
		// Rows this report carries nothing about.
		{family: syscall.AF_UNIX, sockType: syscall.SOCK_STREAM, status: "NONE", pid: 1},
		{family: syscall.AF_INET, sockType: syscall.SOCK_RAW, status: "NONE", laddr: "10.0.0.5", pid: 1},
		tcpRow("TIME_WAIT", "10.0.0.5", 53000, "10.0.0.9", 443, 0),
		udpRow("10.0.0.5", 31337, "10.0.0.7", 514, 40),
		// A TCP LISTEN row with local port 0 is not a bound port a service
		// waits on, and portRepresentable(0) is true, so classifySocket's
		// nonzero-local-port guard is the only thing that keeps it out of the
		// listening list.
		tcpRow(listenState, "0.0.0.0", 0, "", 0, 21),
		// An ESTABLISHED row with an empty remote IP names no remote endpoint
		// the topology map could draw, so it belongs in neither list; the
		// remote port is set and both ports fit the report's field, so only
		// the empty-remote-IP guard excludes it.
		tcpRow(establishedState, "10.0.0.5", 44102, "", 8080, 30),
	}

	c := &Collector{}
	owners := ownerNames(int32(21), "nginx", int32(30), "app", int32(31), "psql", int32(55), "redis-server")

	listening, established, err := c.collectPorts(context.Background(), staticSource(statsFrom(rows...)), owners)
	if err != nil {
		t.Fatalf("collectPorts returned %v, want no error", err)
	}

	wantListening := []ListeningPort{
		{Protocol: protocolUDP, Address: "127.0.0.1", Port: 53, PID: 55, ProcessName: "redis-server"},
		{Protocol: protocolTCP, Address: "0.0.0.0", Port: 80, PID: 21, ProcessName: "nginx"},
		{Protocol: protocolTCP, Address: "::", Port: 443, PID: 21, ProcessName: "nginx"},
		{Protocol: protocolTCP, Address: "127.0.0.1", Port: 6379, PID: 0, ProcessName: ""},
	}
	if !slices.Equal(listening, wantListening) {
		t.Errorf("listening = %+v\nwant        %+v", listening, wantListening)
	}

	wantEstablished := []Connection{
		{Protocol: protocolTCP, LocalAddress: "10.0.0.5", LocalPort: 44101, RemoteAddress: "10.0.0.6", RemotePort: 5432, State: establishedState, PID: 31, ProcessName: "psql"},
		{Protocol: protocolTCP, LocalAddress: "10.0.0.5", LocalPort: 44100, RemoteAddress: "10.0.0.6", RemotePort: 8080, State: establishedState, PID: 30, ProcessName: "app"},
	}
	if !slices.Equal(established, wantEstablished) {
		t.Errorf("established = %+v\nwant            %+v", established, wantEstablished)
	}

	// Neither ignored row may surface in either list. The slices.Equal checks
	// above already imply their absence; these loops say which two guards they
	// pin, because portRepresentable(0) is true and a dropped guard would
	// publish port 0 as a listening port or an empty remote address as an edge.
	for _, port := range listening {
		if port.Port == 0 {
			t.Errorf("listening row %+v has port 0, want no listener with an unbound local port", port)
		}
	}
	for _, conn := range established {
		if conn.RemoteAddress == "" {
			t.Errorf("connection %+v has an empty remote address, want every connection to name a remote endpoint", conn)
		}
	}

	// The unknown owner keeps pid 0 and an empty name but stays in the report:
	// the port is a fact about the host whatever its owner.
	var unnamed bool
	for _, port := range listening {
		if port.Port == 6379 {
			unnamed = true
			if port.PID != 0 || port.ProcessName != "" {
				t.Errorf("unnamed listener = %+v, want pid 0 and an empty process name", port)
			}
		}
	}
	if !unnamed {
		t.Error("the listener with no pid was dropped from the report")
	}
}

// TestCollectPortsJSONKeys pins the wire keys the control plane reads: the
// backend's ListeningPort and ConnectionInfo declare exactly these names, and a
// rename here would drop the value from every report.
func TestCollectPortsJSONKeys(t *testing.T) {
	c := &Collector{}
	stats := statsFrom(
		tcpRow(listenState, "0.0.0.0", 8080, "", 0, 21),
		tcpRow(establishedState, "10.0.0.5", 44100, "10.0.0.6", 8080, 30),
	)
	owners := ownerNames(int32(21), "nginx", int32(30), "app")
	listening, established, err := c.collectPorts(context.Background(), staticSource(stats), owners)
	if err != nil {
		t.Fatalf("collectPorts returned %v, want no error", err)
	}

	cases := []struct {
		name string
		rows any
		want []string
	}{
		{
			name: "listening",
			rows: listening,
			want: []string{"address", "pid", "port", "process", "protocol"},
		},
		{
			name: "connections",
			rows: established,
			want: []string{
				"local_address", "local_port", "pid", "process", "protocol",
				"remote_address", "remote_port", "state",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := json.Marshal(tc.rows)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			var decoded []map[string]json.RawMessage
			if err := json.Unmarshal(encoded, &decoded); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if len(decoded) != 1 {
				t.Fatalf("encoded %d rows, want 1", len(decoded))
			}
			keys := make([]string, 0, len(decoded[0]))
			for key := range decoded[0] {
				keys = append(keys, key)
			}
			slices.Sort(keys)
			if !slices.Equal(keys, tc.want) {
				t.Errorf("JSON keys = %v, want %v", keys, tc.want)
			}
		})
	}
}

// TestCollectPortsDeterministicJSON is the property the topology fixture relies
// on: the same socket table, in any order the kernel returns it, marshals to
// byte-identical JSON — so two reports of an unchanged host compare equal.
func TestCollectPortsDeterministicJSON(t *testing.T) {
	rows := []socketRow{
		tcpRow(listenState, "0.0.0.0", 8080, "", 0, 21),
		tcpRow(listenState, "127.0.0.1", 6379, "", 0, 0),
		udpRow("127.0.0.1", 53, "", 0, 55),
		tcpRow(establishedState, "10.0.0.5", 44100, "10.0.0.6", 8080, 30),
		tcpRow(establishedState, "10.0.0.5", 44101, "10.0.0.6", 5432, 31),
		tcpRow(establishedState, "10.0.0.5", 44102, "10.0.0.7", 5432, 32),
	}
	owners := ownerNames(int32(21), "nginx", int32(30), "app", int32(31), "psql", int32(55), "redis-server")

	marshal := func(stats []gopsutil.ConnectionStat) string {
		t.Helper()
		listening, established, err := (&Collector{}).collectPorts(context.Background(), staticSource(stats), owners)
		if err != nil {
			t.Fatalf("collectPorts returned %v, want no error", err)
		}
		encoded, err := json.Marshal(struct {
			Listening   []ListeningPort `json:"listening_ports"`
			Connections []Connection    `json:"connections"`
		}{listening, established})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return string(encoded)
	}

	first := marshal(statsFrom(rows...))
	again := marshal(statsFrom(rows...))
	if first != again {
		t.Errorf("two collections of one table differ:\n%s\n%s", first, again)
	}
	reversed := slices.Clone(rows)
	slices.Reverse(reversed)
	if got := marshal(statsFrom(reversed...)); got != first {
		t.Errorf("a reordered table marshals differently:\n%s\n%s", got, first)
	}
}

// TestCollectPortsCaps pins the two ceilings: a busy host is truncated, the
// listening cut keeps the lowest ports, and both lists stay sorted after it.
func TestCollectPortsCaps(t *testing.T) {
	const listeningRows = maxReportListeningPorts + 500
	const connectionRows = maxReportConnections + 500

	listeningInput := make([]socketRow, 0, listeningRows)
	for i := 1; i <= listeningRows; i++ {
		listeningInput = append(listeningInput, tcpRow(listenState, "0.0.0.0", uint32(i), "", 0, int32(i)))
	}
	connectionInput := make([]socketRow, 0, connectionRows)
	for i := 1; i <= connectionRows; i++ {
		connectionInput = append(
			connectionInput,
			tcpRow(establishedState, "10.0.0.5", 40000, "10.9.9.9", uint32(i), int32(i)),
		)
	}
	rows := append(listeningInput, connectionInput...)
	slices.Reverse(rows)

	listening, established, err := (&Collector{}).collectPorts(
		context.Background(),
		staticSource(statsFrom(rows...)),
		map[int32]string{},
	)
	if err != nil {
		t.Fatalf("collectPorts returned %v, want no error", err)
	}
	if len(listening) != maxReportListeningPorts {
		t.Fatalf("listening rows = %d, want %d", len(listening), maxReportListeningPorts)
	}
	if len(established) != maxReportConnections {
		t.Fatalf("connection rows = %d, want %d", len(established), maxReportConnections)
	}
	for i, port := range listening {
		if port.Port != uint16(i+1) {
			t.Fatalf("listening row %d = port %d, want %d (the lowest ports survive the cut)", i, port.Port, i+1)
		}
	}
	if !slices.IsSortedFunc(listening, compareListeningPorts) {
		t.Error("listening rows are not in the documented order after the cut")
	}
	for i, conn := range established {
		if conn.RemotePort != uint16(i+1) {
			t.Fatalf("connection row %d = remote port %d, want %d", i, conn.RemotePort, i+1)
		}
	}
	if !slices.IsSortedFunc(established, compareConnections) {
		t.Error("connection rows are not in the documented order after the cut")
	}
}

// TestCollectPortsUnrepresentablePort pins the drop-not-wrap rule: a port the
// report's uint16 fields cannot hold is dropped rather than cast, so the
// topology map never draws a port the host does not listen on, and the drop is
// counted.
func TestCollectPortsUnrepresentablePort(t *testing.T) {
	c := &Collector{}
	rows := []socketRow{
		tcpRow(listenState, "0.0.0.0", 70000, "", 0, 21),
		udpRow("0.0.0.0", 70000, "", 0, 22),
		tcpRow(establishedState, "10.0.0.5", 44100, "10.0.0.6", 70000, 30),
		tcpRow(listenState, "0.0.0.0", 8080, "", 0, 21),
	}

	listening, established, err := c.collectPorts(
		context.Background(),
		staticSource(statsFrom(rows...)),
		map[int32]string{21: "nginx"},
	)
	if err != nil {
		t.Fatalf("collectPorts returned %v, want no error", err)
	}
	if len(listening) != 1 || listening[0].Port != 8080 {
		t.Errorf("listening = %+v, want only the 8080 row", listening)
	}
	if len(established) != 0 {
		t.Errorf("established = %+v, want no row", established)
	}
	// 70000 cast to uint16 is 4464: the wrapped value must not appear.
	for _, port := range listening {
		if port.Port == 4464 {
			t.Errorf("port 70000 was wrapped to 4464: %+v", listening)
		}
	}
	if c.portsSkipped != 3 {
		t.Errorf("portsSkipped = %d, want 3", c.portsSkipped)
	}
}

// TestCollectPortsEmptyTable pins the empty-report shape: no socket of a kind is
// an empty list, not a null, so the control plane's InventoryBlock reads [] for
// both.
func TestCollectPortsEmptyTable(t *testing.T) {
	listening, established, err := (&Collector{}).collectPorts(
		context.Background(),
		staticSource(nil),
		nil,
	)
	if err != nil {
		t.Fatalf("collectPorts returned %v, want no error", err)
	}
	if listening == nil || established == nil {
		t.Fatalf("listening = %v, established = %v, want empty non-nil slices", listening, established)
	}
	if len(listening) != 0 || len(established) != 0 {
		t.Errorf("got %d listening and %d established rows, want none", len(listening), len(established))
	}
	encoded, err := json.Marshal(struct {
		Listening   []ListeningPort `json:"listening_ports"`
		Connections []Connection    `json:"connections"`
	}{listening, established})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	const want = `{"listening_ports":[],"connections":[]}`
	if string(encoded) != want {
		t.Errorf("encoded = %s, want %s", encoded, want)
	}
}

// TestCollectPortsSourceError pins the failure shape: the source's error is
// wrapped with %w so a caller can still match it, and both lists come back
// empty and non-nil rather than nil.
func TestCollectPortsSourceError(t *testing.T) {
	sentinel := errors.New("permission denied reading /proc/net/tcp")
	source := func(context.Context) ([]gopsutil.ConnectionStat, error) { return nil, sentinel }

	listening, established, err := (&Collector{}).collectPorts(context.Background(), source, nil)
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want an error wrapping the source's", err)
	}
	if !strings.HasPrefix(err.Error(), "collect ports: ") {
		t.Errorf("err = %q, want a \"collect ports: \" prefix", err)
	}
	if listening == nil || len(listening) != 0 {
		t.Errorf("listening = %v, want an empty non-nil slice", listening)
	}
	if established == nil || len(established) != 0 {
		t.Errorf("established = %v, want an empty non-nil slice", established)
	}
}

// TestCollectDegradesWhenTheSocketTableIsUnreadable is the other half of the
// source error: reading the kernel's socket tables is one section of a report,
// so a host whose tables the agent may not read still reports every other
// family. Collect returns no error and both socket lists stay empty non-nil,
// which is the difference between "this host listens on nothing" and "this
// agent could not read the tables".
func TestCollectDegradesWhenTheSocketTableIsUnreadable(t *testing.T) {
	c, err := New(&config.Config{}, Deps{
		Conns: func(context.Context) ([]gopsutil.ConnectionStat, error) {
			return nil, errors.New("permission denied reading /proc/net/tcp")
		},
		// No systemctl on this host and no listening port: the collection runs
		// neither a unit read nor a health probe, so nothing else reaches out.
		LookPath: func(string) (string, error) {
			return "", errors.New(`exec: "systemctl": executable file not found in $PATH`)
		},
		Probe: func(_ context.Context, checks []probe.Check) []probe.Result {
			t.Errorf("probe ran %d checks on a host that reported no listening port", len(checks))
			return nil
		},
		Clock: func() time.Time { return time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect returned %v, want no error: one unreadable section must not discard the report", err)
	}
	if snap.Inventory.ListeningPorts == nil || len(snap.Inventory.ListeningPorts) != 0 {
		t.Errorf("inventory.listening_ports = %v, want an empty non-nil slice", snap.Inventory.ListeningPorts)
	}
	if snap.Inventory.Connections == nil || len(snap.Inventory.Connections) != 0 {
		t.Errorf("inventory.connections = %v, want an empty non-nil slice", snap.Inventory.Connections)
	}
	if snap.Services == nil {
		t.Error("services = nil, want the empty slice Collect starts with")
	}
}

// TestCollectPortsNilSource pins the guard against a missing source: refused
// with an error rather than dereferenced.
func TestCollectPortsNilSource(t *testing.T) {
	listening, established, err := (&Collector{}).collectPorts(context.Background(), nil, nil)
	if err == nil {
		t.Fatal("collectPorts with a nil source returned no error")
	}
	if listening == nil || established == nil || len(listening) != 0 || len(established) != 0 {
		t.Errorf("listening = %v, established = %v, want empty non-nil slices", listening, established)
	}
}

// TestSocketOwnerNamesFromTheProcessTable pins the owner rule on its own: pid 0
// and a pid the process pass did not list both mean "unknown", and neither
// invents a name.
func TestSocketOwnerNamesFromTheProcessTable(t *testing.T) {
	owners := map[int32]string{21: "nginx", 0: "should-not-be-read"}
	cases := []struct {
		name     string
		pid      int32
		wantPID  int32
		wantName string
	}{
		{name: "known pid", pid: 21, wantPID: 21, wantName: "nginx"},
		{name: "unnamed pid", pid: 0, wantPID: 0, wantName: ""},
		{name: "negative pid", pid: -1, wantPID: 0, wantName: ""},
		{name: "pid absent from the table", pid: 999, wantPID: 999, wantName: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pid, name := socketOwner(tc.pid, owners)
			if pid != tc.wantPID || name != tc.wantName {
				t.Errorf("socketOwner(%d) = (%d, %q), want (%d, %q)", tc.pid, pid, name, tc.wantPID, tc.wantName)
			}
		})
	}
	if pid, name := socketOwner(21, nil); pid != 21 || name != "" {
		t.Errorf("socketOwner with a nil table = (%d, %q), want (21, \"\")", pid, name)
	}
}

// TestSocketTableReportsABoundListener is the one case that reads the host's
// real socket tables: it opens a loopback listener on an ephemeral port and
// requires socketTable, classifySocket and the row builders to report it. It is
// what ties the production source — gopsutil's "all" read — to the hand-built
// tables the other cases use, and it is skipped only where a loopback listener
// cannot be opened at all.
func TestSocketTableReportsABoundListener(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot open a loopback listener on this host: %v", err)
	}
	defer func() { _ = listener.Close() }()

	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address is %T, want *net.TCPAddr", listener.Addr())
	}
	port := uint16(address.Port)

	stats, err := socketTable(context.Background())
	if err != nil {
		t.Fatalf("socketTable returned %v, want no error", err)
	}
	listening, _, err := (&Collector{}).collectPorts(
		context.Background(),
		staticSource(stats),
		map[int32]string{},
	)
	if err != nil {
		t.Fatalf("collectPorts returned %v, want no error", err)
	}
	for _, row := range listening {
		if row.Port != port {
			continue
		}
		if row.Protocol != protocolTCP {
			t.Errorf("listener on %d = %+v, want protocol %q", port, row, protocolTCP)
		}
		if row.Address != "127.0.0.1" {
			t.Errorf("listener on %d = %+v, want address 127.0.0.1", port, row)
		}
		return
	}
	t.Errorf("the listener this test opened on 127.0.0.1:%d is absent from the %d listening rows", port, len(listening))
}

// TestCompareSortKeysAreTotal pins the tie-breaks: two rows that share a port
// and an address still order deterministically, which is what keeps the report
// stable when the kernel returns SO_REUSEPORT sockets in either order.
func TestCompareSortKeysAreTotal(t *testing.T) {
	listening := []ListeningPort{
		{Protocol: protocolTCP, Address: "0.0.0.0", Port: 8080, PID: 9},
		{Protocol: protocolTCP, Address: "0.0.0.0", Port: 8080, PID: 7},
		{Protocol: protocolUDP, Address: "0.0.0.0", Port: 8080, PID: 1},
		{Protocol: protocolTCP, Address: "127.0.0.1", Port: 8080, PID: 2},
		{Protocol: protocolTCP, Address: "0.0.0.0", Port: 80, PID: 5},
	}
	slices.SortFunc(listening, compareListeningPorts)
	got := make([]string, 0, len(listening))
	for _, port := range listening {
		got = append(got, fmt.Sprintf("%d/%s/%s/%d", port.Port, port.Address, port.Protocol, port.PID))
	}
	want := []string{
		"80/0.0.0.0/tcp/5",
		"8080/0.0.0.0/tcp/7",
		"8080/0.0.0.0/tcp/9",
		"8080/0.0.0.0/udp/1",
		"8080/127.0.0.1/tcp/2",
	}
	if !slices.Equal(got, want) {
		t.Errorf("sorted listening rows = %v, want %v", got, want)
	}

	connections := []Connection{
		{Protocol: protocolTCP, LocalAddress: "10.0.0.5", LocalPort: 44100, RemoteAddress: "10.0.0.6", RemotePort: 8080, PID: 3},
		{Protocol: protocolTCP, LocalAddress: "10.0.0.4", LocalPort: 44100, RemoteAddress: "10.0.0.6", RemotePort: 8080, PID: 3},
		{Protocol: protocolTCP, LocalAddress: "10.0.0.5", LocalPort: 44100, RemoteAddress: "10.0.0.6", RemotePort: 8080, PID: 2},
		{Protocol: protocolTCP, LocalAddress: "10.0.0.5", LocalPort: 44100, RemoteAddress: "10.0.0.10", RemotePort: 80, PID: 1},
		{Protocol: protocolTCP, LocalAddress: "10.0.0.5", LocalPort: 44101, RemoteAddress: "10.0.0.6", RemotePort: 8080, PID: 1},
		// Same endpoints and owner as the first row, different protocol: the
		// final tie-break still gives the two a fixed order.
		{Protocol: protocolUDP, LocalAddress: "10.0.0.5", LocalPort: 44100, RemoteAddress: "10.0.0.6", RemotePort: 8080, PID: 3},
	}
	slices.SortFunc(connections, compareConnections)
	gotConns := make([]string, 0, len(connections))
	for _, conn := range connections {
		gotConns = append(gotConns, fmt.Sprintf(
			"%s:%d<-%s:%d/%d/%s",
			conn.RemoteAddress, conn.RemotePort, conn.LocalAddress, conn.LocalPort, conn.PID, conn.Protocol,
		))
	}
	// Addresses compare as strings, so "10.0.0.10" sorts before "10.0.0.6":
	// the order is a byte order chosen for determinism, not a numeric one, and
	// the topology map reads the list as a set of endpoints.
	wantConns := []string{
		"10.0.0.10:80<-10.0.0.5:44100/1/tcp",
		"10.0.0.6:8080<-10.0.0.5:44100/2/tcp",
		"10.0.0.6:8080<-10.0.0.4:44100/3/tcp",
		"10.0.0.6:8080<-10.0.0.5:44100/3/tcp",
		"10.0.0.6:8080<-10.0.0.5:44100/3/udp",
		"10.0.0.6:8080<-10.0.0.5:44101/1/tcp",
	}
	if !slices.Equal(gotConns, wantConns) {
		t.Errorf("sorted connections = %v, want %v", gotConns, wantConns)
	}
}

// TestCollectPortsFeedsServiceDiscovery is plan 0.10.2 row 5 in miniature: the
// port a service listens on is what makes it visible to service discovery, and
// the service is gone from the report once it stops listening. The socket is
// read with an owner the table names redis-server while the process table is
// empty, so the listening port is the only evidence there is — the shape an
// unprivileged agent sees for a service that bound its port as root, and the
// reason a socket with no readable pid is reported rather than dropped.
func TestCollectPortsFeedsServiceDiscovery(t *testing.T) {
	owners := ownerNames(int32(55), "redis-server")
	probeOK := func(_ context.Context, checks []probe.Check) []probe.Result {
		results := make([]probe.Result, len(checks))
		for i, check := range checks {
			results[i] = probe.Result{Name: check.Name, Status: probe.StatusOK}
		}
		return results
	}
	// A fresh Collector per case keeps one case's remembered check results out
	// of the other's report.
	newCollector := func() *Collector {
		return &Collector{
			probe: probeOK,
			clock: func() time.Time { return time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC) },
		}
	}
	// inventory runs the socket table through collectPorts and wraps the two
	// lists the way Collect does, so what inferServices sees is what a report
	// would carry.
	inventory := func(t *testing.T, c *Collector, rows ...socketRow) *Inventory {
		t.Helper()
		listening, established, err := c.collectPorts(
			context.Background(),
			staticSource(statsFrom(rows...)),
			owners,
		)
		if err != nil {
			t.Fatalf("collectPorts returned %v, want no error", err)
		}
		return &Inventory{ListeningPorts: listening, Connections: established}
	}

	t.Run("a listening port makes the service visible", func(t *testing.T) {
		c := newCollector()
		services := c.inferServices(
			context.Background(),
			inventory(t, c, tcpRow(listenState, "127.0.0.1", 6379, "", 0, 55)),
		)
		if len(services) != 1 {
			t.Fatalf("services = %+v, want exactly the redis row", services)
		}
		redis := services[0]
		if redis.Signature != "redis" {
			t.Errorf("signature = %q, want redis", redis.Signature)
		}
		if !slices.Equal(redis.Ports, []int{6379}) {
			t.Errorf("ports = %v, want [6379]", redis.Ports)
		}
		if redis.Unit != "" {
			t.Errorf("unit = %q, want empty on a host with no systemd", redis.Unit)
		}
		if redis.State != "active" {
			t.Errorf("state = %q, want active for a service with a listening port", redis.State)
		}
	})

	t.Run("the service disappears with its port", func(t *testing.T) {
		c := newCollector()
		services := c.inferServices(context.Background(), inventory(t, c))
		if len(services) != 0 {
			t.Errorf("services = %+v, want none once nothing is listening", services)
		}
	})
}
