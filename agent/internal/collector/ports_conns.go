// The host's socket tables: the sockets it waits for connections on and the
// established connections it holds.
//
// Both report lists come out of one read of the kernel's socket tables. The
// listening list is half of service discovery — a signature matches a listening
// port, and stopping redis has to make its port disappear (plan 0.4.8) — and
// the connections list is the sole input to the topology graph's edges. The
// facts are the kernel's own, read through gopsutil: no ss, netstat or lsof is
// ever executed (plan 0.4.3).

package collector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"syscall"

	gopsutil "github.com/shirou/gopsutil/v4/net"
)

// The socket family's bounds and vocabulary.
const (
	// maxReportListeningPorts and maxReportConnections bound the two socket
	// lists. A busy host holds tens of thousands of established connections —
	// every proxied request and every database pool connection is one — while
	// the agent has a 50 MB resident-set ceiling (plan 0.1.1, N2) and ships one
	// report per 30 seconds, so an unbounded list is both memory and bandwidth
	// on every report. Both lists are sorted before the cut, so the rows that
	// survive it are the explainable ones: the lowest ports on the listening
	// side, and the first remote endpoints the topology map would draw anyway.
	maxReportListeningPorts = 1024
	maxReportConnections    = 2048

	// socketTableKind is gopsutil's selector for every internet socket table in
	// one read — tcp4, tcp6, udp4 and udp6. It also returns the UNIX domain
	// table, which carries no address or port a report could state;
	// classifySocket drops those rows by socket family.
	socketTableKind = "all"

	// protocolTCP and protocolUDP are the only two protocol spellings the
	// control plane admits (backend/app/schemas/agent.py declares protocol as
	// Literal["tcp", "udp"] on both ListeningPort and ConnectionInfo), so the
	// address family travels in the address literal and never in the protocol
	// name: an IPv6 listener reports "tcp" with an IPv6 address.
	protocolTCP = "tcp"
	protocolUDP = "udp"

	// listenState and establishedState are the kernel's TCP state names as
	// gopsutil spells them.
	listenState      = "LISTEN"
	establishedState = "ESTABLISHED"

	// maxSocketPort is the largest port the report's uint16 port fields hold.
	maxSocketPort = 65535

	// socketListCapacity is the starting capacity of both lists: a typical host
	// listens on a few dozen ports, and a capacity hint that matches the normal
	// case keeps the common collection free of reallocations.
	socketListCapacity = 32
)

// connSource reads the host's socket table. It is this file's one seam:
// production passes socketTable and a test passes a table built in code.
//
// The selector is deliberately not a parameter. One read of "all" is one walk
// of /proc/<pid>/fd per report — gopsutil resolves every socket's owning pid
// there — where reading "tcp" and "udp" separately walks it twice for the same
// facts (plan 0.7.1: one socket-table read per report, no fan-out).
type connSource func(ctx context.Context) ([]gopsutil.ConnectionStat, error)

// socketTable reads every TCP and UDP socket on the host, in both address
// families, in one call.
func socketTable(ctx context.Context) ([]gopsutil.ConnectionStat, error) {
	return gopsutil.ConnectionsWithContext(ctx, socketTableKind)
}

// socketClass is what one row of the kernel's socket table states.
type socketClass uint8

const (
	// socketIgnored is a row this report carries nothing about: a UNIX domain
	// socket, a TCP socket in TIME_WAIT or CLOSE_WAIT, a connected datagram
	// socket. TIME_WAIT and CLOSE_WAIT sockets alone sit in the tens of
	// thousands on a busy host and describe no connection a topology could
	// draw.
	socketIgnored socketClass = iota
	// socketListening is a socket waiting for connections on a bound port.
	socketListening
	// socketEstablished is an established TCP connection with a remote end.
	socketEstablished
	// socketUnrepresentable is a listener or established connection whose port
	// does not fit the report's uint16 fields. Such a row is dropped and
	// counted rather than wrapped.
	socketUnrepresentable
)

// collectPorts reads the host's socket table once and splits it into the two
// lists the inventory carries: the sockets a service waits on and the
// established connections the topology map draws edges from (plan 0.4.8).
//
// procNames is the same snapshot's process table indexed by pid, so a socket's
// owner is a map lookup rather than another /proc read. A socket whose owner
// cannot be named keeps pid 0 with an empty process name and is still reported,
// never dropped: a socket held by another user is invisible to an unprivileged
// agent's /proc read, and dropping it would hide every root-run service — nginx
// and redis on the simulated hosts among them — from both the services tab and
// the topology graph.
//
// Both lists are sorted and then cut at their ceiling, and both are empty
// non-nil slices when the host has no socket of that kind, so the report
// carries [] rather than null.
func (c *Collector) collectPorts(
	ctx context.Context,
	conns connSource,
	procNames map[int32]string,
) ([]ListeningPort, []Connection, error) {
	listening := make([]ListeningPort, 0, socketListCapacity)
	established := make([]Connection, 0, socketListCapacity)
	if conns == nil {
		return listening, established, errors.New("collect ports: no socket source")
	}

	stats, err := conns(ctx)
	if err != nil {
		return []ListeningPort{}, []Connection{}, fmt.Errorf("collect ports: %w", err)
	}

	skipped := 0
	for _, stat := range stats {
		switch classifySocket(stat) {
		case socketListening:
			listening = append(listening, listeningRow(stat, procNames))
		case socketEstablished:
			established = append(established, connectionRow(stat, procNames))
		case socketUnrepresentable:
			skipped++
		case socketIgnored:
			// Reported in neither list by design: see classifySocket.
		}
	}
	if skipped > 0 {
		c.mu.Lock()
		c.portsSkipped += uint64(skipped)
		c.mu.Unlock()
	}

	// The order is part of the contract between two reports, not a cosmetic
	// choice: two collections of an unchanged host have to compare equal for
	// the topology snapshot to be deterministic and for the acceptance fixture
	// assertion to be exact rather than "some graph appeared". Sorting before
	// the cut is also what makes the cut explainable — what survives it is the
	// lowest ports on the listening side.
	slices.SortFunc(listening, compareListeningPorts)
	if len(listening) > maxReportListeningPorts {
		listening = listening[:maxReportListeningPorts]
	}
	slices.SortFunc(established, compareConnections)
	if len(established) > maxReportConnections {
		established = established[:maxReportConnections]
	}
	return listening, established, nil
}

// classifySocket decides what one row of the socket table is.
//
// A UDP service has no LISTEN state — the kernel reports none and gopsutil
// answers "NONE" for every datagram row — so the listener test for UDP is the
// absence of a remote end plus a bound local port: an unconnected datagram
// socket is how a UDP service waits, and without this rule every UDP service
// would be invisible. A connected datagram socket (remote end set) is neither a
// listener nor an established TCP connection this report describes, so it is
// reported in neither list rather than with an invented state.
//
// Only established TCP connections are collected: a TIME_WAIT or CLOSE_WAIT
// socket is a socket in teardown, not a connection between two hosts.
func classifySocket(stat gopsutil.ConnectionStat) socketClass {
	// Only the internet families are reported. gopsutil's "all" selector also
	// returns the UNIX domain table, whose rows have no address and no port.
	if stat.Family != syscall.AF_INET && stat.Family != syscall.AF_INET6 {
		return socketIgnored
	}

	switch socketProtocol(stat) {
	case protocolTCP:
		if stat.Status == listenState && stat.Laddr.Port != 0 {
			if !portRepresentable(stat.Laddr.Port) {
				return socketUnrepresentable
			}
			return socketListening
		}
		if stat.Status == establishedState && stat.Raddr.IP != "" && stat.Raddr.Port != 0 {
			if !portRepresentable(stat.Laddr.Port) || !portRepresentable(stat.Raddr.Port) {
				return socketUnrepresentable
			}
			return socketEstablished
		}
	case protocolUDP:
		if stat.Laddr.Port != 0 && stat.Raddr.Port == 0 && stat.Raddr.IP == "" {
			if !portRepresentable(stat.Laddr.Port) {
				return socketUnrepresentable
			}
			return socketListening
		}
	}
	return socketIgnored
}

// socketProtocol names the transport a socket row belongs to, or the empty
// string for a socket type this report has no protocol for.
func socketProtocol(stat gopsutil.ConnectionStat) string {
	switch stat.Type {
	case syscall.SOCK_STREAM:
		return protocolTCP
	case syscall.SOCK_DGRAM:
		return protocolUDP
	default:
		return ""
	}
}

// portRepresentable reports whether a port from the kernel's socket table fits
// the report's uint16 port fields. A port that does not fit is dropped rather
// than wrapped: casting 70000 to uint16 would publish port 4464, a port the
// host does not listen on, and the topology map would draw it as open.
func portRepresentable(port uint32) bool {
	return port <= maxSocketPort
}

// listeningRow builds the report row for a socket classifySocket called a
// listener.
//
// Address is the local IP exactly as the kernel reports it, wildcards included:
// "0.0.0.0" and "::" tell an operator the service is reachable from outside the
// host, and a specific address tells them it is not. Addresses are never
// resolved or rewritten here.
func listeningRow(stat gopsutil.ConnectionStat, procNames map[int32]string) ListeningPort {
	pid, name := socketOwner(stat.Pid, procNames)
	return ListeningPort{
		Protocol:    socketProtocol(stat),
		Address:     stat.Laddr.IP,
		Port:        uint16(stat.Laddr.Port),
		PID:         pid,
		ProcessName: name,
	}
}

// connectionRow builds the report row for an established connection, carrying
// both endpoints and the kernel's state spelling for the backend to read.
func connectionRow(stat gopsutil.ConnectionStat, procNames map[int32]string) Connection {
	pid, name := socketOwner(stat.Pid, procNames)
	return Connection{
		Protocol:      socketProtocol(stat),
		LocalAddress:  stat.Laddr.IP,
		LocalPort:     uint16(stat.Laddr.Port),
		RemoteAddress: stat.Raddr.IP,
		RemotePort:    uint16(stat.Raddr.Port),
		State:         stat.Status,
		PID:           pid,
		ProcessName:   name,
	}
}

// socketOwner resolves a socket's owning process from the snapshot's process
// table.
//
// pid 0 means "unknown", not "the kernel": on most kernels a socket whose owner
// is another user appears with no pid, and a pid the process pass did not list
// is equally unnamed. Both cases report pid 0 with an empty process name, which
// is what the control plane's optional pid and process fields read as an
// unknown owner.
func socketOwner(pid int32, procNames map[int32]string) (int32, string) {
	if pid <= 0 {
		return 0, ""
	}
	return pid, procNames[pid]
}

// compareListeningPorts orders listening sockets by port, then address, then
// protocol, then pid. Sorting by port first is what keeps the service ports in
// the report when the list is cut at maxReportListeningPorts; the remaining
// keys make the order total, so two reports of one host list the same sockets
// in the same sequence whatever order the kernel returned them in.
func compareListeningPorts(a, b ListeningPort) int {
	if order := cmp.Compare(a.Port, b.Port); order != 0 {
		return order
	}
	if order := strings.Compare(a.Address, b.Address); order != 0 {
		return order
	}
	if order := strings.Compare(a.Protocol, b.Protocol); order != 0 {
		return order
	}
	return cmp.Compare(a.PID, b.PID)
}

// compareConnections orders established connections by remote endpoint, then
// local port, then pid, then the remaining endpoint fields. Remote endpoint
// first groups a host's connections the way an operator reads them — one entry
// per peer rather than per local socket — and keeps the topology map's edge
// order deterministic.
//
// Addresses compare as strings, so "10.0.0.10" precedes "10.0.0.6". The order is
// a byte order chosen because it is total and stable, not a numeric one: the
// topology map reads the list as a set of endpoints, and no consumer sorts by
// address significance.
func compareConnections(a, b Connection) int {
	if order := strings.Compare(a.RemoteAddress, b.RemoteAddress); order != 0 {
		return order
	}
	if order := cmp.Compare(a.RemotePort, b.RemotePort); order != 0 {
		return order
	}
	if order := cmp.Compare(a.LocalPort, b.LocalPort); order != 0 {
		return order
	}
	if order := cmp.Compare(a.PID, b.PID); order != 0 {
		return order
	}
	if order := strings.Compare(a.LocalAddress, b.LocalAddress); order != 0 {
		return order
	}
	return strings.Compare(a.Protocol, b.Protocol)
}
