// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package socket // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/socket"

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// ProcfsLister reads socket tables from procfs.
//
// It walks /proc/<pid>/fd once per call to map socket inodes to their owning
// process, and groups processes by the network namespace behind
// /proc/<pid>/ns/net. The collector's own namespace is read from
// /proc/self/net; with AllNetworkNamespaces every other namespace is read
// through /proc/<pid>/net of one of its processes, which shows the tables of
// that process's namespace without entering it (no setns, no CAP_SYS_ADMIN).
//
// Mapping sockets and namespaces of processes owned by other users needs
// CAP_SYS_PTRACE (ptrace read access to /proc/<pid>/fd and /proc/<pid>/ns).
//
// Before alpha this should move to netlink sock_diag with an incremental
// inode cache, because walking every fd on every call is the main cost.
type ProcfsLister struct {
	root  string
	allNS bool
}

// NewDefaultLister returns the platform's default Lister.
func NewDefaultLister(opts ListerOptions) Lister {
	return &ProcfsLister{root: "/proc", allNS: opts.AllNetworkNamespaces}
}

var tables = []struct {
	file      string
	transport Transport
	v6        bool
}{
	{"tcp", TransportTCP, false},
	{"tcp6", TransportTCP, true},
	{"udp", TransportUDP, false},
	{"udp6", TransportUDP, true},
}

// List implements Lister.
func (l *ProcfsLister) List(ctx context.Context) (Snapshot, error) {
	selfNS, selfErr := readNSInode(filepath.Join(l.root, "self", "ns", "net"))

	entries, err := os.ReadDir(l.root)
	if err != nil {
		return Snapshot{}, fmt.Errorf("read %s: %w", l.root, err)
	}
	owners := map[uint64]int32{}
	nsPIDs := map[uint64][]int32{}
	for _, e := range entries {
		pid64, err := strconv.ParseInt(e.Name(), 10, 32)
		if err != nil || !e.IsDir() {
			continue
		}
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		pid := int32(pid64)
		pidDir := filepath.Join(l.root, e.Name())
		ns, nsErr := readNSInode(filepath.Join(pidDir, "ns", "net"))
		if nsErr == nil && selfErr == nil && ns != selfNS {
			if !l.allNS {
				continue
			}
			nsPIDs[ns] = append(nsPIDs[ns], pid)
		}
		l.socketInodes(pidDir, pid, owners)
	}

	var snap Snapshot
	// The collector's own namespace.
	for _, t := range tables {
		rows, err := readTable(filepath.Join(l.root, "self", "net", t.file), t.transport, t.v6, HostNetNS, owners)
		if err != nil {
			if t.v6 && errors.Is(err, os.ErrNotExist) {
				continue // IPv6 disabled
			}
			return Snapshot{}, err
		}
		snap.Sockets = append(snap.Sockets, rows...)
	}

	// Every other namespace, through any process that is still alive.
	for ns, pids := range nsPIDs {
		slices.Sort(pids)
		for _, pid := range pids {
			rows, addrs, err := l.readNamespace(pid, ns, owners)
			if err != nil {
				continue // the process exited; try the next one
			}
			snap.Sockets = append(snap.Sockets, rows...)
			if snap.Namespaces == nil {
				snap.Namespaces = map[uint64]Namespace{}
			}
			snap.Namespaces[ns] = Namespace{Addrs: addrs}
			break
		}
	}
	return snap, nil
}

func (l *ProcfsLister) readNamespace(pid int32, ns uint64, owners map[uint64]int32) ([]Socket, []netip.Addr, error) {
	netDir := filepath.Join(l.root, strconv.Itoa(int(pid)), "net")
	var out []Socket
	for _, t := range tables {
		rows, err := readTable(filepath.Join(netDir, t.file), t.transport, t.v6, ns, owners)
		if err != nil {
			if t.v6 && errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, nil, err
		}
		out = append(out, rows...)
	}
	var addrs []netip.Addr
	if f, err := os.Open(filepath.Join(netDir, "fib_trie")); err == nil {
		addrs = append(addrs, parseFibTrieLocal(f)...)
		f.Close()
	}
	if f, err := os.Open(filepath.Join(netDir, "if_inet6")); err == nil {
		addrs = append(addrs, parseIfInet6(f)...)
		f.Close()
	}
	return out, addrs, nil
}

// socketInodes records pid as the owner of every socket it holds, keeping
// the lowest PID when several processes share a socket (a forking server's
// parent, typically).
func (l *ProcfsLister) socketInodes(pidDir string, pid int32, owners map[uint64]int32) {
	fdDir := filepath.Join(pidDir, "fd")
	fds, err := os.ReadDir(fdDir)
	if err != nil {
		return // no rights, or the process exited
	}
	for _, fd := range fds {
		target, err := os.Readlink(filepath.Join(fdDir, fd.Name()))
		if err != nil {
			continue
		}
		inode, ok := bracketInode(target, "socket:[")
		if !ok {
			continue
		}
		if cur, ok := owners[inode]; !ok || pid < cur {
			owners[inode] = pid
		}
	}
}

func readNSInode(path string) (uint64, error) {
	target, err := os.Readlink(path)
	if err != nil {
		return 0, err
	}
	inode, ok := bracketInode(target, "net:[")
	if !ok {
		return 0, fmt.Errorf("unexpected namespace link %q", target)
	}
	return inode, nil
}

// bracketInode parses links like "socket:[12345]" or "net:[4026531840]".
func bracketInode(target, prefix string) (uint64, bool) {
	rest, ok := strings.CutPrefix(target, prefix)
	if !ok {
		return 0, false
	}
	rest, ok = strings.CutSuffix(rest, "]")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(rest, 10, 64)
	return n, err == nil
}

func readTable(path string, t Transport, v6 bool, ns uint64, owners map[uint64]int32) ([]Socket, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseTable(f, t, v6, ns, owners)
}

// parseTable parses /proc/net/{tcp,tcp6,udp,udp6}.
func parseTable(r io.Reader, t Transport, v6 bool, ns uint64, owners map[uint64]int32) ([]Socket, error) {
	var out []Socket
	sc := bufio.NewScanner(r)
	first := true
	for sc.Scan() {
		if first {
			first = false // header
			continue
		}
		f := strings.Fields(sc.Text())
		if len(f) < 10 {
			continue
		}
		la, lp, ok1 := parseHexAddrPort(f[1], v6)
		ra, rp, ok2 := parseHexAddrPort(f[2], v6)
		st, err := strconv.ParseUint(f[3], 16, 8)
		if !ok1 || !ok2 || err != nil {
			continue
		}
		inode, err := strconv.ParseUint(f[9], 10, 64)
		if err != nil {
			continue
		}
		s := Socket{Transport: t, LocalAddr: la, LocalPort: lp, NetNS: ns}
		if rp != 0 {
			s.RemoteAddr, s.RemotePort = ra, rp
		}
		if t == TransportTCP {
			s.State = tcpState(st)
		} else {
			s.State = StateNone
		}
		if inode != 0 {
			s.PID = owners[inode]
		}
		out = append(out, s)
	}
	return out, sc.Err()
}

// Kernel TCP states (include/net/tcp_states.h).
func tcpState(st uint64) State {
	switch st {
	case 0x01:
		return StateEstablished
	case 0x02:
		return StateSynSent
	case 0x0A:
		return StateListen
	default:
		return StateOther
	}
}

// parseHexAddrPort parses "0100007F:1F90". The address is printed as 32-bit
// words in host byte order.
func parseHexAddrPort(s string, v6 bool) (netip.Addr, uint16, bool) {
	addrHex, portHex, ok := strings.Cut(s, ":")
	if !ok {
		return netip.Addr{}, 0, false
	}
	port, err := strconv.ParseUint(portHex, 16, 16)
	if err != nil {
		return netip.Addr{}, 0, false
	}
	n := 4
	if v6 {
		n = 16
	}
	if len(addrHex) != 2*n {
		return netip.Addr{}, 0, false
	}
	raw := make([]byte, n)
	for i := 0; i < n; i += 4 {
		w, err := strconv.ParseUint(addrHex[2*i:2*i+8], 16, 32)
		if err != nil {
			return netip.Addr{}, 0, false
		}
		binary.NativeEndian.PutUint32(raw[i:], uint32(w))
	}
	a, _ := netip.AddrFromSlice(raw)
	return NormalizeAddr(a), uint16(port), true
}

// parseFibTrieLocal returns the IPv4 addresses that /proc/net/fib_trie lists
// as "host LOCAL", which are the namespace's own addresses.
func parseFibTrieLocal(r io.Reader) []netip.Addr {
	seen := map[netip.Addr]struct{}{}
	var out []netip.Addr
	var last netip.Addr
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if rest, ok := strings.CutPrefix(line, "|-- "); ok {
			last, _ = netip.ParseAddr(strings.TrimSpace(rest))
			continue
		}
		if strings.HasPrefix(line, "/32 host LOCAL") && last.IsValid() {
			if _, dup := seen[last]; !dup {
				seen[last] = struct{}{}
				out = append(out, last)
			}
		}
	}
	return out
}

// parseIfInet6 returns the addresses in /proc/net/if_inet6.
func parseIfInet6(r io.Reader) []netip.Addr {
	var out []netip.Addr
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		b, err := hex.DecodeString(f[0])
		if err != nil || len(b) != 16 {
			continue
		}
		out = append(out, netip.AddrFrom16([16]byte(b)))
	}
	return out
}
