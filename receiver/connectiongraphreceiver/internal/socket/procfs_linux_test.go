// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package socket

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const tcpHeader = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"

// hexAddr4 renders an IPv4 address the way the kernel prints it: one 32-bit
// word in host byte order.
func hexAddr4(a string, port uint16) string {
	b := netip.MustParseAddr(a).As4()
	return fmt.Sprintf("%08X:%04X", binary.NativeEndian.Uint32(b[:]), port)
}

func hexAddr6(a string, port uint16) string {
	b := netip.MustParseAddr(a).As16()
	var s strings.Builder
	for i := 0; i < 16; i += 4 {
		fmt.Fprintf(&s, "%08X", binary.NativeEndian.Uint32(b[i:i+4]))
	}
	return fmt.Sprintf("%s:%04X", s.String(), port)
}

func row(local, remote string, state string, inode int) string {
	return fmt.Sprintf("   0: %s %s %s 00000000:00000000 00:00000000 00000000     0        0 %d 1 0000000000000000 100 0 0 10 0\n", local, remote, state, inode)
}

type fakeProc struct {
	t    *testing.T
	root string
}

func (p fakeProc) file(path, content string) {
	full := filepath.Join(p.root, path)
	require.NoError(p.t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(p.t, os.WriteFile(full, []byte(content), 0o644))
}

func (p fakeProc) link(path, target string) {
	full := filepath.Join(p.root, path)
	require.NoError(p.t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(p.t, os.Symlink(target, full))
}

func (p fakeProc) emptyTables(dir string) {
	for _, f := range []string{"tcp", "tcp6", "udp", "udp6"} {
		p.file(filepath.Join(dir, f), tcpHeader)
	}
}

const podFibTrie = `Main:
  +-- 0.0.0.0/0 3 0 5
     |-- 0.0.0.0
        /0 universe UNICAST
     +-- 10.42.1.0/24 2 0 2
        |-- 10.42.1.0
           /24 link UNICAST
        |-- 10.42.1.17
           /32 host LOCAL
  +-- 127.0.0.0/8 2 0 2
     |-- 127.0.0.1
        /32 host LOCAL
Local:
  +-- 0.0.0.0/0 3 0 5
     |-- 10.42.1.17
        /32 host LOCAL
`

// newFakeProc builds a host with one process in the host namespace (pid 50)
// and one pod namespace (inode 2) shared by pids 199 (exited mid-walk, no
// net directory), 200 (a server) and 201 (a client).
func newFakeProc(t *testing.T) string {
	p := fakeProc{t: t, root: t.TempDir()}
	p.link("self/ns/net", "net:[1]")
	p.file("self/net/tcp", tcpHeader+
		row(hexAddr4("0.0.0.0", 22), hexAddr4("0.0.0.0", 0), "0A", 500)+
		row(hexAddr4("10.0.0.5", 22), hexAddr4("10.0.0.30", 51515), "01", 501)+
		row(hexAddr4("10.0.0.5", 41000), hexAddr4("10.0.0.9", 443), "06", 0))
	p.file("self/net/tcp6", tcpHeader+row(hexAddr6("::ffff:10.0.0.5", 8443), hexAddr6("::ffff:10.0.0.40", 50000), "01", 502))
	p.file("self/net/udp", tcpHeader+row(hexAddr4("0.0.0.0", 53), hexAddr4("0.0.0.0", 0), "07", 503))
	p.file("self/net/udp6", tcpHeader)

	p.link("50/ns/net", "net:[1]")
	p.link("50/fd/3", "socket:[500]")
	p.link("50/fd/4", "socket:[501]")
	p.link("50/fd/5", "/dev/null")
	p.link("51/ns/net", "net:[1]")
	p.link("51/fd/3", "socket:[500]") // a forked child sharing the listener
	p.link("60/ns/net", "net:[1]")
	p.link("60/fd/7", "socket:[502]")

	p.link("199/ns/net", "net:[2]")
	p.link("200/ns/net", "net:[2]")
	p.link("200/fd/3", "socket:[600]")
	p.link("200/fd/4", "socket:[601]")
	p.link("201/ns/net", "net:[2]")
	p.link("201/fd/3", "socket:[602]")
	p.emptyTables("200/net")
	p.file("200/net/tcp", tcpHeader+
		row(hexAddr4("0.0.0.0", 8080), hexAddr4("0.0.0.0", 0), "0A", 600)+
		row(hexAddr4("10.42.1.17", 8080), hexAddr4("10.42.2.9", 40100), "01", 601)+
		row(hexAddr4("10.42.1.17", 38000), hexAddr4("10.43.0.10", 5432), "02", 602))
	p.file("200/net/fib_trie", podFibTrie)
	p.file("200/net/if_inet6", "00000000000000000000000000000001 01 80 10 80       lo\nfe80000000000000a8b3c4fffed5e6f7 02 40 20 80     eth0\n")
	p.file("not-a-pid/x", "")
	return p.root
}

func TestProcfsListerAllNamespaces(t *testing.T) {
	l := &ProcfsLister{root: newFakeProc(t), allNS: true}
	snap, err := l.List(context.Background())
	require.NoError(t, err)

	a := netip.MustParseAddr
	assert.ElementsMatch(t, []Socket{
		{Transport: TransportTCP, State: StateListen, LocalAddr: a("0.0.0.0"), LocalPort: 22, PID: 50},
		{Transport: TransportTCP, State: StateEstablished, LocalAddr: a("10.0.0.5"), LocalPort: 22, RemoteAddr: a("10.0.0.30"), RemotePort: 51515, PID: 50},
		{Transport: TransportTCP, State: StateOther, LocalAddr: a("10.0.0.5"), LocalPort: 41000, RemoteAddr: a("10.0.0.9"), RemotePort: 443},
		{Transport: TransportTCP, State: StateEstablished, LocalAddr: a("10.0.0.5"), LocalPort: 8443, RemoteAddr: a("10.0.0.40"), RemotePort: 50000, PID: 60},
		{Transport: TransportUDP, State: StateNone, LocalAddr: a("0.0.0.0"), LocalPort: 53},
		{Transport: TransportTCP, State: StateListen, LocalAddr: a("0.0.0.0"), LocalPort: 8080, PID: 200, NetNS: 2},
		{Transport: TransportTCP, State: StateEstablished, LocalAddr: a("10.42.1.17"), LocalPort: 8080, RemoteAddr: a("10.42.2.9"), RemotePort: 40100, PID: 200, NetNS: 2},
		{Transport: TransportTCP, State: StateSynSent, LocalAddr: a("10.42.1.17"), LocalPort: 38000, RemoteAddr: a("10.43.0.10"), RemotePort: 5432, PID: 201, NetNS: 2},
	}, snap.Sockets)
	require.Contains(t, snap.Namespaces, uint64(2))
	assert.ElementsMatch(t, []netip.Addr{a("10.42.1.17"), a("127.0.0.1"), a("::1"), a("fe80::a8b3:c4ff:fed5:e6f7")}, snap.Namespaces[2].Addrs)
	assert.Len(t, snap.Namespaces, 1)
}

func TestProcfsListerHostOnly(t *testing.T) {
	l := &ProcfsLister{root: newFakeProc(t)}
	snap, err := l.List(context.Background())
	require.NoError(t, err)
	assert.Empty(t, snap.Namespaces)
	assert.Len(t, snap.Sockets, 5)
	for _, s := range snap.Sockets {
		assert.Equal(t, HostNetNS, s.NetNS)
	}
}

func TestProcfsListerMissingRoot(t *testing.T) {
	_, err := (&ProcfsLister{root: filepath.Join(t.TempDir(), "nope")}).List(context.Background())
	assert.Error(t, err)
}

func TestParseHexAddrPort(t *testing.T) {
	a, p, ok := parseHexAddrPort(hexAddr4("10.42.1.17", 8080), false)
	require.True(t, ok)
	assert.Equal(t, netip.MustParseAddr("10.42.1.17"), a)
	assert.Equal(t, uint16(8080), p)

	a, _, ok = parseHexAddrPort(hexAddr6("2001:db8::5", 443), true)
	require.True(t, ok)
	assert.Equal(t, netip.MustParseAddr("2001:db8::5"), a)

	_, _, ok = parseHexAddrPort("0100007F", false)
	assert.False(t, ok)
	_, _, ok = parseHexAddrPort("0100007F:1F90", true)
	assert.False(t, ok)
	_, _, ok = parseHexAddrPort("ZZ00007F:1F90", false)
	assert.False(t, ok)
}
