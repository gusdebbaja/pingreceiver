// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package process

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServiceNameFromEnv(t *testing.T) {
	assert.Equal(t, "orders", ServiceNameFromEnv([]string{"PATH=/bin", "OTEL_SERVICE_NAME=orders", "OTEL_RESOURCE_ATTRIBUTES=service.name=other"}))
	assert.Equal(t, "billing", ServiceNameFromEnv([]string{"OTEL_RESOURCE_ATTRIBUTES=deployment.environment=prod, service.name = billing"}))
	assert.Empty(t, ServiceNameFromEnv([]string{"OTEL_SERVICE_NAME=", "garbage", "SERVICE=x"}))
}

func TestSystemdUnitFromCgroup(t *testing.T) {
	assert.Equal(t, "postgresql", SystemdUnitFromCgroup("0::/system.slice/postgresql.service\n"))
	assert.Equal(t, "getty@tty1", SystemdUnitFromCgroup("0::/system.slice/system-getty.slice/getty@tty1.service"))
	assert.Equal(t, "nginx", SystemdUnitFromCgroup("12:pids:/\n1:name=systemd:/system.slice/nginx.service\n"))
	assert.Empty(t, SystemdUnitFromCgroup("0::/user.slice/user-1000.slice/session-2.scope"))
	assert.Empty(t, SystemdUnitFromCgroup("bad line"))
}

func TestExeServiceName(t *testing.T) {
	assert.Equal(t, "sqlservr", ExeServiceName("sqlservr.EXE"))
	assert.Equal(t, "java", ExeServiceName("java"))
	assert.Equal(t, ".exe", ExeServiceName(".exe"))
}

func TestGopsutilResolverSelf(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "") // the hint must come from the process env, not this test
	r := NewGopsutilResolver([]string{SourceOTelEnv, SourceSystemdUnit, SourceWindowsService, SourceExe}, time.Minute)
	pid := int32(os.Getpid())
	info, err := r.Resolve(context.Background(), pid)
	require.NoError(t, err)
	assert.Equal(t, pid, info.PID)
	assert.False(t, info.CreationTime.IsZero())
	exe, err := os.Executable()
	require.NoError(t, err)
	assert.Equal(t, filepath.Base(exe), info.ExeName)
	assert.NotEmpty(t, info.ServiceName)

	// Cached on the second call.
	again, err := r.Resolve(context.Background(), pid)
	require.NoError(t, err)
	assert.Equal(t, info, again)

	// Entries unused for longer than the TTL are swept.
	r.now = func() time.Time { return time.Now().Add(time.Hour) }
	_, err = r.Resolve(context.Background(), pid)
	require.NoError(t, err)
	assert.Len(t, r.cache, 1)
}

func TestGopsutilResolverMissingProcess(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("PID range is Linux-specific")
	}
	r := NewGopsutilResolver(nil, time.Minute)
	_, err := r.Resolve(context.Background(), 1<<30)
	assert.Error(t, err)
}

func TestServiceNameFromServices(t *testing.T) {
	assert.Empty(t, ServiceNameFromServices(nil))
	assert.Equal(t, "MSSQLSERVER", ServiceNameFromServices([]string{"MSSQLSERVER"}))
	assert.Equal(t, "Dhcp+Dnscache", ServiceNameFromServices([]string{"Dnscache", "Dhcp", "Dnscache"}))
}

func TestWindowsServicesCache(t *testing.T) {
	r := NewGopsutilResolver([]string{SourceWindowsService}, time.Minute)
	now := time.Unix(0, 0)
	r.now = func() time.Time { return now }
	calls := 0
	r.listServices = func() (map[int32][]string, error) {
		calls++
		if calls == 2 {
			return nil, assert.AnError
		}
		return map[int32][]string{42: {"W3SVC"}}, nil
	}
	assert.Equal(t, []string{"W3SVC"}, r.windowsServices(42))
	assert.Nil(t, r.windowsServices(7))
	assert.Equal(t, 1, calls, "cached within the TTL")

	now = now.Add(servicesTTL)
	assert.Nil(t, r.windowsServices(42), "a failed refresh clears the map")
	assert.Equal(t, 2, calls)
}
