// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package process // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"

import (
	"context"
	"path/filepath"
	"sync"
	"time"

	gproc "github.com/shirou/gopsutil/v4/process"
)

// GopsutilResolver resolves processes with gopsutil and caches the result by
// (PID, creation time). Attributes it lacks the rights to read are left empty.
type GopsutilResolver struct {
	hints    []string
	cacheTTL time.Duration
	now      func() time.Time

	mu        sync.Mutex
	cache     map[int32]cacheEntry
	lastSweep time.Time
}

type cacheEntry struct {
	info     Info
	lastUsed time.Time
}

// NewGopsutilResolver returns a resolver using the given service name hints in
// priority order. Cache entries unused for cacheTTL are evicted.
func NewGopsutilResolver(hints []string, cacheTTL time.Duration) *GopsutilResolver {
	return &GopsutilResolver{
		hints:    hints,
		cacheTTL: cacheTTL,
		now:      time.Now,
		cache:    map[int32]cacheEntry{},
	}
}

// Resolve implements Resolver.
func (r *GopsutilResolver) Resolve(ctx context.Context, pid int32) (Info, error) {
	p, err := gproc.NewProcessWithContext(ctx, pid)
	if err != nil {
		return Info{PID: pid}, err
	}
	createMs, err := p.CreateTimeWithContext(ctx)
	if err != nil {
		return Info{PID: pid}, err
	}
	created := time.UnixMilli(createMs).UTC()

	now := r.now()
	r.mu.Lock()
	r.sweepLocked(now)
	if e, ok := r.cache[pid]; ok && e.info.CreationTime.Equal(created) {
		e.lastUsed = now
		r.cache[pid] = e
		r.mu.Unlock()
		return e.info, nil
	}
	r.mu.Unlock()

	info := Info{PID: pid, CreationTime: created}
	if exe, err := p.ExeWithContext(ctx); err == nil && exe != "" {
		info.ExePath = exe
		info.ExeName = filepath.Base(exe)
	}
	if info.ExeName == "" {
		// Name works without the rights needed for the full path.
		if name, err := p.NameWithContext(ctx); err == nil {
			info.ExeName = name
		}
	}
	if user, err := p.UsernameWithContext(ctx); err == nil {
		info.Owner = user
	}
	info.ServiceName, info.ServiceNameSource = r.serviceName(ctx, p, info)

	r.mu.Lock()
	r.cache[pid] = cacheEntry{info: info, lastUsed: now}
	r.mu.Unlock()
	return info, nil
}

func (r *GopsutilResolver) serviceName(ctx context.Context, p *gproc.Process, info Info) (string, string) {
	for _, h := range r.hints {
		switch h {
		case SourceOTelEnv:
			if env, err := p.EnvironWithContext(ctx); err == nil {
				if n := ServiceNameFromEnv(env); n != "" {
					return n, SourceOTelEnv
				}
			}
		case SourceSystemdUnit:
			if n := systemdUnit(info.PID); n != "" {
				return n, SourceSystemdUnit
			}
		case SourceWindowsService:
			// TODO: map the PID to its service through the Service Control
			// Manager (EnumServicesStatusEx) and, for shared svchost.exe
			// processes, GetOwnerModuleFromTcpEntry.
		case SourceExe:
			if n := ExeServiceName(info.ExeName); n != "" {
				return n, SourceExe
			}
		}
	}
	return "", ""
}

func (r *GopsutilResolver) sweepLocked(now time.Time) {
	if now.Sub(r.lastSweep) < r.cacheTTL {
		return
	}
	r.lastSweep = now
	for pid, e := range r.cache {
		if now.Sub(e.lastUsed) > r.cacheTTL {
			delete(r.cache, pid)
		}
	}
}
