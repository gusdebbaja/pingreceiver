// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package process // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"

import (
	"regexp"
	"strings"
)

var (
	containerIDRe = regexp.MustCompile(`^[0-9a-f]{64}$`)
	podUIDRe      = regexp.MustCompile(`pod([0-9a-f]{8}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{12})`)
)

// ContainerFromCgroup extracts the container ID and, for Kubernetes pods, the
// pod UID from the contents of /proc/<pid>/cgroup. It understands the
// cgroupfs and systemd layouts of containerd (k3s, most distributions),
// CRI-O and Docker, for cgroup v1 and v2, for example:
//
//	0::/kubepods/besteffort/pod0d1e…/3f5a…                      (cgroupfs)
//	0::/kubepods.slice/…/kubepods-burstable-pod0d1e_….slice/cri-containerd-3f5a….scope
//	12:pids:/docker/3f5a…
//
// Both are empty for a process that runs outside a container.
func ContainerFromCgroup(cgroup string) (containerID, podUID string) {
	for _, line := range strings.Split(cgroup, "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		segs := strings.Split(parts[2], "/")
		for i := len(segs) - 1; i >= 0; i-- {
			seg := segs[i]
			if containerID == "" {
				if id := containerIDFromSegment(seg); id != "" {
					containerID = id
					continue
				}
			}
			if podUID == "" {
				if m := podUIDRe.FindStringSubmatch(seg); m != nil {
					podUID = strings.ReplaceAll(m[1], "_", "-")
				}
			}
		}
		if containerID != "" {
			return containerID, podUID
		}
	}
	return containerID, podUID
}

func containerIDFromSegment(seg string) string {
	seg = strings.TrimSuffix(seg, ".scope")
	for _, p := range []string{"cri-containerd-", "crio-", "docker-", "containerd-", "libpod-"} {
		if rest, ok := strings.CutPrefix(seg, p); ok {
			seg = rest
			break
		}
	}
	if containerIDRe.MatchString(seg) {
		return seg
	}
	return ""
}
