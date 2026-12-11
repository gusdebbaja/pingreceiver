// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package process

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestContainerFromCgroup(t *testing.T) {
	const id = "3f5a0c1e9b2d4f6a8c0e1b3d5f7a9c1e3b5d7f9a1c3e5b7d9f1a3c5e7b9d1f3a"
	const uid = "0d1e2f3a-4b5c-6d7e-8f90-a1b2c3d4e5f6"
	for _, tt := range []struct {
		name, cgroup, id, uid string
	}{
		{"k3s cgroupfs v2", "0::/kubepods/besteffort/pod" + uid + "/" + id + "\n", id, uid},
		{"systemd driver v2", "0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod0d1e2f3a_4b5c_6d7e_8f90_a1b2c3d4e5f6.slice/cri-containerd-" + id + ".scope\n", id, uid},
		{"cgroup namespace relative", "0::/../../kubepods-besteffort-pod0d1e2f3a_4b5c_6d7e_8f90_a1b2c3d4e5f6.slice/cri-containerd-" + id + ".scope\n", id, uid},
		{"cri-o", "0::/kubepods.slice/kubepods-pod0d1e2f3a_4b5c_6d7e_8f90_a1b2c3d4e5f6.slice/crio-" + id + ".scope\n", id, uid},
		{"docker v1", "12:pids:/docker/" + id + "\n11:memory:/docker/" + id + "\n", id, ""},
		{"docker systemd", "0::/system.slice/docker-" + id + ".scope\n", id, ""},
		{"host service", "0::/system.slice/nginx.service\n", "", ""},
		{"empty", "", "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			gotID, gotUID := ContainerFromCgroup(tt.cgroup)
			assert.Equal(t, tt.id, gotID)
			assert.Equal(t, tt.uid, gotUID)
		})
	}
}
