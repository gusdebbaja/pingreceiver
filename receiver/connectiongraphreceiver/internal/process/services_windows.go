// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package process // import "github.com/gusdebbaja/pingreceiver/receiver/connectiongraphreceiver/internal/process"

import (
	"errors"
	"unsafe"

	"golang.org/x/sys/windows"
)

// runningServices maps the PID of every running Win32 service process to the
// names of the services it hosts, using the Service Control Manager.
// Listing services needs no admin rights.
func runningServices() (map[int32][]string, error) {
	scm, err := windows.OpenSCManager(nil, nil, windows.SC_MANAGER_ENUMERATE_SERVICE)
	if err != nil {
		return nil, err
	}
	defer windows.CloseServiceHandle(scm)

	var buf []byte
	var needed, returned uint32
	for {
		var p *byte
		if len(buf) > 0 {
			p = &buf[0]
		}
		err = windows.EnumServicesStatusEx(scm, windows.SC_ENUM_PROCESS_INFO,
			windows.SERVICE_WIN32, windows.SERVICE_ACTIVE,
			p, uint32(len(buf)), &needed, &returned, nil, nil)
		if err == nil {
			break
		}
		if !errors.Is(err, windows.ERROR_MORE_DATA) || needed <= uint32(len(buf)) {
			return nil, err
		}
		buf = make([]byte, needed)
	}
	out := map[int32][]string{}
	if returned == 0 {
		return out, nil
	}
	services := unsafe.Slice((*windows.ENUM_SERVICE_STATUS_PROCESS)(unsafe.Pointer(&buf[0])), int(returned))
	for _, s := range services {
		pid := int32(s.ServiceStatusProcess.ProcessId)
		if pid == 0 {
			continue
		}
		out[pid] = append(out[pid], windows.UTF16PtrToString(s.ServiceName))
	}
	return out, nil
}
