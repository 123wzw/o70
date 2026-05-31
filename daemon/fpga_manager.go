package daemon

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
)

const (
	pciDevicePath     = "/sys/bus/pci/devices"
	fpgaManagerPath   = "/sys/class/fpga_manager"
	defaultPciTimeout = 30 * time.Second
	pciCheckInterval  = 500 * time.Millisecond
)

type FpgaManager struct {
	nowFunc func() time.Time
}

func NewFpgaManager() *FpgaManager {
	return &FpgaManager{
		nowFunc: time.Now,
	}
}

func (m *FpgaManager) LoadBitstream(deviceAddr string, data []byte) error {
	if err := m.waitPciReady(deviceAddr, defaultPciTimeout); err != nil {
		return fmt.Errorf("PCIe not ready, aborting bitstream load: %w", err)
	}

	if err := m.checkFpgaManagerReady(deviceAddr); err != nil {
		return fmt.Errorf("FPGA manager not ready, aborting bitstream load: %w", err)
	}

	fpgaMgrPath, err := m.findFpgaManagerForDevice(deviceAddr)
	if err != nil {
		return fmt.Errorf("find fpga_manager for %s: %w", deviceAddr, err)
	}

	writePath := filepath.Join(fpgaMgrPath, "firmware")
	f, err := os.OpenFile(writePath, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", writePath, err)
	}
	defer f.Close()

	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("write bitstream to FPGA: %w", err)
	}

	return nil
}

func (m *FpgaManager) checkPciLinkUp(addr string) error {
	linkPath := filepath.Join(pciDevicePath, addr, "link")
	info, err := os.Readlink(linkPath)
	if err != nil {
		return fmt.Errorf("PCIe link not up for %s: cannot read link at %s: %w", addr, linkPath, err)
	}
	if info == "" {
		return fmt.Errorf("PCIe link not up for %s: empty link target", addr)
	}
	return nil
}

func (m *FpgaManager) checkPciDriverLoaded(addr string) error {
	driverPath := filepath.Join(pciDevicePath, addr, "driver")
	info, err := os.Readlink(driverPath)
	if err != nil {
		return fmt.Errorf("PCIe driver not loaded for %s: cannot read driver at %s: %w", addr, driverPath, err)
	}
	if info == "" {
		return fmt.Errorf("PCIe driver not loaded for %s: empty driver link", addr)
	}
	return nil
}

func (m *FpgaManager) checkPciResourcesAllocated(addr string) error {
	resourcePath := filepath.Join(pciDevicePath, addr, "resource")
	data, err := os.ReadFile(resourcePath)
	if err != nil {
		return fmt.Errorf("PCIe resources not allocated for %s: cannot read %s: %w", addr, resourcePath, err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	hasAllocated := false
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[0] != "0x0000000000000000" {
			hasAllocated = true
			break
		}
	}
	if !hasAllocated {
		return fmt.Errorf("PCIe resources not allocated for %s: no non-zero resource entries in %s", addr, resourcePath)
	}
	return nil
}

func (m *FpgaManager) checkFpgaManagerReady(addr string) error {
	entries, err := os.ReadDir(fpgaManagerPath)
	if err != nil {
		return fmt.Errorf("FPGA manager not ready for %s: cannot read %s: %w", addr, fpgaManagerPath, err)
	}
	if len(entries) == 0 {
		return fmt.Errorf("FPGA manager not ready for %s: no entries in %s", addr, fpgaManagerPath)
	}
	for _, entry := range entries {
		statePath := filepath.Join(fpgaManagerPath, entry.Name(), "state")
		stateData, err := os.ReadFile(statePath)
		if err != nil {
			continue
		}
		state := strings.TrimSpace(string(stateData))
		if state == "idle" || state == "operating" {
			return nil
		}
	}
	return fmt.Errorf("FPGA manager not ready for %s: no fpga_manager in idle or operating state", addr)
}

func (m *FpgaManager) waitPciReady(addr string, timeout time.Duration) error {
	deadline := m.nowFunc().Add(timeout)

	var lastErr error
	for {
		lastErr = nil

		if err := m.checkPciLinkUp(addr); err != nil {
			lastErr = err
		} else if err := m.checkPciDriverLoaded(addr); err != nil {
			lastErr = err
		} else if err := m.checkPciResourcesAllocated(addr); err != nil {
			lastErr = err
		}

		if lastErr == nil {
			return nil
		}

		if m.nowFunc().After(deadline) {
			return fmt.Errorf("timeout (%v) waiting for PCIe ready at %s: %w", timeout, addr, lastErr)
		}

		time.Sleep(pciCheckInterval)
	}
}

func (m *FpgaManager) findFpgaManagerForDevice(addr string) (string, error) {
	entries, err := os.ReadDir(fpgaManagerPath)
	if err != nil {
		return "", err
	}
	for _, entry := range entries {
		mgrPath := filepath.Join(fpgaManagerPath, entry.Name())
		deviceLink := filepath.Join(mgrPath, "device")
		target, err := os.Readlink(deviceLink)
		if err != nil {
			continue
		}
		if strings.Contains(target, addr) {
			return mgrPath, nil
		}
	}
	return "", fmt.Errorf("no fpga_manager found for PCI device %s", addr)
}

func (m *FpgaManager) CurrentPciStatus(addr string) *pb.PciStatus {
	status := &pb.PciStatus{
		DeviceAddress: addr,
	}

	linkErr := m.checkPciLinkUp(addr)
	status.LinkUp = linkErr == nil

	driverErr := m.checkPciDriverLoaded(addr)
	if driverErr == nil {
		driverPath := filepath.Join(pciDevicePath, addr, "driver")
		target, err := os.Readlink(driverPath)
		if err == nil {
			status.DriverLoaded = filepath.Base(target)
		}
	}

	resErr := m.checkPciResourcesAllocated(addr)
	_ = resErr

	fpgaErr := m.checkFpgaManagerReady(addr)

	status.Ready = status.LinkUp && driverErr == nil && resErr == nil && fpgaErr == nil

	var errMsgs []string
	if linkErr != nil {
		errMsgs = append(errMsgs, linkErr.Error())
	}
	if driverErr != nil {
		errMsgs = append(errMsgs, driverErr.Error())
	}
	if resErr != nil {
		errMsgs = append(errMsgs, resErr.Error())
	}
	if fpgaErr != nil {
		errMsgs = append(errMsgs, fpgaErr.Error())
	}
	if len(errMsgs) > 0 {
		status.ErrorDetail = strings.Join(errMsgs, "; ")
	}

	return status
}
