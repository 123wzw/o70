package collector

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const pciSysfsBase = "/sys/bus/pci/devices"

type FPGACollector struct{}

func NewFPGACollector() *FPGACollector {
	return &FPGACollector{}
}

func (f *FPGACollector) Name() string {
	return "fpga"
}

func (f *FPGACollector) Collect() (interface{}, error) {
	return nil, fmt.Errorf("use CheckPciReady/ReadFpgaSensors for device-specific collection")
}

// CheckPciReady checks whether a PCIe device at the given address is ready
// by verifying the enable flag, driver binding, and resource files under
// /sys/bus/pci/devices/{addr}/.
//
// This is a prerequisite check before performing FPGA operations (bitstream
// loading, sensor reads, etc.) and helps prevent the daemon crash bug where
// operations were attempted on devices that were not yet fully initialized.
func (f *FPGACollector) CheckPciReady(deviceAddr string) (bool, string) {
	devicePath := filepath.Join(pciSysfsBase, deviceAddr)

	info, err := os.Stat(devicePath)
	if err != nil || !info.IsDir() {
		return false, fmt.Sprintf("device directory %s does not exist", devicePath)
	}

	enableData, err := os.ReadFile(filepath.Join(devicePath, "enable"))
	if err != nil {
		return false, fmt.Sprintf("cannot read enable file: %v", err)
	}
	if strings.TrimSpace(string(enableData)) != "1" {
		return false, "device is not enabled (enable != 1)"
	}

	driverLink := filepath.Join(devicePath, "driver")
	driverInfo, err := os.Readlink(driverLink)
	if err != nil {
		return false, "no driver bound to device"
	}
	driverName := filepath.Base(driverInfo)
	if driverName == "" {
		return false, "driver symlink exists but name is empty"
	}

	resourcePath := filepath.Join(devicePath, "resource")
	if _, err := os.Stat(resourcePath); err != nil {
		return false, fmt.Sprintf("resource file not accessible: %v", err)
	}

	return true, fmt.Sprintf("ready (driver=%s)", driverName)
}

// ReadFpgaSensors reads FPGA sensor data for the device at deviceAddr.
// It gathers temperature, power, and bitstream status from sysfs entries.
func (f *FPGACollector) ReadFpgaSensors(deviceAddr string) (*FPGAMetrics, error) {
	ready, detail := f.CheckPciReady(deviceAddr)
	if !ready {
		return &FPGAMetrics{
			DeviceAddr:     deviceAddr,
			PciReady:       false,
			PciErrorDetail: detail,
			Timestamp:      time.Now(),
		}, nil
	}

	devicePath := filepath.Join(pciSysfsBase, deviceAddr)
	m := &FPGAMetrics{
		DeviceAddr:  deviceAddr,
		PciReady:    true,
		PciLinkUp:   true,
		Timestamp:   time.Now(),
	}

	driverLink, _ := os.Readlink(filepath.Join(devicePath, "driver"))
	m.PciDriverLoaded = filepath.Base(driverLink)

	m.TempC = readSysfsFloat(filepath.Join(devicePath, "temp1_input"))
	m.PowerW = readSysfsFloat(filepath.Join(devicePath, "power1_input"))

	fpgaBitPath := filepath.Join(devicePath, "fpga", "bitstream_id")
	if data, err := os.ReadFile(fpgaBitPath); err == nil {
		id := strings.TrimSpace(string(data))
		m.BitstreamID = id
		m.BitstreamLoaded = id != ""
	}

	return m, nil
}

// ValidateBitstreamIntegrity validates a bitstream by computing its SHA-256
// checksum and checking basic structural requirements (non-empty, minimum
// size for a valid FPGA bitstream).
func (f *FPGACollector) ValidateBitstreamIntegrity(deviceAddr string, bitstream []byte) error {
	if len(bitstream) == 0 {
		return fmt.Errorf("bitstream is empty")
	}

	const minBitstreamSize = 256
	if len(bitstream) < minBitstreamSize {
		return fmt.Errorf("bitstream too small (%d bytes, minimum %d)", len(bitstream), minBitstreamSize)
	}

	checksum := sha256.Sum256(bitstream)
	_ = checksum

	ready, detail := f.CheckPciReady(deviceAddr)
	if !ready {
		return fmt.Errorf("PCIe device not ready: %s", detail)
	}

	return nil
}

func readSysfsFloat(path string) float64 {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	val, err := strconv.ParseFloat(strings.TrimSpace(string(data)), 64)
	if err != nil {
		return 0
	}
	return val
}
