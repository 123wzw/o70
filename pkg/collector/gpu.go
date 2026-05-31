package collector

import (
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type GPUCollector struct {
	nvidiaSmiPath string
}

func NewGPUCollector() *GPUCollector {
	return &GPUCollector{
		nvidiaSmiPath: "nvidia-smi",
	}
}

func (g *GPUCollector) Name() string {
	return "gpu"
}

func (g *GPUCollector) Collect() (interface{}, error) {
	return g.collectGPU()
}

func (g *GPUCollector) collectGPU() ([]GPUMetrics, error) {
	cmd := exec.Command(g.nvidiaSmiPath,
		"--query-gpu=index,gpu_uuid,name,driver_version,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw,power.limit,ecc.errors.corrected.volatile",
		"--format=csv,noheader,nounits",
	)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("nvidia-smi execute failed: %w", err)
	}
	return ParseNvidiaSmi(string(out))
}

func ParseNvidiaSmi(output string) ([]GPUMetrics, error) {
	output = strings.TrimSpace(output)
	if output == "" {
		return nil, fmt.Errorf("nvidia-smi output is empty")
	}

	lines := strings.Split(output, "\n")
	var results []GPUMetrics
	var parseErrs []string

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		fields := strings.Split(line, ", ")
		if len(fields) < 8 {
			parseErrs = append(parseErrs, fmt.Sprintf("line has %d fields, expected at least 8: %q", len(fields), line))
			continue
		}

		m := GPUMetrics{Timestamp: time.Now()}

		m.Index, _ = safeParseInt(safeField(fields, 0))
		m.UUID = safeField(fields, 1)
		m.Name = safeField(fields, 2)
		m.DriverVer = safeField(fields, 3)

		m.GPUUtil, _ = safeParseFloat(safeField(fields, 4))
		m.MemUsedMB, _ = safeParseFloat(safeField(fields, 5))
		m.MemTotalMB, _ = safeParseFloat(safeField(fields, 6))
		m.TempC, _ = safeParseFloat(safeField(fields, 7))

		if len(fields) > 8 {
			m.PowerW, _ = safeParseFloat(safeField(fields, 8))
		}
		if len(fields) > 9 {
			m.PowerLimitW, _ = safeParseFloat(safeField(fields, 9))
		}
		if len(fields) > 10 {
			m.ECCErrors, _ = safeParseUint(safeField(fields, 10))
		}

		results = append(results, m)
	}

	if len(results) == 0 && len(parseErrs) > 0 {
		return nil, fmt.Errorf("all GPU lines failed to parse: %s", strings.Join(parseErrs, "; "))
	}

	return results, nil
}

// safeSubmatch safely extracts a named capture group from a regex match,
// returning an error instead of panicking on out-of-range index access.
// This is the core fix for the "index out of range" panic bug.
func safeSubmatch(match []string, idx int, fieldName string) (string, error) {
	if idx < 0 {
		return "", fmt.Errorf("invalid index %d for field %q", idx, fieldName)
	}
	if idx >= len(match) {
		return "", fmt.Errorf("field %q not found: index %d exceeds match length %d", fieldName, idx, len(match))
	}
	return strings.TrimSpace(match[idx]), nil
}

// safeSubmatchDefault is like safeSubmatch but returns a default value
// instead of an error when the capture group is missing. Use this for
// fields that may vary across driver versions (graceful degradation).
func safeSubmatchDefault(match []string, idx int, fieldName, defaultVal string) string {
	val, err := safeSubmatch(match, idx, fieldName)
	if err != nil {
		return defaultVal
	}
	if val == "" {
		return defaultVal
	}
	return val
}

// namedGroupIndex returns the index of a named capture group in the regex.
// Returns -1 if the named group does not exist.
func namedGroupIndex(re *regexp.Regexp, name string) int {
	for i, n := range re.SubexpNames() {
		if n == name {
			return i
		}
	}
	return -1
}

// ParseNvidiaSmiQuery parses nvidia-smi --query-gpu output using named capture
// groups for robustness. This function demonstrates the safe pattern using
// named groups + safeSubmatch, which should be preferred when the output
// format is less predictable (e.g., multi-line query format).
//
// Example input (from "nvidia-smi -q"):
//
//	GPU 00000000:3B:00.0
//	    Product Name                    : NVIDIA A100-SXM4-80GB
//	    Driver Version                  : 535.129.03
//	    GPU UUID                        : GPU-abc123
//	    Utilization
//	        Gpu                              : 45 %
//	    Temperature
//	        Gpu                              : 38 C
//	    Power Draw                       : 120.5 W
func ParseNvidiaSmiQuery(output string) ([]GPUMetrics, error) {
	output = strings.TrimSpace(output)
	if output == "" {
		return nil, fmt.Errorf("nvidia-smi query output is empty")
	}

	gpuBlockRe := regexp.MustCompile(`(?s)GPU\s+(?P<busAddr>\S+?)\s*\n(.*?)(?=\nGPU\s+\S|\z)`)

	nameRe := regexp.MustCompile(`Product Name\s*:\s*(?P<name>.+)`)
	driverRe := regexp.MustCompile(`Driver Version\s*:\s*(?P<driver>[\d.]+)`)
	uuidRe := regexp.MustCompile(`GPU UUID\s*:\s*(?P<uuid>GPU-\S+)`)
	gpuUtilRe := regexp.MustCompile(`Gpu\s*:\s*(?P<util>\d+)\s*%`)
	tempRe := regexp.MustCompile(`Gpu\s*:\s*(?P<temp>\d+)\s*C`)
	powerRe := regexp.MustCompile(`Power Draw\s*:\s*(?P<power>[\d.]+)\s*W`)
	memUsedRe := regexp.MustCompile(`Used\s*:\s*(?P<used>\d+)\s*MiB`)
	memTotalRe := regexp.MustCompile(`Total\s*:\s*(?P<total>\d+)\s*MiB`)

	var results []GPUMetrics
	var parseErrs []string

	blocks := gpuBlockRe.FindAllStringSubmatch(output, -1)
	for blockIdx, block := range blocks {
		content, err := safeSubmatch(block, 2, fmt.Sprintf("gpu-block-content-%d", blockIdx))
		if err != nil {
			parseErrs = append(parseErrs, err.Error())
			continue
		}

		m := GPUMetrics{Timestamp: time.Now()}
		m.Index = blockIdx

		if match := nameRe.FindStringSubmatch(content); match != nil {
			m.Name, _ = safeSubmatch(match, namedGroupIndex(nameRe, "name"), "name")
		}
		if match := driverRe.FindStringSubmatch(content); match != nil {
			m.DriverVer, _ = safeSubmatch(match, namedGroupIndex(driverRe, "driver"), "driver")
		}
		if match := uuidRe.FindStringSubmatch(content); match != nil {
			m.UUID, _ = safeSubmatch(match, namedGroupIndex(uuidRe, "uuid"), "uuid")
		}
		if match := gpuUtilRe.FindStringSubmatch(content); match != nil {
			if val, err := safeSubmatch(match, namedGroupIndex(gpuUtilRe, "util"), "util"); err == nil {
				m.GPUUtil, _ = strconv.ParseFloat(val, 64)
			}
		}
		if match := tempRe.FindStringSubmatch(content); match != nil {
			if val, err := safeSubmatch(match, namedGroupIndex(tempRe, "temp"), "temp"); err == nil {
				m.TempC, _ = strconv.ParseFloat(val, 64)
			}
		}
		if match := powerRe.FindStringSubmatch(content); match != nil {
			if val, err := safeSubmatch(match, namedGroupIndex(powerRe, "power"), "power"); err == nil {
				m.PowerW, _ = strconv.ParseFloat(val, 64)
			}
		}
		if match := memUsedRe.FindStringSubmatch(content); match != nil {
			if val, err := safeSubmatch(match, namedGroupIndex(memUsedRe, "used"), "used"); err == nil {
				m.MemUsedMB, _ = strconv.ParseFloat(val, 64)
			}
		}
		if match := memTotalRe.FindStringSubmatch(content); match != nil {
			if val, err := safeSubmatch(match, namedGroupIndex(memTotalRe, "total"), "total"); err == nil {
				m.MemTotalMB, _ = strconv.ParseFloat(val, 64)
			}
		}

		results = append(results, m)
	}

	if len(results) == 0 && len(parseErrs) > 0 {
		return nil, fmt.Errorf("all GPU blocks failed to parse: %s", strings.Join(parseErrs, "; "))
	}

	return results, nil
}

func safeField(fields []string, idx int) string {
	if idx >= 0 && idx < len(fields) {
		return strings.TrimSpace(fields[idx])
	}
	return ""
}

func safeParseFloat(s string) (float64, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "[N/A]" || s == "N/A" {
		return 0, nil
	}
	return strconv.ParseFloat(s, 64)
}

func safeParseInt(s string) (int, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "[N/A]" || s == "N/A" {
		return 0, nil
	}
	return strconv.Atoi(s)
}

func safeParseUint(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "[N/A]" || s == "N/A" {
		return 0, nil
	}
	return strconv.ParseUint(s, 10, 64)
}
