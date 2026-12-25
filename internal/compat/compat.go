// Package compat decides whether a training session can run on a rented machine.
package compat

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	// ErrGPUUnsupported means the session's PyTorch has no code for the host's GPU.
	ErrGPUUnsupported = errors.New("GPU not supported by the session's PyTorch")
	// ErrDriverTooOld means the host's driver cannot run the session's CUDA version.
	ErrDriverTooOld = errors.New("GPU driver too old")
)

// Facts describes what a session needs from, or finds on, its machine.
type Facts struct {
	GPUName    string
	ComputeCap int // ×100, as Vast reports it: 6.1 → 610
	DriverCUDA float64
	ImageCUDA  float64
	TorchArchs []string
	CPUFlags   []string
}

// torchProbe prints two lines: torch.version.cuda ("None" without CUDA), then
// the architectures separated by spaces (empty without CUDA).
//
// The private call is preferred because torch.cuda.get_arch_list returns
// nothing whenever PyTorch cannot reach a GPU.
const torchProbe = `import torch; v = torch.version.cuda; f = getattr(torch._C, "_cuda_getArchFlags", None); ` +
	`print(v); print("" if v is None else (f() or "") if f else " ".join(torch.cuda.get_arch_list()))`

// The extensions compiled training code commonly depends on.
var cpuFeatures = []string{"sse4_2", "avx", "f16c", "fma", "avx2", "bmi2", "avx512f"}

var (
	// Matched by label, not column: nvidia-smi's header layout varies between versions.
	driverCUDAPattern = regexp.MustCompile(`CUDA Version:\s*(\d+\.\d+)`)
	imageCUDAPattern  = regexp.MustCompile(`^\d+\.\d+`)
)

// Collect gathers the facts of the machine that run executes commands on.
// A missing PyTorch is not an error; a GPU that cannot be read is, because
// guessing could rent the wrong machine.
func Collect(ctx context.Context, run func(ctx context.Context, args ...string) ([]byte, error), cpuinfo io.Reader) (Facts, error) {
	var f Facts

	out, err := run(ctx, "nvidia-smi", "--query-gpu=name,compute_cap", "--format=csv,noheader")
	if err != nil {
		return Facts{}, fmt.Errorf("query GPUs: %w", err)
	}
	if f.GPUName, f.ComputeCap, err = weakestGPU(string(out)); err != nil {
		return Facts{}, fmt.Errorf("read GPU list: %w", err)
	}

	out, err = run(ctx, "nvidia-smi")
	if err != nil {
		return Facts{}, fmt.Errorf("run nvidia-smi: %w", err)
	}
	if f.DriverCUDA, err = driverCUDA(string(out)); err != nil {
		return Facts{}, fmt.Errorf("read driver CUDA version: %w", err)
	}

	out, err = run(ctx, "python", "-c", torchProbe)
	switch {
	case ctx.Err() != nil:
		// A cancelled probe says nothing about whether torch is installed.
		return Facts{}, fmt.Errorf("probe PyTorch: %w", ctx.Err())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		// Likewise when run gave up under a context of its own.
		return Facts{}, fmt.Errorf("probe PyTorch: %w", err)
	case err == nil:
		if f.ImageCUDA, f.TorchArchs, err = parseTorch(string(out)); err != nil {
			return Facts{}, fmt.Errorf("read PyTorch probe: %w", err)
		}
	}
	// Any other failure means no usable python or torch, so there is nothing to check.

	if f.CPUFlags, err = cpuFlags(cpuinfo); err != nil {
		return Facts{}, fmt.Errorf("read CPU flags: %w", err)
	}
	return f, nil
}

// weakestGPU returns the GPU with the lowest compute capability, since a job
// has to run on all of them.
func weakestGPU(out string) (name string, computeCap int, err error) {
	for line := range strings.Lines(out) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		comma := strings.LastIndex(line, ",")
		if comma < 0 {
			return "", 0, fmt.Errorf("unexpected line %q", line)
		}
		c, err := parseCap(strings.TrimSpace(line[comma+1:]))
		if err != nil {
			return "", 0, err
		}
		if computeCap == 0 || c < computeCap {
			name, computeCap = strings.TrimSpace(line[:comma]), c
		}
	}
	if computeCap == 0 {
		return "", 0, errors.New("no GPU listed")
	}
	return name, computeCap, nil
}

// parseCap works on the two integers so that no float rounding is involved.
func parseCap(s string) (int, error) {
	major, minor, ok := strings.Cut(s, ".")
	ma, errMajor := strconv.ParseUint(major, 10, 16)
	mi, errMinor := strconv.ParseUint(minor, 10, 16)
	if !ok || errMajor != nil || errMinor != nil || ma == 0 || len(minor) != 1 {
		return 0, fmt.Errorf("unexpected compute capability %q", s)
	}
	return int(ma)*100 + int(mi)*10, nil
}

func driverCUDA(out string) (float64, error) {
	m := driverCUDAPattern.FindStringSubmatch(out)
	if m == nil {
		return 0, errors.New(`no "CUDA Version:" number in nvidia-smi output`)
	}
	return strconv.ParseFloat(m[1], 64)
}

// parseTorch reads the last two lines of torchProbe's output, so that anything
// printed while importing torch is skipped.
func parseTorch(out string) (float64, []string, error) {
	// Only the final newline is trimmed: the architecture line may be empty.
	lines := strings.Split(strings.TrimSuffix(strings.ReplaceAll(out, "\r\n", "\n"), "\n"), "\n")
	if len(lines) < 2 {
		return 0, nil, fmt.Errorf("unexpected output %q", out)
	}
	version := strings.TrimSpace(lines[len(lines)-2])
	if version == "None" {
		return 0, nil, nil
	}
	cuda, err := strconv.ParseFloat(imageCUDAPattern.FindString(version), 64)
	if err != nil {
		return 0, nil, fmt.Errorf("unexpected CUDA version %q", version)
	}
	archs := strings.Fields(lines[len(lines)-1])
	if len(archs) == 0 {
		// Skipping the GPU check could rent a GPU the session cannot use.
		return 0, nil, fmt.Errorf("PyTorch built for CUDA %s reports no GPU architectures", version)
	}
	return cuda, archs, nil
}

func cpuFlags(cpuinfo io.Reader) ([]string, error) {
	s := bufio.NewScanner(cpuinfo)
	for s.Scan() {
		key, value, _ := strings.Cut(s.Text(), ":")
		if strings.TrimSpace(key) == "flags" {
			return strings.Fields(value), nil
		}
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	return nil, errors.New("no flags line in cpuinfo")
}

// archCap converts an arch such as sm_86 to a compute capability (860). The
// last digit is the minor version, so sm_120 is 12.0.
func archCap(arch string) (int, bool) {
	digits, ok := strings.CutPrefix(arch, "sm_")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(digits, 10, 16)
	if err != nil || n < 10 {
		return 0, false
	}
	return int(n/10)*100 + int(n%10)*10, true
}

// Covers reports whether code built for archs runs on a GPU of capability cap:
// an arch serves its own major version from its minor version upwards.
func Covers(archs []string, cap int) bool {
	return slices.ContainsFunc(archs, func(arch string) bool {
		c, ok := archCap(arch)
		return ok && c/100 == cap/100 && c <= cap
	})
}

// CapRange returns the capability range worth searching for archs, from the
// lowest arch to the end of the highest major version. It returns 0, 0 if no
// arch is usable.
func CapRange(archs []string) (lo, hi int) {
	for _, arch := range archs {
		c, ok := archCap(arch)
		if !ok {
			continue
		}
		if lo == 0 || c < lo {
			lo = c
		}
		hi = max(hi, c/100*100+99)
	}
	return lo, hi
}

// CheckGPU reports whether the session can run on a host with the given compute
// capability and driver CUDA version. A fact the session lacks is not checked.
func CheckGPU(session Facts, hostCap int, hostCUDA float64) error {
	if len(session.TorchArchs) > 0 && !Covers(session.TorchArchs, hostCap) {
		return fmt.Errorf("%w: session's PyTorch is built for %s, host GPU has compute capability %d.%d",
			ErrGPUUnsupported, strings.Join(session.TorchArchs, " "), hostCap/100, hostCap%100/10)
	}
	if session.ImageCUDA > 0 && hostCUDA < session.ImageCUDA {
		return fmt.Errorf("%w: session needs CUDA %.1f, host driver supports up to %.1f",
			ErrDriverTooOld, session.ImageCUDA, hostCUDA)
	}
	return nil
}

// MissingCPU returns the CPU features that from has and to lacks. Vast can only
// filter offers on AVX, so the rest has to be compared here.
func MissingCPU(from, to Facts) []string {
	var missing []string
	for _, feature := range cpuFeatures {
		if slices.Contains(from.CPUFlags, feature) && !slices.Contains(to.CPUFlags, feature) {
			missing = append(missing, feature)
		}
	}
	return missing
}
