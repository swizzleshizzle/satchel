// Package compat decides whether a training session can run on a rented machine.
package compat

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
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

// torchProbe prints two lines: torch.version.cuda ("None" without CUDA or
// without torch), then the architectures separated by spaces ("-" if none).
//
// Only torch itself being absent is caught: any other import failure means a
// broken install, which must not pass for "no torch". The private call is
// preferred because torch.cuda.get_arch_list returns nothing whenever PyTorch
// cannot reach a GPU.
const torchProbe = `try:
    import torch
except ModuleNotFoundError as e:
    if e.name != "torch":
        raise
    print("None")
    print("-")
else:
    v = torch.version.cuda
    archs = []
    if v is not None:
        f = getattr(torch._C, "_cuda_getArchFlags", None)
        archs = (f() or "").split() if f else torch.cuda.get_arch_list()
    print(v)
    print(" ".join(archs) or "-")
`

// The extensions compiled training code commonly depends on.
var cpuFeatures = []string{"sse4_2", "avx", "f16c", "fma", "avx2", "bmi2", "avx512f"}

var (
	// Matched by label, not column: nvidia-smi's header layout varies between versions.
	driverCUDAPattern = regexp.MustCompile(`CUDA (?:\w+ )?Version:\s*(\d+\.\d+)`)
	imageCUDAPattern  = regexp.MustCompile(`^\d+\.\d+`)
)

// Collect gathers the facts of the machine that run executes commands on.
// A missing PyTorch is not an error; a GPU or PyTorch that cannot be read is,
// because guessing could rent the wrong machine.
//
// run must return the command's stdout only, and the error for a program that
// does not exist must wrap exec.ErrNotFound.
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

	if f.ImageCUDA, f.TorchArchs, err = probeTorch(ctx, run); err != nil {
		return Facts{}, fmt.Errorf("probe PyTorch: %w", err)
	}

	if f.CPUFlags, err = cpuFlags(cpuinfo); err != nil {
		return Facts{}, fmt.Errorf("read CPU flags: %w", err)
	}
	return f, nil
}

// probeTorch returns zero values if there is no PyTorch, or none built for CUDA.
func probeTorch(ctx context.Context, run func(ctx context.Context, args ...string) ([]byte, error)) (float64, []string, error) {
	out, err := run(ctx, "python", "-c", torchProbe)
	if errors.Is(err, exec.ErrNotFound) {
		out, err = run(ctx, "python3", "-c", torchProbe)
	}
	switch {
	case ctx.Err() != nil:
		// A killed probe's own error rarely says that it was cancelled.
		return 0, nil, ctx.Err()
	case errors.Is(err, exec.ErrNotFound):
		return 0, nil, nil // no Python, so no PyTorch
	case err != nil:
		return 0, nil, err
	}
	return parseTorch(string(out))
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
	lines := strings.Split(strings.TrimSpace(out), "\n")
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
	if lo, _ := CapRange(archs); lo == 0 {
		// Skipping the GPU check could rent a GPU the session cannot use.
		return 0, nil, fmt.Errorf("PyTorch built for CUDA %s reports no usable GPU architecture: %q", version, archs)
	}
	return cuda, archs, nil
}

func cpuFlags(cpuinfo io.Reader) ([]string, error) {
	s := bufio.NewScanner(cpuinfo)
	for s.Scan() {
		key, value, _ := strings.Cut(s.Text(), ":")
		if strings.TrimSpace(key) == "flags" {
			if flags := strings.Fields(value); len(flags) > 0 {
				return flags, nil
			}
			break
		}
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	return nil, errors.New("no CPU flags in cpuinfo")
}

// archCap converts an arch such as sm_86 to a compute capability (860). The
// last digit is the minor version, so sm_120 is 12.0. A suffixed variant such
// as sm_90a is exact: its code is not promised to run on any other capability.
func archCap(arch string) (computeCap int, exact, ok bool) {
	digits, ok := strings.CutPrefix(arch, "sm_")
	if !ok {
		return 0, false, false
	}
	if base := strings.TrimRight(digits, "af"); len(digits)-len(base) == 1 {
		digits, exact = base, true
	}
	n, err := strconv.ParseUint(digits, 10, 16)
	if err != nil || n < 10 {
		return 0, false, false
	}
	return int(n/10)*100 + int(n%10)*10, exact, true
}

// Covers reports whether code built for archs runs on a GPU of capability cap:
// an arch serves its own major version from its minor version upwards, and an
// exact variant only its own capability.
func Covers(archs []string, cap int) bool {
	return slices.ContainsFunc(archs, func(arch string) bool {
		c, exact, ok := archCap(arch)
		if exact {
			return c == cap
		}
		return ok && c/100 == cap/100 && c <= cap
	})
}

// CapRange returns the capability range worth searching for archs, from the
// lowest arch to the end of the highest major version, or to an exact variant
// itself. It returns 0, 0 if no arch is usable.
func CapRange(archs []string) (lo, hi int) {
	for _, arch := range archs {
		c, exact, ok := archCap(arch)
		if !ok {
			continue
		}
		if lo == 0 || c < lo {
			lo = c
		}
		if !exact {
			c = c/100*100 + 99
		}
		hi = max(hi, c)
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

// CPUFacts reads only the CPU's features, of the machine whose cpuinfo it is.
func CPUFacts(cpuinfo io.Reader) (Facts, error) {
	flags, err := cpuFlags(cpuinfo)
	if err != nil {
		return Facts{}, fmt.Errorf("read CPU flags: %w", err)
	}
	return Facts{CPUFlags: flags}, nil
}
