package compat

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testArchs = []string{"sm_50", "sm_60", "sm_70", "sm_75", "sm_80", "sm_86", "sm_90"}

const (
	testGPU    = "NVIDIA GeForce GTX 1080, 6.1\n"
	testPython = "12.4\nsm_50 sm_60 sm_70 sm_75 sm_80 sm_86 sm_90\n"
	testCPU    = "processor\t: 0\nflags\t\t: fpu sse4_2 avx avx2\nvmx flags\t: vnmi\n\nprocessor\t: 1\nflags\t\t: fpu sse4_2 avx avx2\n"
)

type fakeHost struct {
	query, smi, python          string
	queryErr, smiErr, pythonErr error
	missing                     []string // programs that are not installed
	probed                      []string // interpreters asked to run the probe
}

func newFakeHost(t *testing.T) *fakeHost {
	t.Helper()
	smi, err := os.ReadFile("testdata/nvidia-smi.txt")
	require.NoError(t, err)
	return &fakeHost{query: testGPU, smi: string(smi), python: testPython}
}

func (h *fakeHost) run(_ context.Context, args ...string) ([]byte, error) {
	switch {
	case len(args) == 1 && args[0] == "nvidia-smi":
		return []byte(h.smi), h.smiErr
	case strings.Join(args, " ") == "nvidia-smi --query-gpu=name,compute_cap --format=csv,noheader":
		return []byte(h.query), h.queryErr
	case len(args) == 3 && (args[0] == "python" || args[0] == "python3") && args[1] == "-c" && args[2] == torchProbe:
		h.probed = append(h.probed, args[0])
		if slices.Contains(h.missing, args[0]) {
			return nil, &exec.Error{Name: args[0], Err: exec.ErrNotFound}
		}
		return []byte(h.python), h.pythonErr
	}
	return nil, errors.New("unexpected command: " + strings.Join(args, " "))
}

func (h *fakeHost) collect(ctx context.Context) (Facts, error) {
	return Collect(ctx, h.run, strings.NewReader(testCPU))
}

func TestCollect(t *testing.T) {
	got, err := newFakeHost(t).collect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, Facts{
		GPUName:    "NVIDIA GeForce GTX 1080",
		ComputeCap: 610,
		DriverCUDA: 13.0,
		ImageCUDA:  12.4,
		TorchArchs: testArchs,
		CPUFlags:   []string{"fpu", "sse4_2", "avx", "avx2"},
	}, got)
}

func TestCollectUsesLowestCapabilityGPU(t *testing.T) {
	h := newFakeHost(t)
	h.query = "NVIDIA GeForce RTX 3090, 8.6\r\nNVIDIA GeForce GTX 1080, 6.1\r\nNVIDIA H100, 9.0\r\n"
	got, err := h.collect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 610, got.ComputeCap)
	assert.Equal(t, "NVIDIA GeForce GTX 1080", got.GPUName)
}

func TestCollectCapabilityConversion(t *testing.T) {
	for in, want := range map[string]int{"8.6": 860, "12.0": 1200, "10.3": 1030} {
		h := newFakeHost(t)
		h.query = "Some GPU, " + in + "\n"
		got, err := h.collect(context.Background())
		require.NoError(t, err)
		assert.Equal(t, want, got.ComputeCap, in)
	}
}

func TestCollectReadsOtherHeaderLayouts(t *testing.T) {
	for header, want := range map[string]float64{
		"CUDA Version:  12.8":    12.8,
		"CUDA UMD Version: 13.2": 13.2,
	} {
		h := newFakeHost(t)
		h.smi = "NVIDIA-SMI 610.57.04   " + header + "   |\n"
		got, err := h.collect(context.Background())
		require.NoError(t, err, header)
		assert.Equal(t, want, got.DriverCUDA, header)
	}
}

func TestCollectWithoutTorch(t *testing.T) {
	cases := map[string]func(*fakeHost){
		"no python at all":     func(h *fakeHost) { h.missing = []string{"python", "python3"} },
		"python without torch": func(h *fakeHost) { h.python = "None\n-\n" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			h := newFakeHost(t)
			change(h)
			got, err := h.collect(context.Background())
			require.NoError(t, err)
			assert.Empty(t, got.TorchArchs)
			assert.Zero(t, got.ImageCUDA)
			assert.Equal(t, 610, got.ComputeCap)
		})
	}
}

func TestCollectFallsBackToPython3(t *testing.T) {
	h := newFakeHost(t)
	h.missing = []string{"python"}
	got, err := h.collect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, testArchs, got.TorchArchs)
	assert.Equal(t, []string{"python", "python3"}, h.probed)
}

func TestCollectBrokenTorch(t *testing.T) {
	for name, cause := range map[string]error{
		"probe exits 1":      errors.New("exit status 1"),
		"killed":             errors.New("signal: killed"),
		"run fails":          os.ErrPermission,
		"its own deadline":   context.DeadlineExceeded,
		"its own cancelling": context.Canceled,
	} {
		for _, missing := range [][]string{nil, {"python"}} {
			h := newFakeHost(t)
			h.missing, h.pythonErr = missing, fmt.Errorf("run python: %w", cause)
			_, err := h.collect(context.Background())
			assert.ErrorIs(t, err, cause, name)
			// python3 is a stand-in for a missing python, not a second try.
			assert.Len(t, h.probed, len(missing)+1, name)
		}
	}
}

func TestCollectTorchWithoutCUDA(t *testing.T) {
	h := newFakeHost(t)
	for _, out := range []string{"None\n-\n", "None\r\n-\r\n", "a warning\nNone\n-\n"} {
		h.python = out
		got, err := h.collect(context.Background())
		require.NoError(t, err, "%q", out)
		assert.Empty(t, got.TorchArchs)
		assert.Zero(t, got.ImageCUDA)
	}
}

func TestCollectCUDABuildWithoutArchs(t *testing.T) {
	for _, archs := range []string{"-", "", "compute_90", "[]"} {
		h := newFakeHost(t)
		h.python = "12.4\n" + archs + "\n"
		_, err := h.collect(context.Background())
		assert.Error(t, err, "%q", archs)
		if archs != "" { // an empty line is lost in trimming and reads as short output
			assert.ErrorContains(t, err, "CUDA 12.4 reports no usable GPU architecture", "%q", archs)
		}
	}
}

func TestCollectErrors(t *testing.T) {
	boom := errors.New("boom")
	cases := map[string]struct {
		change func(*fakeHost)
		is     error
		says   string
	}{
		"query fails":        {change: func(h *fakeHost) { h.queryErr = boom }, is: boom, says: "query GPUs"},
		"smi fails":          {change: func(h *fakeHost) { h.smiErr = boom }, is: boom, says: "run nvidia-smi"},
		"no GPUs":            {change: func(h *fakeHost) { h.query = "\n" }, says: "no GPU listed"},
		"no comma":           {change: func(h *fakeHost) { h.query = "No devices were found\n" }, says: "unexpected line"},
		"capability unknown": {change: func(h *fakeHost) { h.query = "Some GPU, [N/A]\n" }, says: "unexpected compute capability"},
		"one bad GPU":        {change: func(h *fakeHost) { h.query = testGPU + "Some GPU, [N/A]\n" }, says: "unexpected compute capability"},
		"header unreadable":  {change: func(h *fakeHost) { h.smi = "CUDA Version: N/A\n" }, says: "read driver CUDA version"},
		"python garbage":     {change: func(h *fakeHost) { h.python = "hello\n" }, says: "unexpected output"},
		"version garbage":    {change: func(h *fakeHost) { h.python = "new\nsm_90\n" }, says: "unexpected CUDA version"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := newFakeHost(t)
			c.change(h)
			_, err := h.collect(context.Background())
			assert.ErrorContains(t, err, c.says)
			if c.is != nil {
				assert.ErrorIs(t, err, c.is)
			}
		})
	}
}

func TestCollectDeadlineDuringPython(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	h := newFakeHost(t)
	run := func(c context.Context, args ...string) ([]byte, error) {
		if args[0] == "python" {
			<-c.Done()
			return nil, errors.New("signal: killed")
		}
		return h.run(c, args...)
	}
	_, err := Collect(ctx, run, strings.NewReader(testCPU))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestCollectCancelledDuringPython(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newFakeHost(t)
	run := func(c context.Context, args ...string) ([]byte, error) {
		if args[0] == "python" {
			cancel()
			return nil, errors.New("signal: killed")
		}
		return h.run(c, args...)
	}
	_, err := Collect(ctx, run, strings.NewReader(testCPU))
	assert.ErrorIs(t, err, context.Canceled)
}

func TestCollectCPUInfoErrors(t *testing.T) {
	boom := errors.New("boom")
	_, err := Collect(context.Background(), newFakeHost(t).run, iotest.ErrReader(boom))
	assert.ErrorIs(t, err, boom)

	for _, cpuinfo := range []string{"processor\t: 0\n", "flags\t\t:\n", "flags\t\t: \n"} {
		_, err = Collect(context.Background(), newFakeHost(t).run, strings.NewReader(cpuinfo))
		assert.ErrorContains(t, err, "no CPU flags", "%q", cpuinfo)
	}
}

func TestCovers(t *testing.T) {
	assert.True(t, Covers(testArchs, 610))
	assert.True(t, Covers(testArchs, 890))
	assert.False(t, Covers(testArchs, 1200))

	newer := []string{"sm_75", "sm_80", "sm_86", "sm_90", "sm_120"}
	assert.False(t, Covers(newer, 610))
	assert.True(t, Covers(newer, 1200))

	assert.False(t, Covers([]string{"sm_86"}, 800), "older minor than the arch")
	assert.True(t, Covers([]string{"sm_100"}, 1000))
	assert.False(t, Covers([]string{"sm_100"}, 100))
	assert.False(t, Covers([]string{"compute_90", "sm_", "sm_9", "sm_a", "sm_90x"}, 900))
}

func TestCoversArchitectureSpecificVariants(t *testing.T) {
	for _, arch := range []string{"sm_90a", "sm_90f"} {
		assert.True(t, Covers([]string{arch}, 900), arch)
		assert.False(t, Covers([]string{arch}, 890), arch)
		assert.False(t, Covers([]string{arch}, 910), arch)
	}
	assert.True(t, Covers([]string{"sm_90a", "sm_90"}, 910))

	lo, hi := CapRange([]string{"sm_80", "sm_90a"})
	assert.Equal(t, 800, lo)
	assert.Equal(t, 900, hi)

	lo, hi = CapRange([]string{"sm_90a", "sm_90"})
	assert.Equal(t, 900, lo)
	assert.Equal(t, 999, hi)

	assert.NoError(t, CheckGPU(Facts{TorchArchs: []string{"sm_90a"}}, 900, 0))
}

func TestCapRange(t *testing.T) {
	lo, hi := CapRange(testArchs)
	assert.Equal(t, 500, lo)
	assert.Equal(t, 999, hi)

	lo, hi = CapRange([]string{"sm_120", "compute_37", "sm_86", "sm_100"})
	assert.Equal(t, 860, lo)
	assert.Equal(t, 1299, hi)

	lo, hi = CapRange([]string{"compute_90"})
	assert.Zero(t, lo)
	assert.Zero(t, hi)
}

func TestCheckGPU(t *testing.T) {
	session := Facts{ImageCUDA: 12.4, TorchArchs: testArchs}

	err := CheckGPU(session, 1200, 13.0)
	require.ErrorIs(t, err, ErrGPUUnsupported)
	assert.ErrorContains(t, err, "sm_90")
	assert.ErrorContains(t, err, "12.0")

	err = CheckGPU(session, 890, 12.2)
	require.ErrorIs(t, err, ErrDriverTooOld)
	assert.ErrorContains(t, err, "12.4")
	assert.ErrorContains(t, err, "12.2")

	assert.NoError(t, CheckGPU(session, 890, 12.4))
	assert.NoError(t, CheckGPU(Facts{ImageCUDA: 12.4}, 1200, 12.4), "no archs: GPU check skipped")
	assert.NoError(t, CheckGPU(Facts{TorchArchs: testArchs}, 890, 0), "no image CUDA: driver check skipped")
}

func TestMissingCPU(t *testing.T) {
	from := Facts{CPUFlags: []string{"avx", "avx2", "avx512f"}}
	to := Facts{CPUFlags: []string{"avx"}}
	assert.Equal(t, []string{"avx2", "avx512f"}, MissingCPU(from, to))

	from = Facts{CPUFlags: []string{"avx512f", "fpu", "bmi2", "sse4_2"}}
	assert.Equal(t, []string{"sse4_2", "bmi2", "avx512f"}, MissingCPU(from, Facts{}))
	assert.Empty(t, MissingCPU(from, from))
}
