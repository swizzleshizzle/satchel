package compat

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Runs torchProbe in a real interpreter against stand-ins for torch, since the
// fakes elsewhere cannot show that the script itself behaves.
func TestTorchProbe(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed")
	}

	const head = "from types import SimpleNamespace as N\n"
	cases := map[string]struct {
		torch     string // torch/__init__.py; empty means torch is not installed
		wantCUDA  float64
		wantArchs []string
		wantErr   string
	}{
		"working": {
			torch:    head + `version = N(cuda="12.4"); _C = N(_cuda_getArchFlags=lambda: "sm_50 sm_90"); cuda = N(get_arch_list=lambda: [])`,
			wantCUDA: 12.4, wantArchs: []string{"sm_50", "sm_90"},
		},
		"without the private call": {
			torch:    head + `version = N(cuda="11.8"); _C = N(); cuda = N(get_arch_list=lambda: ["sm_70", "sm_80"])`,
			wantCUDA: 11.8, wantArchs: []string{"sm_70", "sm_80"},
		},
		"built without CUDA": {torch: head + `version = N(cuda=None); _C = N()`},
		"not installed":      {},
		"no architectures": {
			torch:   head + `version = N(cuda="12.4"); _C = N(_cuda_getArchFlags=lambda: None)`,
			wantErr: "no usable GPU architecture",
		},
		"crashes on import": {torch: `raise OSError("libcudart.so: cannot open")`, wantErr: "libcudart.so"},
		"a module it needs is missing": {
			torch: `import a_module_torch_needs`, wantErr: "a_module_torch_needs",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if c.torch != "" {
				require.NoError(t, os.Mkdir(filepath.Join(dir, "torch"), 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "torch", "__init__.py"), []byte(c.torch), 0o600))
			}
			h := newFakeHost(t)
			run := func(ctx context.Context, args ...string) ([]byte, error) {
				if args[0] != "python" {
					return h.run(ctx, args...)
				}
				// -S and -E hide any real torch, leaving the one in dir.
				cmd := exec.CommandContext(ctx, python, append([]string{"-E", "-S", "-B"}, args[1:]...)...)
				cmd.Dir = dir
				var stderr strings.Builder
				cmd.Stderr = &stderr
				out, err := cmd.Output()
				if err != nil {
					return nil, &probeError{err, stderr.String()}
				}
				return out, nil
			}

			got, err := Collect(context.Background(), run, strings.NewReader(testCPU))
			if c.wantErr != "" {
				assert.ErrorContains(t, err, c.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.wantCUDA, got.ImageCUDA)
			assert.Equal(t, c.wantArchs, got.TorchArchs)
		})
	}
}

type probeError struct {
	err    error
	stderr string
}

func (e *probeError) Error() string { return e.err.Error() + ": " + e.stderr }
func (e *probeError) Unwrap() error { return e.err }
