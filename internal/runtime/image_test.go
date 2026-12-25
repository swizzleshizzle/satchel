package runtime

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCheckImage(t *testing.T) {
	for _, image := range []string{
		"ubuntu", "pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime", "registry.example.com:5000/a/b_c:v1",
		"a@sha256:" + strings.Repeat("0f", 32), "localhost/x__y--z",
	} {
		assert.NoError(t, CheckImage(image), image)
	}
	for _, image := range []string{
		"", "-v", "--privileged", "a b", "a\n", "a|b", "Upper", "a:", "a/-b", "\x1b[31m", strings.Repeat("a", 600),
	} {
		err := CheckImage(image)
		if assert.Error(t, err, "%q", image) {
			assert.NotContains(t, err.Error(), "\x1b")
			assert.Less(t, len(err.Error()), 300)
		}
	}
}

func TestRecordedImage(t *testing.T) {
	assert.NoError(t, TrustImage("img:1", "img:1", ""))
	assert.NoError(t, TrustImage("img:2", "img:1", "img:2"))
	err := TrustImage("evil/img", "img:1", "img:2")
	assert.ErrorContains(t, err, "evil/img")
	assert.ErrorContains(t, err, "img:1")
	assert.ErrorContains(t, err, "--image")
	// Not even when asked for.
	assert.Error(t, TrustImage("--privileged", "img:1", "--privileged"))
}
