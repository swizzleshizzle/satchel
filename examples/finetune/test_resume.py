"""Runs train.py --tiny the way satchel does: start it, SIGTERM it, start it again."""

import os
import re
import shutil
import signal
import subprocess
import sys
import threading
from pathlib import Path

import pytest
import torch

import train

TRAIN = str(Path(__file__).with_name("train.py"))
# One thread: the toy model is tiny, and torch starts up faster.
ENV = dict(os.environ, HF_HUB_OFFLINE="1", OMP_NUM_THREADS="1")
TIMEOUT = 60
OUTPUT = r"step=\d+ loss=\d+\.\d{4}|starting at step 0|(resumed from|already finished at) step \d+"

# Starts train.py and makes it send itself SIGTERM at an exact moment, so these
# tests don't depend on how fast the machine is. The first argument is either
# the start of an output line, or "import:<module>".
SIGNAL_AT = """
import builtins, os, runpy, signal, sys

trigger, sys.argv = sys.argv[1], sys.argv[2:]

def terminate():
    os.kill(os.getpid(), signal.SIGTERM)

class AtImport:
    def find_spec(self, name, path=None, target=None):
        if trigger == "import:" + name:
            terminate()

real_print = builtins.print

def print_then_terminate(*args, **kwargs):
    real_print(*args, **kwargs)
    if args and str(args[0]).startswith(trigger):
        terminate()

sys.meta_path.insert(0, AtImport())
builtins.print = print_then_terminate
runpy.run_path(sys.argv[0], run_name="__main__")
"""


def command(out, *args):
    return [TRAIN, "--tiny", "--out", str(out), *map(str, args)]


def run(out, *args, sigterm_at=None):
    """Run to the end, require exit 0 and return the output lines."""
    launcher = ["-c", SIGNAL_AT, sigterm_at] if sigterm_at else []
    done = subprocess.run(
        [sys.executable, *launcher, *command(out, *args)],
        env=ENV, timeout=TIMEOUT, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    assert done.returncode == 0, done.stdout
    lines = done.stdout.splitlines()
    assert_no_stray_output(lines)
    return lines


def losses(lines):
    found = (re.fullmatch(r"step=(\d+) loss=(\d+\.\d{4})", line) for line in lines)
    return {int(m[1]): m[2] for m in found if m}


def checkpoints(out):
    return sorted(p.name for p in out.iterdir())


def load(out, step):
    return torch.load(out / f"step-{step}" / "state.pt", map_location="cpu", weights_only=True)


def assert_no_stray_output(lines):
    assert all(re.fullmatch(OUTPUT, line) for line in lines), lines[-20:]  # e.g. a warning


@pytest.fixture(scope="module")
def whole_run(tmp_path_factory):
    """An uninterrupted 20-step run that saves five times: (its output, its --out)."""
    out = tmp_path_factory.mktemp("whole")
    return run(out, "--steps", 20, "--save-every", 4), out


@pytest.fixture
def finished(whole_run, tmp_path):
    """A copy of that run's checkpoints, for a test to carry on from."""
    return Path(shutil.copytree(whole_run[1], tmp_path / "ckpt"))


def test_sigterm_saves_and_resumes(tmp_path):
    # A real signal from outside. --steps is far out of reach and nothing is
    # saved periodically, so only the SIGTERM can have written the checkpoint.
    child = subprocess.Popen(
        [sys.executable, *command(tmp_path, "--steps", 10**6, "--save-every", 10**6)],
        env=ENV, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    watchdog = threading.Timer(TIMEOUT, child.kill)  # reading a pipe has no timeout
    watchdog.start()
    try:
        first = []
        for line in child.stdout:
            first.append(line.rstrip())
            if line.startswith("step=5 "):
                child.send_signal(signal.SIGTERM)
                break
        first += child.stdout.read().splitlines()
        assert child.wait(timeout=TIMEOUT) == 0, first[-20:]
    finally:
        watchdog.cancel()
        child.kill()
        child.wait()

    assert_no_stray_output(first)
    assert first[0] == "starting at step 0"
    last = max(losses(first))
    assert checkpoints(tmp_path) == [f"step-{last}"]

    second = run(tmp_path, "--steps", last + 2)
    assert second[0] == f"resumed from step {last}"
    assert list(losses(second)) == [last + 1, last + 2]


def test_ignores_partial_checkpoint(finished):
    partial = finished / "step-999.tmp"
    partial.mkdir()
    (partial / "state.pt").write_bytes(b"cut off by a crash")

    lines = run(finished, "--steps", 24, "--save-every", 4)

    assert lines[0] == "resumed from step 20"
    assert checkpoints(finished) == ["step-20", "step-24"]


def test_newest_means_highest_number(tmp_path):
    for name in ("step-950", "step-1000", "step-2000.tmp"):
        (tmp_path / name).mkdir()

    assert train.saved_steps(tmp_path) == [950, 1000]


def test_keeps_newest_two(whole_run):
    assert checkpoints(whole_run[1]) == ["step-16", "step-20"]  # of 4, 8, 12, 16, 20


def test_resumed_run_matches_uninterrupted(whole_run, tmp_path):
    before = losses(run(tmp_path, "--steps", 20, sigterm_at="step=7 "))
    after = losses(run(tmp_path, "--steps", 20))

    assert list(before) == list(range(1, 8))
    assert list(after) == list(range(8, 21))
    assert {**before, **after} == losses(whole_run[0])
    # The scaler never changes a loss here, so compare its state: it counts steps.
    assert load(tmp_path, 20)["scaler"] == load(whole_run[1], 20)["scaler"]


def test_sigterm_during_startup_leaves_the_checkpoint_alone(finished):
    saved = (finished / "step-20" / "state.pt").read_bytes()

    # Once during the slow imports, once just before the first step.
    for moment in ("import:torch", "resumed from"):
        lines = run(finished, "--steps", 30, sigterm_at=moment)
        assert lines == ["resumed from step 20"], moment
        assert checkpoints(finished) == ["step-16", "step-20"]
        assert (finished / "step-20" / "state.pt").read_bytes() == saved


def test_finished_run_says_so(finished):
    lines = run(finished, "--steps", 20)

    assert lines == ["resumed from step 20", "already finished at step 20"]


def test_checkpoint_loads_safely_with_everything_needed(whole_run):
    state = load(whole_run[1], 20)

    assert set(state) == {"step", "seed", "adapter", "optimizer", "scaler", "rng", "cuda_rng"}
    assert state["step"] == 20
    assert state["adapter"] and all(name.startswith("head.") for name in state["adapter"])  # no base
    assert state["optimizer"]["state"] and state["scaler"]


def test_saving_the_same_step_twice(tmp_path):
    train.save(tmp_path, 5, {"step": 5}, keep=2)
    train.save(tmp_path, 5, {"step": 5}, keep=2)

    assert checkpoints(tmp_path) == ["step-5"]


def test_a_save_cut_off_partway_leaves_the_previous_checkpoint(tmp_path, monkeypatch):
    train.save(tmp_path, 5, {"step": 5}, keep=2)

    def disk_full(state, file):
        file.write(b"only a few bytes")
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(torch, "save", disk_full)
        with pytest.raises(OSError, match="disk full"):
            train.save(tmp_path, 10, {"step": 10}, keep=2)

    assert train.saved_steps(tmp_path) == [5]
    assert load(tmp_path, 5) == {"step": 5}


def test_unreadable_checkpoint_says_what_to_delete(tmp_path, monkeypatch):
    (tmp_path / "step-5").mkdir()
    (tmp_path / "step-5" / "state.pt").write_bytes(b"damaged")
    monkeypatch.setattr(sys, "argv", command(tmp_path))

    with pytest.raises(RuntimeError, match=re.escape(f"delete the folder {tmp_path / 'step-5'}")):
        train.main()

    assert checkpoints(tmp_path) == ["step-5"]  # nothing is removed for you


def test_real_run_refuses_to_train_without_a_gpu(tmp_path, monkeypatch):
    def load_real():
        pytest.fail("went on to load the real model")

    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)
    monkeypatch.setattr(train, "load_real", load_real)
    monkeypatch.setattr(sys, "argv", ["train.py", "--out", str(tmp_path)])

    with pytest.raises(SystemExit, match="GPU"):
        train.main()
