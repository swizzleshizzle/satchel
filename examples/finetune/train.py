"""LoRA fine-tune that can be stopped on one machine and continued on another.

It does the two things any training script needs for that: on SIGTERM it saves a
checkpoint and exits 0, and on start it resumes from the newest complete one.
"""

import signal

stop_requested = False


def request_stop(signum, frame):
    # Only set a flag. The loop saves once the current step is complete.
    global stop_requested
    stop_requested = True


# Before the slow imports, so that a SIGTERM during start-up is not fatal.
if __name__ == "__main__":
    signal.signal(signal.SIGTERM, request_stop)

import argparse
import os
import re
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import torch
from torch import nn
from torch.nn.functional import cross_entropy

# Pinned revisions: a resumed run must see the same weights and the same text.
MODEL = "Qwen/Qwen2.5-0.5B"
MODEL_REVISION = "060db6499f32faf8b98477b0a26969ef7d8b9987"
DATASET = "roneneldan/TinyStories"  # licence: CDLA-Sharing-1.0
DATASET_FILE = "TinyStoriesV2-GPT4-valid.txt"
DATASET_REVISION = "f54c09fd23315a6f9c86f9dc80f725de7d8f9c64"
SEED = 1234


def load_real():
    """Return model, training tokens, batch size, sequence length, learning rate."""
    # Imported here: they are slow to import, and --tiny needs none of them.
    from huggingface_hub import hf_hub_download
    from peft import LoraConfig, get_peft_model
    from transformers import AutoModelForCausalLM, AutoTokenizer

    path = hf_hub_download(DATASET, DATASET_FILE, repo_type="dataset", revision=DATASET_REVISION)
    with open(path, encoding="utf-8") as f:
        text = f.read(1_000_000)
    tokenizer = AutoTokenizer.from_pretrained(MODEL, revision=MODEL_REVISION)
    tokens = torch.tensor(tokenizer(text, verbose=False)["input_ids"])
    # The model's config leaves sliding-window attention off but still names a window
    # size, which makes transformers warn on every start.
    model = AutoModelForCausalLM.from_pretrained(
        MODEL, revision=MODEL_REVISION, torch_dtype=torch.float32, sliding_window=None
    )
    lora = LoraConfig(
        r=8, lora_alpha=16, lora_dropout=0.05,
        target_modules=["q_proj", "v_proj"], task_type="CAUSAL_LM",
    )
    # A small batch (4 x 256 tokens) for an 8 GB GPU. Lower it if you run out of memory.
    return get_peft_model(model, lora), tokens, 4, 256, 2e-4


class ToyModel(nn.Module):
    """Like the real one: a frozen base, a small trainable part, and dropout."""

    def __init__(self):
        super().__init__()
        self.base = nn.Embedding(64, 32).requires_grad_(False)
        self.head = nn.Sequential(nn.Linear(32, 64), nn.ReLU(), nn.Dropout(0.1), nn.Linear(64, 64))

    def forward(self, input_ids, labels, use_cache=False):
        logits = self.head(self.base(input_ids[:, :-1]))
        return SimpleNamespace(loss=cross_entropy(logits.flatten(0, 1), labels[:, 1:].flatten()))


def load_tiny():
    """A toy model and random tokens, for the tests. Downloads nothing."""
    return ToyModel(), torch.randint(64, (2000,)), 4, 32, 1e-2


def batch(tokens, seed, step, size, length):
    # The data position is just (seed, step): no iterator to save or fast-forward.
    pick = torch.Generator().manual_seed(seed * 1_000_000 + step)
    starts = torch.randint(len(tokens) - length, (size,), generator=pick)
    return torch.stack([tokens[s : s + length] for s in starts.tolist()])


def trainable(model):
    """The weights that training changes (here the LoRA adapter), by name."""
    return {name: p.detach() for name, p in model.named_parameters() if p.requires_grad}


def saved_steps(out):
    """Steps of the complete checkpoints in out, oldest first. Ignores *.tmp."""
    names = (re.fullmatch(r"step-(\d+)", p.name) for p in out.iterdir())
    return sorted(int(m[1]) for m in names if m)


def flush_to_disk(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save(out, step, state, keep):
    for leftover in out.glob("step-*.tmp"):
        shutil.rmtree(leftover)
    final = out / f"step-{step}"
    if not final.exists():
        # The rename is atomic, so a step-<N> folder is always a whole checkpoint.
        tmp = out / f"step-{step}.tmp"
        tmp.mkdir()
        with open(tmp / "state.pt", "wb") as f:
            torch.save(state, f)
            f.flush()
            os.fsync(f.fileno())
        flush_to_disk(tmp)
        tmp.rename(final)
        flush_to_disk(out)
    for old in saved_steps(out)[:-keep]:
        shutil.rmtree(out / f"step-{old}")


def positive(text):
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def main():
    parser = argparse.ArgumentParser(description="LoRA fine-tune that survives a move.")
    parser.add_argument("--out", type=Path, required=True, help="checkpoint folder")
    parser.add_argument("--steps", type=positive, default=2000, help="total steps, counting earlier runs")
    parser.add_argument("--save-every", type=positive, default=50)
    parser.add_argument("--keep", type=positive, default=2, help="checkpoints to keep")
    parser.add_argument("--tiny", action="store_true", help="toy model on CPU, for tests")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    if not args.tiny and not torch.cuda.is_available():
        # On the CPU a rented machine would bill for hardly any progress, and
        # later checkpoints would lose the GPU's random number state.
        sys.exit("no usable GPU: training the real model needs one (--tiny runs on the CPU)")
    device = torch.device("cpu" if args.tiny else "cuda")
    torch.manual_seed(SEED)  # new weights, and the toy base, must be repeatable
    model, tokens, size, length, lr = load_tiny() if args.tiny else load_real()
    model.to(device).train()
    optimizer = torch.optim.AdamW([p for p in model.parameters() if p.requires_grad], lr=lr)
    # fp16 with loss scaling, because older GPUs such as Pascal have no native bf16.
    scaler = torch.amp.GradScaler(device.type)

    start, seed = 0, SEED
    steps_on_disk = saved_steps(args.out)
    if steps_on_disk:
        # Load onto the CPU so that any machine can read it, whatever GPU wrote it.
        # load_state_dict then copies everything to where this run needs it.
        path = args.out / f"step-{steps_on_disk[-1]}" / "state.pt"
        try:
            state = torch.load(path, map_location="cpu", weights_only=True)
        except Exception as error:
            # Going back a step is the user's decision, so don't do it silently.
            raise RuntimeError(
                f"cannot read the newest checkpoint; if it is damaged, delete the folder "
                f"{path.parent} to go on from the one before it"
            ) from error
        if state["adapter"].keys() != trainable(model).keys():
            raise ValueError(f"{path} was saved by a differently configured model")
        model.load_state_dict(state["adapter"], strict=False)  # the base is not in it
        optimizer.load_state_dict(state["optimizer"])
        scaler.load_state_dict(state["scaler"])
        # Last, because building the model above used random numbers.
        torch.set_rng_state(state["rng"])
        if device.type == "cuda" and state["cuda_rng"] is not None:
            torch.cuda.set_rng_state(state["cuda_rng"])
        start, seed = state["step"], state["seed"]
        print(f"resumed from step {start}", flush=True)
    else:
        print("starting at step 0", flush=True)

    if start >= args.steps:
        print(f"already finished at step {start}", flush=True)
        return
    if stop_requested:
        return  # nothing new to save

    for step in range(start + 1, args.steps + 1):
        inputs = batch(tokens, seed, step, size, length).to(device)
        with torch.autocast(device.type, dtype=torch.float16, enabled=device.type == "cuda"):
            loss = model(input_ids=inputs, labels=inputs, use_cache=False).loss
        scaler.scale(loss).backward()
        scaler.step(optimizer)
        scaler.update()
        optimizer.zero_grad()
        print(f"step={step} loss={loss.item():.4f}", flush=True)

        stopping = stop_requested  # read once, so a late SIGTERM is not lost
        if stopping or step % args.save_every == 0 or step == args.steps:
            state = {
                "step": step,
                "seed": seed,
                "adapter": trainable(model),
                "optimizer": optimizer.state_dict(),
                "scaler": scaler.state_dict(),
                "rng": torch.get_rng_state(),
                "cuda_rng": torch.cuda.get_rng_state() if device.type == "cuda" else None,
            }
            save(args.out, step, state, args.keep)
        if stopping:
            return


if __name__ == "__main__":
    main()
