# A fine-tune that survives a move

`train.py` is a small LoRA fine-tune of `Qwen/Qwen2.5-0.5B` on the
[TinyStories](https://huggingface.co/datasets/roneneldan/TinyStories) dataset
(licence: CDLA-Sharing-1.0), meant for a GPU with 8 GB of memory. You can stop it
on one machine and carry on from the same step on another. Copy its save and
resume code into your own scripts.

## Run it

It expects the PyTorch 2.5.1 image (`pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime`).
`requirements.txt` leaves that image's `torch` alone. Without `--tiny` it needs a
GPU, and stops with an error if it finds none.

```bash
pip install -r requirements.txt
python train.py --out /work/ckpt
```

Inside a satchel session, with this folder copied to `/work/finetune`, start it
with `satchel run` so that a move can stop it and start it again:

```bash
pip install -r /work/finetune/requirements.txt        # in the session
satchel run demo -- python /work/finetune/train.py --out /work/ckpt
ssh root@satchel-demo tail -f /work/.satchel/job.log  # follow it
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--out` | required | where checkpoints go |
| `--steps` | 2000 | total steps, counting earlier runs |
| `--save-every` | 50 | steps between checkpoints |
| `--keep` | 2 | checkpoints to keep |
| `--tiny` | off | toy model on the CPU, no downloads, for the tests |

The first run downloads the model (about 1 GB) and about 20 MB of text into the
Hugging Face cache. satchel does not save that cache, so both are downloaded again
on each new machine and use none of your storage. A stop during a download takes
effect only after the model has loaded.

## The two rules

Any training script that follows these moves cleanly:

1. **On `SIGTERM`, save a checkpoint and exit with code 0.** Only set a flag in
   the signal handler, and check it after each step. Install the handler early,
   before slow imports and model loading.
2. **On start, resume from the newest complete checkpoint.** Write each
   checkpoint into a temporary folder and rename it when it is complete, so a
   crash never leaves a half-written one that looks finished.

satchel sends the signal to the job's main process only, and waits 10 minutes by
default for it to exit. It never kills it.

## What is in a checkpoint

Each `step-<N>/state.pt` holds everything that changes during training:

| Part | Why |
| --- | --- |
| adapter | the LoRA weights, the only weights being trained |
| optimizer | AdamW's running averages; without them the loss jumps |
| grad scaler | the current fp16 loss scale |
| random number state (CPU and GPU) | dropout continues where it left off |
| seed and step | each batch is computed from these, so the data order is the same |

The base model is not in it: it never changes and is downloaded at a pinned
revision. Every checkpoint kept counts towards your storage cap, which is why
only two are kept. If the newest one cannot be read, the script stops and names
the folder to delete to go on from the one before it.

The learning rate here is constant. If you add a schedule, or anything else with
state, save that too.

The file loads with `torch.load(..., weights_only=True)` onto any device. To use
the trained adapter, set up the model with the same `LoraConfig` and call
`model.load_state_dict(state["adapter"], strict=False)`.

## What is not identical after a move

On a different GPU model, losses can differ slightly in the last digits, and
those differences can grow as training goes on, because different chips round
differently. Carrying a checkpoint between a GPU and the CPU also changes which
random numbers dropout gets. The step, the data order and the trained
weights so far carry over exactly.

## Tests

```bash
pip install pytest
pytest -q
```

They use `--tiny`, run on the CPU and need no network.
