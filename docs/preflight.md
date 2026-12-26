# Preflight results

Notes from building the first version: checks on real hardware and with real accounts. You don't need them to use satchel.

| Check | Result | Date |
|---|---|---|
| Base image on the home GPU | **Pass** | 2026-12-24 |
| Go on the home machine | go1.27.5. Meets `tailscale.com`'s minimum (1.27.5) | 2026-12-24 |
| Accounts and keys | **Pass**, all three services, see below | 2026-12-24 |
| Vast.ai search API | **Settled**, see below | 2026-12-24 |
| Vast.ai create call (`PUT` or `POST`, quoting in `env`) | **Settled**, see "Renting a machine" below | 2026-12-24 |

## Base image

`pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime`, 3.3 GB, run with `--gpus all --memory 8g --shm-size 2g`.

- Python 3.11.10, PyTorch 2.5.1+cu124
- Supported architectures: `sm_50 sm_60 sm_70 sm_75 sm_80 sm_86 sm_90`
- Home GPU: compute capability 6.1, covered by `sm_60`. No compatibility warning
- 100 steps of fp16 training on a toy model ran correctly
- No native bf16 on the home GPU, so examples must use fp16
- RTX 50-series (12.0) is not covered

## Vast.ai search API

`POST https://console.vast.ai/api/v0/bundles/`, no key needed.

- GPU names use spaces: `RTX 4090` works, `RTX_4090` returns nothing
- `"type": "ondemand"`; CUDA field `cuda_max_good`; `compute_cap` is ×100; `cpu_ram` is in MB
- No datacenter field in the response; datacenter offers have `hosting_type: 1`
- Send `"verified": {"eq": true}`, otherwise deverified machines are included

## Docker on the home machine

- `docker` on `PATH` is a wrapper that runs the Windows `docker.exe`. With it, `-v /home/...:/x` mounts an **empty folder** and reports no error.
- `/usr/bin/docker` with `DOCKER_HOST=unix:///var/run/docker.sock` mounts Linux folders correctly. satchel uses this.

## Keys

Tested from the home machine without printing any value. The keys file is readable only by its owner.

- **R2:** list, write, read and delete all work, limited to the one bucket. The token **can delete objects**, so the only copy must never be in R2
- **Tailscale:** the OAuth client can list devices and create temporary keys for `tag:satchel` and `tag:satchel-cli`. Both test keys were revoked
- **Vast.ai:** search and reading instances work. Renting works, see below
- Vast's instance *list* moved to `GET /api/v1/instances/` (v0 returns 410). A *single* instance is still `GET /api/v0/instances/{id}/`; the v1 form returned 404 for an unknown ID where v0 returned 200, so check the body, not only the status

## Renting a machine

Tested 2026-12-24 with a verified datacenter RTX 3090 at $0.28 per hour, destroyed straight after.

- **Create is `PUT /api/v0/asks/{id}/`** and returns `new_contract`. With no `runtype`, Vast uses `ssh`, and `onstart` runs
- **Fast start:** 25 seconds to `running` and 34 to the script's first report. That host may already have had the image, so others can take longer
- **`env` works as a string of Docker flags.** A single-quoted signed URL full of `&` and `%` arrived unchanged, and downloaded from R2
- `onstart` is limited to 4,048 characters, per Vast's docs
- The container runs as root with `curl` available, but **has no `/dev/net/tun`**, so Tailscale has to run in userspace mode, which `tsnet` does
- PID 1 is Vast's own launcher, so satchel's agent is not PID 1 there. At home it is
- `actual_status` goes from empty to `loading` to `running`
- Destroy took effect at once: the machine was gone from the list on the next request

## Stop and resume with real training

Tested 2026-12-24 on the home GPU with a small PyTorch project: 800 updates, a checkpoint every 50.

- One run was stopped with `SIGTERM` at update 351, its files copied to a new folder, and continued in a new container
- **All 800 losses and the final weights were identical** to an uninterrupted run. Two uninterrupted runs were identical too
- This was one GPU. A different GPU model probably won't match exactly

## A real move to Vast and back

Tested 2026-12-25 with the finished code and `examples/finetune` (the real model, Qwen2.5-0.5B).

- The home GPU, with 8 GB, trained at about 1 step per second and used 6,963 MiB
- The session moved to a rented RTX 3090 at $0.382 per hour and came home while training: **1,020 steps, none missing or repeated**, across two moves and one plain stop
- To Vast took 341 s, about 2.5 minutes of it the host downloading the image. Home took 105 s
- Files, `pip` and `apt` packages, a tool installed on the rented machine, and a secret renewed there all came home. The packages included `curl`, which Vast's launcher installs too
- satchel ended the rental itself, and Vast's list confirmed it. The whole test cost about $0.06
- `satchel check` took 7.5 to 12.5 minutes for 232 MB in 5,000 pieces, because it read them from R2 one at a time. It now reads 16 at once: for 600 small files, about 4 s instead of 45 to 80

Tested again 2026-12-26 with a small PyTorch job, after rented machines had to prove that they are the one satchel started:

- To an RTX 3060 at $0.113 per hour in 88 s, home in 47 s: **1,152 steps, none missing or repeated**
- Files, an `apt` and a `pip` package, a file made there, and a secret renewed there came home
- No key of satchel's was found in the files of the rented machine that were searched, nor in the job's environment
- satchel ended the rental itself, and Vast's list confirmed it. The test cost about $0.03
