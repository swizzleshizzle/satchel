# Preflight results

Checks made for the first version, on real hardware and with real accounts.

| Check | Result | Date |
|---|---|---|
| Base image on the home GPU | **Pass** | 2026-12-24 |
| Go on the home machine | go1.27.5. Meets `tailscale.com`'s minimum (1.27.5) | 2026-12-24 |
| Accounts and keys | **Pass**, all three services, see below | 2026-12-24 |
| Vast.ai search API | **Settled**, see below | 2026-12-24 |
| Vast.ai create call (`PUT` or `POST`, quoting in `env`) | Not done, needs a key and a short rental | |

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
- `/usr/bin/docker` with `DOCKER_HOST=unix:///var/run/docker.sock` mounts Linux folders correctly. Satchel must use this.

## Keys

Tested from the home machine without printing any value. The keys file is readable only by its owner.

- **R2:** list, write, read and delete all work, limited to the one bucket. The token **can delete objects**, so the only copy must never be in R2
- **Tailscale:** the OAuth client can list devices and create temporary keys for `tag:satchel` and `tag:satchel-cli`. Both test keys were revoked
- **Vast.ai:** search and reading instances work. Renting is not tested yet
- Vast's instance *list* moved to `GET /api/v1/instances/` (v0 returns 410). A *single* instance is still `GET /api/v0/instances/{id}/`; the v1 form returned 404 for an unknown ID where v0 returned 200, so check the body, not only the status
