# satchel

satchel moves a training session from your own GPU machine to a rented one, and back.

It is for people who train models at home and sometimes need a bigger GPU. You work in a Linux container, a *session*. When you move it, your files, the packages you installed and your checkpoints go with it, and your training job starts again where it stopped. You don't rebuild the environment on the rented machine.

## Status: early

This is a first version, made by one person and used on one setup. Expect rough edges, and commands and settings that change. **Keep your own copy of work you can't lose**, and keep only a small balance at Vast.

| | |
|---|---|
| Tested for real | Two trips to a rented machine on Vast.ai and back, without losing a training step: a 1 GB model on December 25, 2026, with an earlier version, and a small session on December 26 with this one, including the check that a machine is the one satchel started ([details](docs/preflight.md#a-real-move-to-vast-and-back)) |
| Tested against a stand-in for Vast | Hosts that fail to start, a move that is interrupted or killed, and a rental that Vast won't end |
| Not tried | A host dying in the middle of a real move, VS Code, more than one GPU, storage at any provider other than Cloudflare R2 (Amazon S3 and Azure are built in, but tested only against stand-ins), and a home machine other than the one it was built on (WSL2 with a GTX 1070) |

## A two-minute tour

```bash
satchel new demo                     # a session on your home machine
ssh root@satchel-demo                # work in /work, pip install what you need

satchel run demo -- python /work/finetune/train.py --out /work/ckpt
satchel ls                           # what exists, where it runs, how safe it is
satchel ls demo                      # the snapshots of one session
satchel snapshot demo                # save the files now

satchel move demo --to vast --gpu RTX_4090 --max-price 1.0
ssh root@satchel-demo                # same name, now on the rented machine
satchel move demo --to local         # back home; the rented machine is destroyed

satchel stop demo                    # the job saves a checkpoint and exits

satchel up demo                      # after a reboot: start the session again...
satchel run demo                     # ...and its job
```

For the training script, copy [the example](examples/finetune/README.md) into the session first.

A move stops your job with `SIGTERM`, saves the session, rents a machine, restores the session there and starts the job again. **A rented machine bills by the hour until you move back**, plus traffic per GB. satchel prints both prices before it rents, and does not ask you to confirm.

## What you need

- A **home machine**: Linux or WSL2 with Docker and an NVIDIA GPU
- **Tailscale**, which connects your machines and sessions
- For moving: a **Cloudflare R2** bucket, or [other storage](docs/other-storage.md) such as Amazon S3 or Azure (tested only against stand-ins so far), and a **Vast.ai** account with prepaid credit
- **Go** 1.27.5 or newer, to build it. There are no ready-made downloads yet

## Guides

- [Setup](docs/setup.md): install, configure, first session, what to do when a move goes wrong
- [Getting access](docs/getting-access.md): the accounts, the keys and a budget
- [Example](examples/finetune/README.md): a fine-tune that survives a move

## How your data is kept

- **Encrypted** on your machine before it is stored. Each session has its own key.
- **Two copies**, once you add an R2 replica: one in a folder on the home machine, one in R2. A rented machine writes only to R2, so run `satchel check <name>` after moving back to copy that work home, if the disk has room for it. `check` verifies the latest snapshot in every copy, repairs what it can and says how many copies it repaired. That is normal while a session is on a rented machine or after it came home, for a new replica, and once a full one has room again. Otherwise a replica may have lost data.
- **A 9 GB cap** on R2, so you aren't charged by surprise. The cap is for one bucket, while R2's free 10 GB are for the whole account. satchel keeps 5% back and refuses uploads that would pass 8.55 GB. It warns from about 6.8 GB. The cap counts everything in the bucket. The provider does not enforce it, so set a billing alert too.
- **Saved when you ask.** A snapshot is taken by `satchel snapshot` and by a move, not on a timer. `satchel snapshot` also reads what is stored of the session already, and stores damaged pieces again, so it takes at least as long as downloading that. On a rented machine this is billed as traffic, and Amazon S3 and Azure bill downloads too. `--quick` leaves it out.

## Limits of this first version

**Storage**

- Old snapshots are never deleted, so storage only grows until it reaches the cap. To raise it, set `limit_gb` under the replica in `~/.satchel/config.toml`. Storage beyond your provider's free allowance costs money.

**What moves and what doesn't**

- A session can have about 2 million small files, and fewer if their paths are long. With more, satchel refuses to save before it uploads anything: pack folders of many small files into an archive. One file can be about 1.3 TB.
- A restore needs free disk space for all files of the session, and checks that before it changes anything. At home, new files need it twice if `~/.satchel/replica` is on the same disk as Docker's data. If that doesn't fit, satchel restores without the second copy and says so. **Until you make room, satchel may refuse to save that session or move it away**; then `satchel check` makes the copy.
- satchel leaves 1 GiB free on the disk of a local replica, or a tenth of a disk under 10 GiB. A snapshot or a move away that would need that space is refused, and nothing is saved to R2 either. Only small additions, up to about 128 MiB, may still use part of it. In WSL, satchel sees the size of Linux's virtual disk, so make sure that the Windows drive under it has room too.
- `disk_gb`, the disk of a rented machine, has to hold the session's files and the image.
- Hard links become separate files, sparse files come back at full size, and extended attributes are lost.
- Files that hold another tool's credentials never travel: `/root/.ssh`, `.netrc`, `.git-credentials`, the Hugging Face token and SSH host keys. Log in again after a move. Claude Code's login is the exception, with any file you add to `secret_files`: these never enter a snapshot. A move sends them separately. satchel writes them on a rented machine in memory only, where its owner can still read them, and on your home machine on disk. See [secret files](docs/setup.md#secret-files).
- `/tmp`, `/var/tmp`, `/mnt`, `/media`, the apt package cache and the Hugging Face download cache (`/root/.cache/huggingface/hub`) are not saved. Models and dataset files in it are downloaded again on the new machine.

**Jobs**

- Only the job started with `satchel run` restarts after a move, and only scripts that save on `SIGTERM` and resume from their newest checkpoint carry on. One job per session.
- The signal goes to the job's main process. A launcher whose workers start sessions of their own (`torchrun` does) has to pass the signal on and wait for its workers; `torchrun` does wait.
- A script that leaves a background process behind takes 30 seconds longer to stop. A trainer behind a pipe may hear the signal up to 30 seconds late.

**Machines**

- An image covers one range of GPU architectures. RTX 50 cards don't work with the default image, and satchel won't rent them.
- A session with a very busy home folder may fail to save with `filesystem kept changing during the scan`. Try again when it's quieter.
- One home machine per store. Two home machines sharing a bucket are not protected from each other.
- Sessions' SSH forwards ports only to the session's own `localhost`. Remote (`-R`), agent and X11 forwarding are refused. VS Code Remote-SSH should work, but has not been tried with a real VS Code yet.

**Security**

- A rented machine gets the session's keys, and **can keep copies after the rental**. With R2 and Azure it doesn't get your storage key, but temporary ones that expire within a day. They can't delete anything, but they can overwrite the stored pieces of all sessions. While they work, a past host can read later snapshots of that session and forge new ones. With other S3 providers, and R2 buckets bound to a jurisdiction such as the EU, it gets your key itself: satchel warns you, and you should replace it [after every rental](docs/setup.md#after-a-rental). Use a bucket that holds nothing but satchel's data. Only datacenter hosts are rented. [SECURITY.md](SECURITY.md) has the details.
- The owner of a rented machine can read everything in the session there, including Claude Code's login.
- Every session's container can reach the whole first copy of your data, `~/.satchel/replica`. A hostile rented host could therefore delete or overwrite both copies after a move home, because its files and its job then run there. The protection is [a backup of that folder](docs/setup.md#back-up-the-first-copy) where containers can't reach it.
- That container can also reach your home network. It is not a sandbox for hostile code.
- See [SECURITY.md](SECURITY.md) for the full list, and for how to report a problem.
- Tailnets that require network flow or audit logging refuse satchel's nodes, because satchel turns Tailscale's log upload off.

## License

[Apache License 2.0](LICENSE)
