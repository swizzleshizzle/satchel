# Setting up satchel

You need two computers, or one that does both jobs:

- **The home machine** runs satchel and your sessions.
- **A client PC** is where you type. It can be Windows, macOS or Linux.

In this guide the home machine is called `home`, and your Tailscale login is `you@example.com`. Use your own.

## 1. The home machine

It needs:

- Linux, or Windows with WSL2
- an NVIDIA GPU and its driver
- Docker that can use the GPU: Docker Engine, or Docker Desktop with its WSL backend
- Go 1.27.5 or newer, to build satchel

Check that a container sees the GPU. This downloads the default image, about 3.3 GB:

```bash
DOCKER_HOST=unix:///var/run/docker.sock /usr/bin/docker run --rm --gpus all --memory 8g --shm-size 2g \
  pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime \
  python -c "import torch; print(torch.cuda.get_arch_list()); print((torch.ones(2, device='cuda')*2).sum().item())"
```

You should see a list of architectures, then `4.0`, and no "not compatible" warning. The list needs an entry with your GPU's major version and the same or a lower minor version. For example, `sm_60` covers a GTX 1080 (6.1).

satchel uses `/usr/bin/docker` and `unix:///var/run/docker.sock`, whatever is on your `PATH`. In some WSL setups the `docker` on `PATH` is a wrapper around the Windows program, and it mounts Linux folders as empty ones. If your real Docker is somewhere else, change `docker_bin` and `docker_host` in the config (step 4).

## 2. Build satchel

On the home machine, in a copy of this repository:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o ~/.satchel/bin/satchel ./cmd/satchel
```

The same file runs inside your sessions and on rented machines, so keep `CGO_ENABLED=0`: it makes a program that doesn't depend on the system's libraries.

The commands below say `satchel`. On the home machine, that is `~/.satchel/bin/satchel`.

## 3. Get accounts and keys

Follow [getting-access.md](getting-access.md). You end up with a file, `~/.satchel/access.env`, that holds your keys. **satchel does not read that file.** You copy its values into the config in step 4.

In short, for Tailscale: the OAuth client holds one tag, `tag:satchel-admin`, which owns `tag:satchel` (sessions) and `tag:satchel-cli` (the satchel command). It needs write access to `auth_keys` and `devices:core`. Each session also has its own list of accounts that may open it. Your tailnet rules are a second lock on top of that list, not a replacement for it.

## 4. Create the config

```bash
~/.satchel/bin/satchel init --login you@example.com
```

`--login` is the Tailscale account signed in on your client PC. Give it once per account: `--login you@example.com --login other@example.com`.

This creates three things in `~/.satchel`:

| File | What it is |
|---|---|
| `config.toml` | your settings and keys |
| `root.key` | the key that all your stored data is encrypted with |
| `replica/` | the first copy of your data, on this machine |

**Back up `root.key` and `config.toml` somewhere else.** Without `root.key` nobody can read your data, not even you. The `chunker_pol` line in the config must also stay as it is.

`init` never overwrites an existing `root.key` or `config.toml`. Set `SATCHEL_HOME` to use a folder other than `~/.satchel`.

Now open `~/.satchel/config.toml`. Add the R2 replica at the end:

```toml
[[replicas]]
name = 'r2'
kind = 's3'
endpoint = 'ACCOUNT_ID.r2.cloudflarestorage.com'
bucket = 'satchel-sessions'
access_key = '...'
secret_key = '...'
```

Then fill in the `[vast]` and `[tailscale]` tables that are already in the file. Don't add them a second time.

```toml
[vast]
api_key = '...'
base_url = 'https://console.vast.ai'

[tailscale]
oauth_client_id = '...'
oauth_client_secret = '...'
tailnet = '-'
```

| In `access.env` | In `config.toml` |
|---|---|
| `R2_ACCOUNT_ID` | the first part of `endpoint` |
| `R2_BUCKET` | `bucket` |
| `R2_ACCESS_KEY_ID` | `access_key` |
| `R2_SECRET_ACCESS_KEY` | `secret_key` |
| `TS_LOGIN` | `allowed_logins`, already set by `--login` |
| `TS_OAUTH_CLIENT_ID` | `oauth_client_id` |
| `TS_OAUTH_CLIENT_SECRET` | `oauth_client_secret` |
| `VAST_API_KEY` | `api_key` under `[vast]` |

Keep the file readable only by you (`chmod 600`), or satchel refuses to load it. It also refuses keys it doesn't know, so a typing mistake shows up at once.

Other settings you may want to change:

| Key | Default | Meaning |
|---|---|---|
| `base_image` | `pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime` | what new sessions start from |
| `memory_gb` | 8 | memory limit of a session on the home machine |
| `shm_gb` | 2 | shared memory of a session on the home machine |
| `disk_gb` | 100 | disk to rent on Vast |
| `forward_ports` | `[8888, 6006]` | ports of a session you can reach (Jupyter, TensorBoard) |
| `secret_files` | Claude Code's login | secrets, by full path, that never enter a snapshot. A move sends them separately; a rented machine keeps them in memory only. List files, not folders. Copies beside such a file, such as `<file>~`, `<file>.tmp`, `<file>.bak`, `<file>.old` and `<file>.orig`, are left out too. If you set this, repeat Claude Code's login (`/root/.claude/.credentials.json`) to keep it in the list |
| `limit_gb` (per replica) | 9 for `s3`, none for `local` | storage cap, see the [README](../README.md#how-your-data-is-kept) |

## 5. The client PC

1. Install Tailscale and sign in with an account you gave to `--login`. No other account can open your sessions, and neither can a tagged device.
2. Add an SSH entry named `home` for the home machine, in `~/.ssh/config`:

   ```
   Host home
       HostName <the home machine's name or address>
       User <your user on it>
   ```

3. On Windows, add this function to your PowerShell profile (`notepad $PROFILE`). `satchel ...` then works from PowerShell, and the PC doesn't need WSL:

   ```powershell
   function satchel { ssh home '~/.satchel/bin/satchel' @args }
   ```

   On macOS or Linux, use `ssh home '~/.satchel/bin/satchel' ...` or an alias.

   PowerShell may remove the `--` that `satchel run` needs before the job's command. satchel then answers `unknown flag: ...` or `put -- between the session's name and the command`. Write `'--'`, with the quotes.

## 6. Your first session

```bash
satchel new demo
ssh root@satchel-demo
```

The first `new` can take a while: the image may have to be downloaded, and the session records it before it joins your tailnet. Session names are 1 to 31 lowercase letters, digits and hyphens.

Work in `/work`. Programs you install and files you change anywhere in the session are saved with it, except the [ones listed in the README](../README.md#limits-of-this-first-version).

To copy files in and out, use `scp` or `sftp`:

```bash
scp -r examples/finetune root@satchel-demo:/work/
```

This needs `scp` from OpenSSH 9.0 or newer (`ssh -V` shows the version). An older one needs an `scp` program in the session too, which the default image doesn't seem to have: use `sftp`, or run `apt-get update && apt-get install -y openssh-client` in the session.

Ports 8888 and 6006 are reached by name, for example `http://satchel-demo:8888`. For any other port, forward it over SSH: with `ssh -L 5000:localhost:5000 root@satchel-demo`, the session's port 5000 is at `localhost:5000` on your PC. Only the session's own `localhost` can be forwarded to.

### VS Code

1. Install the Remote - SSH extension.
2. Run "Remote-SSH: Connect to Host..." from the command palette and enter `root@satchel-demo`.
3. Open the folder `/work`.

**This hasn't been tried with a real VS Code yet.** The default image does not seem to have `curl` or `wget`, so VS Code probably has to copy its server into the session from your PC. If that fails, run `apt-get update && apt-get install -y wget openssh-client` in the session and connect again.

### Claude Code

The default image does not include Claude Code. Install it inside the session, following Anthropic's instructions, and log in once. A move takes the login and your conversations with it. satchel also sets `cleanupPeriodDays` to 3650 in the session, so that Claude Code doesn't delete old conversations, unless you have set your own value.

## Day to day

```bash
satchel run demo -- python /work/finetune/train.py --out /work/ckpt   # start the job
ssh root@satchel-demo tail -f /work/.satchel/job.log                  # follow it
satchel stop demo                                                     # save and exit
satchel run demo                                                      # start the saved job again
satchel snapshot demo                                                 # save the files now
satchel check demo                                                    # verify every copy, repair what it can
satchel ls                                                            # sessions, where they run, storage used
```

A job runs in `/work` (change with `--dir`) and has 10 minutes to exit when stopped (`--stop-timeout`). It is started directly, not through a shell: use `bash -c '...'` for pipes. It does not see variables you `export` in an SSH shell.

[The example](../examples/finetune/README.md) shows what a training script has to do to survive a move.

## Moving

```bash
satchel move demo --to vast --gpu RTX_4090 --max-price 1.0
satchel move demo --to local
```

A move to Vast needs a running session, an `s3` replica with at least 1 GB free under its cap, and a Vast key. `--max-price` is dollars per hour, 1.00 if you leave it out. satchel rents the cheapest verified datacenter machine that fits. It prints the hourly price and the traffic price per GB before it rents, but **it does not ask you to confirm**. Traffic is billed on top of the hourly price.

| Flag | With | Meaning |
|---|---|---|
| `--gpu` | `--to vast` | GPU model, such as `RTX_4090`; any that fits if left out |
| `--gpus` | `--to vast` | how many GPUs, 1 by default |
| `--max-price` | `--to vast` | most to pay per hour |
| `--min-cuda` | `--to vast` | oldest CUDA version the host's driver may have |
| `--disk` | `--to vast` | disk to rent in GB |
| `--image` | `--to local` | the image the session was made from, if it is not `base_image` |

## When a move goes wrong

**A move goes on without its terminal.** If you close the window or lose the connection, it continues. It writes a log on the home machine, in `~/.satchel/logs/move-<name>-<time>.log`.

**Ctrl-C rolls the move back**: the session stays where it was, and a machine rented for the move is destroyed. Once the lease (the record of where the session lives) has moved, the move finishes instead. Press Ctrl-C in a terminal on the home machine. Through the PowerShell function it only closes your connection, and the move carries on.

A move that fails by itself rolls back the same way. If it could not finish the cleanup, the last lines of its output say what is left and what to run.

**If satchel was killed, or the home machine rebooted mid-move:**

1. `satchel ls` warns about a rented machine that no session holds and is still billing.
2. `satchel up demo` unpauses the session here, or starts its stopped container.
3. `satchel run demo` starts the job again.
4. `satchel destroy <id>` ends the leftover machine.

If `satchel ls` shows `vast:<id>` as the holder, the session lives on that machine: `satchel move demo --to local` brings it back. If a command refuses because of a leftover container, its message says what to do.

**`satchel up demo --take-over`** is for a rented machine that is gone. satchel asks Vast first, and refuses while the machine still exists and can run. It starts the last snapshot here, and **you lose the work done since that snapshot**. You also have to log in to Claude Code again.

## After a reboot

A session does not start by itself:

```bash
satchel up demo     # starts the stopped container; nothing is restored
satchel run demo    # starts the job again
```

Your Claude Code login is still there, also after a move home. Only a session that an older version of satchel brought home still has it in memory: log in again there.
