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

On the home machine:

```bash
git clone https://github.com/swizzleshizzle/satchel.git
cd satchel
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

Now open `~/.satchel/config.toml`. Add the R2 replica at the end (or [other storage](other-storage.md), such as Amazon S3 or Azure):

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
| `base_image` | `pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime` | what new sessions start from. Use a fixed version tag or an `@sha256:` digest, see [below](#a-fixed-image) |
| `memory_gb` | 8 | memory limit of a session on the home machine |
| `shm_gb` | 2 | shared memory of a session on the home machine |
| `disk_gb` | 100 | disk to rent on Vast |
| `forward_ports` | `[8888, 6006]` | ports of a session you can reach (Jupyter, TensorBoard) |
| `secret_files` | Claude Code's login | secrets, by full path, that never enter a snapshot. Up to 16 files of at most 1 MiB; list files, not folders. If you set this, repeat Claude Code's login (`/root/.claude/.credentials.json`) to keep it in the list. See [below](#secret-files) |
| `limit_gb` (per replica) | 9 for `s3` and `azure-blob`, none for `local` | storage cap, see the [README](../README.md#how-your-data-is-kept). It is for one bucket, but R2's free 10 GB are for your whole Cloudflare account: with several buckets, keep the sum of their limits at 9 or below. `satchel ls` warns if it is more |

### A fixed image

A snapshot holds only what differs from the image, so home and the rented machine have to start from the very same one. A tag such as `latest` can mean another image tomorrow. For `base_image` and `--image`, use a tag that names one version, as the default does, or a digest (`name@sha256:...`), which can never change.

### Secret files

- A move sends secret files separately. satchel writes them on a rented machine in memory only. A file that you, or a program, create or replace there is on that machine's disk like any other.
- A move home fetches the listed files from the rented machine, also ones made or changed there. If you deleted one there, the copy kept at home comes back, and satchel says so. If you deleted one at home, it isn't sent any more.
- The home machine keeps the copies from the last move in `~/.satchel/secrets/<session>/files.json`, readable only by you. The contents are in base64.
- Common copies beside such a file are left out of snapshots too: `<file>~`, `.tmp`, `.bak`, `.old`, `.orig`, `.new`, `.prev`, numbered ones such as `<file>.1`, and vim's swap files. **Copies with any other name are saved**, encrypted, with the rest of your work.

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

Type these on the client PC, where `satchel` is the function or alias from step 5. The PC has to be connected to your tailnet, signed in with one of the accounts you gave to `--login`.

```bash
satchel new demo
ssh root@satchel-demo
```

The first `new` can take a while: the image may have to be downloaded, and the session records it before it joins your tailnet. Session names are 1 to 31 lowercase letters, digits and hyphens.

Work in `/work`. Programs you install and files you change anywhere in the session are saved with it, except the [ones listed in the README](../README.md#limits-of-this-first-version).

To copy files in and out, use `scp` or `sftp`:

```bash
scp -r examples/finetune root@satchel-demo:/work/
ssh root@satchel-demo pip install -r /work/finetune/requirements.txt
```

Run this on the PC too, in a copy of this repository. The second line installs what the example needs.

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
satchel snapshot demo                                                 # save the files now, and repair damaged copies (--quick: only save)
satchel check demo                                                    # verify every copy, repair what it can
satchel ls                                                            # sessions, where they run, storage used
```

A job runs in `/work` (change with `--dir`) and has 10 minutes to exit when stopped (`--stop-timeout`, 12 hours at most). It is started directly, not through a shell. **For pipes, `&&` or variables, put the commands in a script** in the session and run that: `satchel run demo -- bash /work/job.sh`. Don't write `bash -c '...'` on the client PC: `satchel` runs there through `ssh home`, which loses the quotes, so the wrong command would start. The job does not see variables you `export` in an SSH shell.

`run`, `stop` and `snapshot` refuse while a move or another command for the same session is running. Try again when it's done.

[The example](../examples/finetune/README.md) shows what a training script has to do to survive a move.

## Moving

```bash
satchel move demo --to vast --gpu RTX_4090 --max-price 1.0
satchel move demo --to local
```

A move to Vast needs a running session, an `s3` or `azure-blob` replica with at least 1 GB free under its cap, and a Vast key. `--max-price` is dollars per hour, 1.00 if you leave it out. satchel rents the cheapest verified datacenter machine that fits. It prints the hourly price and the traffic price per GB before it rents, but **it does not ask you to confirm**. Traffic is billed on top of the hourly price.

| Flag | With | Meaning |
|---|---|---|
| `--gpu` | `--to vast` | GPU model, such as `RTX_4090`; any that fits if left out |
| `--gpus` | `--to vast` | how many GPUs, 1 by default |
| `--max-price` | `--to vast` | most to pay per hour |
| `--min-cuda` | `--to vast` | oldest CUDA version the host's driver may have |
| `--disk` | `--to vast` | disk to rent in GB |
| `--image` | `--to local` | the image the session was made from, if it is not `base_image`; a [fixed one](#a-fixed-image) |

### After a rental

**With Cloudflare R2 and Azure there is nothing you have to do**, unless `satchel move` warned that the machine gets your own key. It does that for R2 buckets bound to a jurisdiction, such as the EU. The rented machine never had your key, only [temporary ones](../SECURITY.md) that expire within 24 hours. If you don't trust the host and want to end them at once, replace the key as below. For Azure, see [other-storage.md](other-storage.md#azure-blob-storage).

**With another S3 provider, or after that warning**, the owner of the machine could have copied your key. Replace it once the session is home:

1. Make a new key at the provider. For R2 that is a new token, as in [getting-access.md](getting-access.md#2-cloudflare-r2), step 5.
2. Put its two values into `access_key` and `secret_key` in `~/.satchel/config.toml`.
3. Run `satchel snapshot demo` for each session that is running here. It hands the session what it needs from the new key.
4. Delete the old key at the provider. If another session is on a rented machine, wait until it is home.

If you don't trust the host, also sign out of the logins the session had, such as Claude Code's. [SECURITY.md](../SECURITY.md) says what else a past host could do.

## Updating satchel

Bring rented sessions home **before** you update. If one is still away afterwards, bring it home with the old binary.

A session goes on with the version that started it until its container starts again. So stop the sessions that run here, replace the program, and start them. On the home machine, in your copy of the repository:

```bash
git pull
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o ~/.satchel/bin/satchel.new ./cmd/satchel

# for each session that runs here
~/.satchel/bin/satchel stop demo
DOCKER_HOST=unix:///var/run/docker.sock /usr/bin/docker stop satchel-demo

cp ~/.satchel/bin/satchel.new ~/.satchel/bin/satchel

# for each session again
~/.satchel/bin/satchel up demo
~/.satchel/bin/satchel run demo       # if it had a job
~/.satchel/bin/satchel snapshot demo
```

**Use `cp`, as above.** Don't build straight to `satchel`, and don't move the new file there. With Docker Desktop, containers made before that can't start again, as Docker looks for the old file. If `cp` says `Text file busy`, a session is still running.

The last step gives each session a [confirmed snapshot](#when-satchel-asks-about-a-snapshot). Sessions that still run an older version refuse temporary keys with `secret_key is empty`, or can't check what is stored.

## When satchel asks about a snapshot

Home notes each snapshot that it ordered as **confirmed**, and starts only that one. `satchel up demo` stops if there are newer ones that aren't confirmed, and prints the commands to choose from. `satchel ls demo` lists all snapshots of the session with their times.

- **A `satchel snapshot` or a move was cut off** at the time shown, for example by a reboot. The snapshot holds that work. Start it with `satchel up demo --accept <its id>`.
- **You don't know of any.** Then someone with access to your storage may have added it, such as the owner of a machine you rented. Start the confirmed one with `satchel up demo --accept <the confirmed id>`. satchel doesn't ask about the others again. [Replace the storage key](#after-a-rental) too.

**The time proves nothing by itself**, as whoever adds a snapshot can choose it. If you rented from someone you don't trust, start the confirmed one when in doubt.

`up` also asks if no snapshot of the session is confirmed yet. That is so for a session last saved by a version from before this. The next `satchel snapshot` or move confirms the one that it saves.

If the confirmed snapshot is missing or damaged, `up` stops as well, and names others that you can start with `--accept`, without the work done after them. A session that still runs on a rented machine can come home without that snapshot, as a move saves it anew.

**If stored data is damaged but the session still has its files**, here or on a rented machine, `satchel snapshot demo` repairs it. It reads what is stored of the session and stores damaged pieces again, also those of files that haven't changed. The job goes on meanwhile, but `run`, `stop` and moves of the session have to wait.

Every `satchel snapshot` reads this way, so it takes at least as long as downloading what is stored of the session. **That can cost money:** Vast bills a rented machine's traffic per GB, and Amazon S3 and Azure bill downloads. Cloudflare R2 doesn't. `satchel snapshot demo --quick` only saves what is new.

A move home repairs by itself if the restore finds damage. If that doesn't help, the session stays on the rented machine: [replace the storage key](#after-a-rental), as a past host may still be damaging the data, then move again, or copy your work home with `scp`.

A move to Vast does not. If the restore there finds damage it is rolled back, and you have paid for a few minutes: run `satchel snapshot demo` and move again.

If a piece can't be read or replaced, the snapshot is saved all the same, with a warning. A bucket over its cap takes no snapshot at all, also if a past host filled it with oversized pieces: delete those by hand.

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

**`satchel up demo --take-over`** is for a rented machine that is gone. satchel asks Vast first, and refuses while a machine that belongs to the session still exists and can run. If Vast shows no label for a machine, satchel can't tell whose it is: end it in the Vast console, or give it another label there if it isn't satchel's. A machine that is only offline is cut off for good by this, even if it comes back. It starts the last snapshot here, and **you lose the work done since that snapshot**. Every file in `secret_files` is missing too, Claude Code's login among them: log in again, or take the contents from the [kept copies](#secret-files) before your next move replaces them.

**If the rented machine runs but satchel can't reach the session on it**, first try again in a while. If it stays that way, end the machine yourself, or it goes on billing:

```bash
satchel destroy <id> --force     # ends it; the work since the last snapshot is lost
satchel up demo --take-over      # starts the last snapshot here
```

`satchel ls` shows the ID as `vast:<id>`. `destroy` only ends machines that satchel rented, which it knows by its own record or by the machine's label. `destroy` refuses while a move of the session is running.

**If satchel keeps saying that a machine may be billing** although you ended it in Vast's console, it can't check that, because the Vast key is missing or refused. The message names the note to delete.

**If `satchel ls` warns of a device that satchel didn't start**, something in your Tailscale network carries satchel's tag without satchel knowing it. Harmless causes are a second satchel installation in the same network, a container you just removed, or a command that was killed. If none of these fits, remove the device in the Tailscale admin console and [replace your storage key](#after-a-rental).

**If a move home says that a machine was not destroyed**, satchel couldn't confirm that the machine belongs to this session. It may go on billing. Look at it in the Vast console and end it there if it is yours.

**If satchel says that a session's record names a machine it didn't start**, or refuses to destroy a machine because it was rented for another session, don't work around it. A past host with your storage key could have changed that record, to make you end the wrong machine. Compare the numbers with the Vast console, end there what you no longer need, and [replace your storage key](#after-a-rental).

**If satchel lists files that the snapshot lacks**, these files hold the secrets of the session's agent, which must not travel. Some machine images write them to files such as `/etc/environment`. Put your own settings in another file.

**If satchel says that a record of a start is damaged**, the message names the file and what to do. It never deletes the file by itself, because a rented machine may depend on it.

**If satchel says that an agent can't prove who it is**, it sends that machine nothing.

## After a reboot

A session does not start by itself:

```bash
satchel ls          # warns if a move left a rented machine billing
satchel up demo     # starts the stopped container; nothing is restored
satchel run demo    # starts the job again
```

If you restarted the container yourself with `docker restart`, `satchel up demo` reconnects it.

Your Claude Code login is still there, also after a move home.

## Back up the first copy

Every session's container can read and write the whole folder `~/.satchel/replica`, not only its own part. A move home also brings the files and the job from the rented machine. A hostile rented host could therefore delete the copy at home after that, and overwrite the one in the bucket while its keys still work. If your work matters, back up `~/.satchel/replica` regularly to a place that containers can't reach, such as another computer or a disk you unplug.

## Keep satchel's own folder

`~/.satchel/agents` holds a secret for each session's current container or machine. With it, satchel tells the machine it started from any other. **If you lose that folder while a session is on a rented machine, satchel can't reach the session any more.** Your own `ssh root@satchel-demo` still works, so copy the work out first. Then `satchel destroy <id> --force` ends the machine, and `satchel up demo --take-over` starts the last snapshot here. Sessions running at home aren't affected.

Include all of `~/.satchel` in your backup, and keep that backup as private as the folder: it holds all your keys.
