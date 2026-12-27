# Proposal: satchel without a fixed provider

**Status: begun.** Storage, machines and the network are behind interfaces inside the program. Amazon S3 and Azure Blob are built in, but not tried with Amazon or Azure themselves. The goal: satchel's core knows no company's product. Storage, rented machines, the network and the container program each sit behind an interface, and today's services become the first implementation of each. Amazon S3 should be as easy to set up as R2.

"Checked" below means read in this repository or in the provider's documentation. What nobody has checked is marked **to test**.

## Summary

- Use **adapters compiled into the one binary**, chosen in the config. No plug-ins loaded at run time.
- Storage is nearly there. Amazon S3 and Azure Blob are built, but tried only against stand-ins.
- Rented machines are behind an interface, but messages, settings and leases still name Vast.
- The network is the hard part. Tailscale does three jobs at once. The realistic alternative is **SSH, dialled from home to the rented machine**, and it does less than Tailscale.
- Containers already have an interface. A second implementation has little value now.

## Where the code stands

| Part | Interface | The one implementation | What still ties it to one service |
|---|---|---|---|
| Storage | `backend.Backend` | a local folder, S3, Azure Blob | Nothing. Only R2 has been tried with a real account. Without a region satchel sends `auto`, which is R2's, except to Amazon, whose address names the region |
| Machines | `compute.Provider` | `internal/provider/vast` | Leases and records name a machine `vast:<number>`. Messages name Vast and its console, and so do the config and `--to vast` |
| Network | `agent.Node` and `agent.Network` for connections, `networkAdmin` in `internal/cli/services.go`, with `move.Mesh` as the part that a move needs, for keys and devices, `network.Peer` for who is calling | `internal/mesh`, with Tailscale | The key in `TS_AUTHKEY`, the config and the messages. The SSH server and the forwards are in `internal/mesh` too, though they need little of it |
| Containers | `runtime.Runtime` | Docker | Settings and messages name Docker. Only the home machine uses it |

Which service is used is decided in one place, `internal/cli/services.go`, for storage in `backend.Open`, and for containers where the CLI calls `runtime.NewDocker`. Outside tests, no other code imports the packages of Vast or Tailscale.

A lease already names its holder as `vast:<id>`. Leases can become `<compute>:<id>` without changing the ones that exist.

Not covered: satchel supports NVIDIA GPUs only. That is a separate limit (`internal/compat`).

## Compiled in, not loaded

An adapter handles the user's keys: the storage key, the account that pays for machines, the network. A plug-in loaded at run time would be someone else's program with all of those. It would also have to be sent to every rented machine, because the same satchel binary runs there.

Compiled in, an adapter is reviewed with the rest, and the checksum that a rented machine checks covers it. For the user it still feels like plug-ins: name a service in the config and it works. Adding one takes a package, a line in a list, its settings and a pass of the shared tests. The cost is that a new service needs a release of satchel, and that each adapter's libraries make the binary bigger.

A storage service that speaks S3 needs no code at all.

## The four interfaces

The names are suggestions. The promises are what matters, because the shared tests check them.

### Storage

`backend.Backend` stays as it is: `Name`, `Put`, `Get`, `Exists`, `List`, `Usage`, and no delete.

Promises:

- An object is there completely or not at all. A `Get`, `Exists` or `List` that starts after a `Put` has succeeded sees it. Leases and "the latest snapshot" rely on that. Amazon documents it for S3. Azure's documentation promises it too.
- "Not found" is told apart from every other failure. A wrong address or a refused key must never read as "no such object".
- `Usage` counts everything that is billed, including unfinished uploads. (On Azure it misses those over an object that exists, which no listing shows. Azure drops them after a week.)
- Errors never hold a key.

Optional abilities, which the core asks for and can do without:

| Ability | Used for | Without it |
|---|---|---|
| Reachable from outside | a replica that a rented machine can use | that replica is only for home |
| Temporary download link | giving a rented machine the satchel program | another way to deliver the program, or no moves |
| Limited credentials | the [limited keys proposal](limited-keys.md) | the full key is handed over, with a warning |
| Write only if unchanged | closing a known gap: two machines that take a lease at the same moment both believe they have it | as today |

**The cap stays on by default.** Every storage service that bills gets 9 GB if the config says nothing, whoever runs it. No unlimited default for a new service. Messages name R2's 10 GB only for R2.

**Downloads can cost money.** R2 charges nothing for them. Amazon's price page lists 100 GB a month free, then a price per GB. Each move to a rented machine downloads the session, a move home the work done there, and `satchel check` the whole latest snapshot. A `download_price_per_gb` setting would let `move` show that beside the machine's price.

### Compute

`compute.Provider` has `Search`, `Create`, `Get`, `List` and `Destroy`, and `Need`, `Offer`, `Machine` and `Instance` are satchel's own types. IDs are text there: Vast's are numbers, RunPod's are not. Leases and the notes of unfinished moves still hold a number, so they must accept both before a second provider comes.

Promises:

- **No machine is lost.** `Create` returns an ID, or an error that says nothing was rented, or `ErrCreateUnclear`. In the last case satchel looks for the label, so `List` must show every machine of the account with its label. An unclear request is never repeated.
- `Destroy` on a machine that is gone succeeds. A passing failure is never reported as "gone".
- An `Instance` says whether it is dead, which means that it will not run again. One in a state that the adapter does not know is not dead.
- An `Offer` says what an hour costs, disk included, and what traffic costs, or that this isn't known.
- Only datacenter machines are offered. On Vast that is a filter, on RunPod the `SECURE` cloud.

The start script is in `internal/compute`, because every provider needs the same steps: get the program, check its checksum, start the agent. There are two kinds of provider:

- **Container providers** (Vast, RunPod) start the session's image themselves. The adapter is small.
- **VM providers** (Azure, AWS, Google) start an empty computer. The adapter also has to install the GPU driver and Docker, start the image and pass the GPU on. That is slower to start, costs more to build, and has more ways to fail while it bills.

### Network

Tailscale does three jobs today:

1. **Control:** home talks to the agent of a session.
2. **Access:** you reach a session by name, with `ssh root@satchel-demo` or `http://satchel-demo:8888`, from any of your devices.
3. **Joining and leaving:** home makes a key for a new machine, renames it and removes it.

Every network must promise, for control:

- **Encrypted** from end to end. The provider of the network or of the machine's connection can't read or change it.
- **The peer proves who it is, both ways.** The agent accepts orders only from home. Home accepts only the agent it started.
- **A connection stays with one peer**, and both ends can derive the same value from it, which nobody in between can reproduce. This is what the proof is tied to.
- **Access can be ended** for one machine without touching the others.

**The proof sits above the network.** The security work gives every agent a random secret when it starts. The agent has to show that it knows it before home sends anything. The network supplies only the value to tie the proof to:

| Network | The value |
|---|---|
| Tailscale | the agent's own tailnet address, which Tailscale guarantees |
| SSH | the ID of the SSH session, which both ends compute |

An IP address would not do for SSH: behind address translation, the two ends see different ones. That proof shows the agent to home. Home shows itself to the agent by its tag on Tailscale, and would do so by its key on SSH. The proof and the records of who was started are already separate from the network code (`internal/proof` and `internal/starts`).

#### The alternative: SSH from home

The deciding question is who can call whom. A home machine is usually behind a router and can't be called. A rented machine can't get special network rights inside its container, but Vast and RunPod can both open a TCP port to it. So home calls the rented machine.

- Home makes two key pairs per machine: one for the agent's server, one for itself. The machine gets its own private key and home's public key, in its environment, as it gets the Tailscale key today. Each side accepts only the other's key. Nothing is trusted on first use.
- One SSH connection carries the control API and the ports. satchel already contains a Go SSH server.
- Ending access is simple: the keys are used for one machine and forgotten with it. No account and no device list.
- A session at home opens its port on `127.0.0.1` only.

What you would lose:

| With Tailscale | With SSH |
|---|---|
| Reach a session from any device by name | Go through the home machine. satchel would write an entry for your SSH config, so that `ssh satchel-demo` still works |
| Open `http://satchel-demo:8888` | `satchel forward demo 8888`, then `localhost` |
| The session can reach your other devices | Not possible |
| No open port on the rented machine | One open port, which strangers will try. It answers only to home's key |
| Works when home is off | Access goes through home, so home has to be on |

**To test:** how each provider tells the outside port number. Vast gives it inside the machine, and home needs it outside. Also whether a long connection survives; the agent must carry on without it, as it does now.

**WireGuard** was the other candidate. It can run inside the program without special rights, but it needs an open UDP port. Vast offers that; RunPod's documentation shows only TCP and HTTP. It would also need its own addresses, names and SSH access on top. SSH gives more for less.

**Headscale** is a server you run yourself that Tailscale's programs can use. It removes the company but not the software. It would be a smaller step: a setting for the server's address and another way to make keys and delete devices. **To test:** keys for short-lived machines and deleting a device through its API, which its documentation pages don't describe.

### Containers

`runtime.Runtime` stays. Settings move under `[runtime]`, and messages stop saying "docker" where the program could be another.

A second one would be Podman, whose commands resemble Docker's. I'd leave it until someone needs it, because only the home machine is affected. **To test then:** GPUs, pausing, and who owns the files in shared folders.

## Config

```toml
[[replicas]]
name = "home"
kind = "local"
path = "/data/satchel"

[[replicas]]                      # Amazon S3, R2 or anything else that speaks S3
name = "cloud"
kind = "s3"
endpoint = "s3.eu-west-1.amazonaws.com"
region = "eu-west-1"
bucket = "my-satchel"
access_key = "..."
secret_key = "..."
limit_gb = 50

[[replicas]]                      # new
name = "work"
kind = "azure-blob"
account = "..."
container = "satchel"
account_key = "..."               # stays at home; sessions get tokens signed with it

[compute.vast]
api_key = "..."

[compute.runpod]                  # new
api_key = "..."

[network]
kind = "tailscale"                # or "ssh"

[network.tailscale]
oauth_client_id = "..."
oauth_client_secret = "..."

[runtime]
kind = "docker"
```

- `satchel move demo --to vast` stays, and `--to runpod` works the same way. The word is the name of the compute section.
- Several compute sections may be there at once. There is one network for all sessions.
- Each service has fixed, known settings, so a mistyped key stays an error, as today.
- Today's `[vast]`, `[tailscale]`, `docker_bin` and `docker_host` keep working. Having both the old and the new form of one is an error.
- `satchel init` asks which services to use, and writes only those sections.

## One test suite per interface

Each adapter runs the same tests for its interface, on three levels:

1. **Against a stand-in**, on every change: a small fake of the service, with its errors, slow answers and lost replies. No account, no network.
2. **Against real software on the test machine** where that exists: an S3 server, Azure's storage emulator, an SSH server.
3. **Against the real service**, only when asked for. It needs an account and explicit permission in the environment, uses a few MB or the cheapest machine, has a spending limit, and removes what it made. An adapter is called supported only after passing this once.

The tests that matter most:

| Interface | Tests |
|---|---|
| Storage | seen right after writing; missing against refused against wrong address; an interrupted upload; more names than fit on one page; full usage; no key in errors; a link expires |
| Compute | a lost reply to `Create` leaves a findable machine and never a second one; destroying twice; states; a price is always given or marked unknown; no key in errors |
| Network | someone else with the right name gets nothing; a relayed proof fails; a machine whose access has ended can't return; the agent refuses anyone but home; a dropped connection |
| Containers | the existing Docker tests, written against the interface |

On top of these, one full move away and home for each compute adapter and each network.

## Order of work

Sizes are changed lines, tests included. They are rough guesses from the size of today's code: the Vast client is about 600 lines, the S3 one about 300, `internal/mesh` about 1,600, all without tests.

| Step | What | Size | Needs from the user |
|---|---|---|---|
| 1 | **Storage, neutral, with Amazon S3**. Done: the region, messages, the shared storage tests against a real S3 server on the test machine, a [setup guide](../other-storage.md). Left: the test with Amazon itself | done | an AWS account and a bucket key for the test |
| 2 | **Azure Blob**. Done: the adapter, tokens for sessions, the shared tests against Azurite, a [setup guide](../other-storage.md#azure-blob-storage). Left: the test with Azure itself | done | an Azure storage account for the test |
| 3 | **Compute, neutral**. Done: own types, IDs as text, start script moved. Left: the new config with the old one still read, leases that name the provider (`vast:` is also written out in `internal/session` and `internal/agent/secrets.go`), messages, the shared tests | medium, about 700 left | nothing |
| 4 | **A second compute provider: RunPod** | medium, about 1,000 | an account and approval for a paid test |
| 5 | **Network, neutral**. Done: outside tests, only `internal/cli/services.go` imports `internal/mesh`. Left: the SSH server and the forwards on any network | small, about 300 left | nothing |
| 6 | **SSH network**, with access through home | large, about 2,500 | approval for a paid test |
| 7 | **Azure machines**. Not planned | large, about 2,000 | quota for GPU machines and approval for a paid test |

Steps 1 and 2 don't depend on the others. Step 3 comes before 4 and 7, and step 5 before 6. Each step is a branch of its own that can be merged and used by itself.

**To test in step 1:** whether Amazon S3 works with the way satchel names buckets in addresses. Amazon's documentation says that this way is still supported.

**Settled in step 2:** satchel has the account's key, and only at home. With it, home signs a link to download satchel, for that one file and 30 minutes, and a token for each session, for the one container and 24 hours. The token can read, create, write and list, but not delete. Every order that has a session use storage brings a new token, so the 24 hours only have to outlast the longest save or restore. A single token can only be ended by regenerating the key.

satchel speaks to Azure without Microsoft's library, which would bring many others along for five kinds of request. All requests are made with such tokens, also home's own, so there is one way of signing.

**To test with a real account:** the rights of the token, as the emulator may be less strict; what the listing shows of soft-deleted copies and versions, which count towards the cap; and whether an Azure token with only the "create" right stops overwriting. Its table of rights suggests so. That would fit the limited keys proposal.

## Decisions of the maintainer

Made on 2026-12-26:

1. Services are built into satchel and chosen in the config. Someone else adds one by contributing it, or by building their own copy.
2. Azure is for storage only, so step 7 isn't planned.
3. The basic features have to work without Tailscale: step 6.
4. The 9 GB cap is the default for every paid storage service.
5. At Azure, satchel signs in with the storage account's key. Signing in with a Microsoft account may follow.
