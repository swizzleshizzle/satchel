# Security

## Report a problem

Please don't open a public issue for a security problem. On this repository's **Security** tab, choose **Report a vulnerability**. Only the maintainers can see the report.

Say what an attacker could do, how to reproduce it, and which commit you used. Leave out real keys and private data. This is a small project without a fixed response time, and only the newest version is fixed.

## What satchel protects

- **Stored data** is encrypted on your machine or in the session before it is uploaded. Without the keys, the storage provider can't read your files, change them unnoticed, or pass one object off as another.
- **Your keys go only to the machine that satchel started.** Agents are reached through Tailscale only. Each one gets its own secret when it starts, and has to prove that it knows it before satchel sends it keys, files or orders.
- **Your root key** never leaves the home machine. A rented machine gets the keys of its own session only.

## What it doesn't protect

**A rented machine**

- Its owner can read everything in the session while it runs there, including Claude Code's login and your other secret files. "In memory only" keeps those off its disk, not away from its owner. Sign out of those logins, or replace them, after you rent from someone you don't trust.
- With Cloudflare R2, it gets temporary keys and not yours. This holds for endpoints like `https://ACCOUNT_ID.r2.cloudflarestorage.com`. Buckets bound to a jurisdiction, such as the EU, count as another S3 provider. The keys can read and write that session's snapshots and the encrypted pieces of all sessions, and list the names and sizes of everything in the bucket, which include the names of your sessions. They can't delete anything. Writing includes overwriting, so a host could damage the pieces of other sessions too. The keys expire a day after satchel last sent some.
- With Amazon S3, other S3 providers and R2 buckets bound to a jurisdiction, it gets your storage key, and can copy it. `satchel move` warns about that. With it, a past host can do in the bucket whatever that key allows, until you replace the key. It can also change the record of where its session runs. satchel then refuses to end another session's machine, but its messages can name a wrong number.
- What it can decrypt is its own session only.
- It gets the session's keys, which never change. A past host whose storage key or token still works can read later snapshots of that session and add forged ones. satchel doesn't start those by itself: home notes each snapshot that it ordered, and `satchel up` stops and asks you when there is a newer one. **If you accept a forged one, its files and its job run on your home machine**, in the session's container. So accept a snapshot only if you know that a save was cut off, and trust the owners of the machines you rented: a past host can choose the time of a forged one, and can replace a save that was cut off before home saw it.
- It can read the secret with which its agent proves itself, like any program that runs as root in a session's container. That secret is no use for another machine or a later start.
- It can imitate that session's SSH host key, which comes from the same keys.
- With Azure, it gets no key but a token for the one container. It can't delete with that, but it can overwrite, lock or archive objects. It can also change the record of where any session runs. The token expires a day after satchel last sent one.
- With any provider, it can store as much as it likes until its keys expire, also past satchel's cap, **and you pay for that**. Set a budget alert.
- **After a rental for which `satchel move` warned that the machine gets your key, [replace the storage key](docs/setup.md#after-a-rental).** With any provider, use a bucket that holds nothing but satchel's data.

**After a move home**

- Files and the job from the rented machine run in a container on your home machine, as root in that container. It can't gain rights through programs like `sudo`, but it is not a sandbox for hostile code: it can reach your home network, and read and change `~/.satchel/replica`, which holds the first copy of every session. [Back that folder up](docs/setup.md#back-up-the-first-copy) where containers can't reach it.

**Storage**

- The provider can see session names, when snapshots were made, how many pieces there are and how big, and when a session changes machines.
- Whoever has your storage key can delete objects, put back an older version of one, or add many, which makes satchel slow.
- Whoever has your storage key can delete or damage the snapshot that counts. satchel then says so, and doesn't go back to an older one by itself. It knows which one counts from a note on the home machine, in `~/.satchel/confirmed`. A new home machine that has only the root key has to believe the note in the storage. It can't notice that somebody put an older note back. If somebody deleted the note, `satchel up` asks you.
- A process in a session's container could swap files in `~/.satchel/replica` for links while satchel reads there.

**Money**

- satchel sets no limit on how long a rental lasts or what it costs in total, and doesn't ask before renting. If the home machine goes offline, the rental goes on. `satchel ls` shows it and `satchel destroy` ends it. Keep only a small prepaid balance at Vast.

**Images**

- The default base image is named by a tag, which its publisher can change.

Two plans deal with past hosts: [temporary storage keys](docs/design/limited-keys.md), built for R2, and [confirmed snapshots](docs/design/confirmed-snapshots.md), built. Session keys that change after a rental are not built.
