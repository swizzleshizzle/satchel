# Proposal: limited storage keys and signed snapshots

**Status: part 1 is built for Cloudflare R2, without the bucket lock.** [What was built](#what-was-built) differs from the plan in some points. Parts 2 and 3 aren't built.

## The problem

A rented machine can copy what it is given. With the full storage key, its owner can still do this after the rental ends:

1. delete or overwrite everything in the bucket, for all sessions;
2. read later snapshots of the session it had;
3. add a forged snapshot of that session, which `satchel up` would start at home;
4. delete the newest snapshot, so that an older one looks like the newest.

## Part 1: a storage key per rental

R2 can derive [temporary credentials](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/) from an existing key. The home machine can sign them itself, without an extra API token. They are bound to a bucket, to name prefixes, to a list of allowed actions and to a lifetime.

| | A rented machine would get |
|---|---|
| Read | `GetObject`, `HeadObject` and listing, under `chunks/`, `snapshots/<session>/` and `sessions/<session>/` |
| Write | `PutObject` and multipart uploads, under `chunks/` and `snapshots/<session>/` only |
| Delete | nothing |
| Lifetime | a few hours. Home sends a new one over the tailnet while the session is there |

- Reading and writing cover different prefixes, so this takes two credentials.
- **Overwriting** is still possible with `PutObject`. A [bucket lock](https://developers.cloudflare.com/r2/buckets/bucket-locks/) on `chunks/` and `snapshots/` prevents it, along with deletion. satchel never rewrites those objects, except when a damaged copy in the bucket is repaired, by `check` or by any read; that would then need the lock lifted. A lock can also stop the user from emptying the bucket, so it should be optional and set up by the user.
- If home is off for longer than the lifetime, the host can't save until home is back. The training goes on, and the snapshot is tried again. A longer lifetime makes this rarer and a copied key useful for longer. Suggested: 24 hours, renewed every hour.
- The host's storage cap must still be counted for the whole bucket. That needs listing without a prefix, or home has to tell the host how much room is left. Suggested: home tells it.
- Other S3 providers differ. Without temporary credentials, satchel should say at `move` that the full key is handed over.

**To test first, because the documentation doesn't say:** the longest lifetime; whether a credential with only the actions above is accepted; how listing behaves with prefix limits; and whether `minio-go`'s uploads need any other action.

With the lock, this closes 1 and 4, apart from the lifetime that is left, and narrows 2 and 3 to that time.

### What was built

Home signs three keys for each session, with a lifetime of 24 hours. This holds for sessions at home too.

| Key | Allowed actions | Where |
|---|---|---|
| Read | `GetObject`, `HeadObject` | `chunks/`, `snapshots/<session>/` |
| Write | `PutObject` | `chunks/`, `snapshots/<session>/` |
| List | `ListObjectsV2`, `ListMultipartUploads`, `ListParts` | the whole bucket |

- **Point 1 isn't closed completely.** Without the bucket lock, a host can overwrite the pieces of all sessions while its key lasts, and its own session's newest snapshot.
- **Three keys, not two**, and none for `sessions/<session>/`: agents don't use what is there.
- **No renewal every hour.** An agent uses storage only when home orders it to save or restore, and home sends new keys with each order.
- **The host counts the bucket itself**, instead of being told how much room is left. Two sessions can save at the same time. Told once, each could use the same room, and together they would pass the cap. The price is that a host sees the names and sizes of all objects. The other way would be to let saves wait for each other, while a rented machine bills.

Tests against R2 on 2026-12-27 showed:

- R2 accepted lifetimes of up to a year, though its documentation allows 7 days.
- Listing with a prefix limit works only for that prefix or a longer one.
- `minio-go` needs no action but `PutObject` for satchel's uploads.
- Outside its prefixes a key gets a 403, also for objects that don't exist.

## Part 2: signed snapshots

**Built instead, in a simpler way: [home confirms each snapshot](confirmed-snapshots.md).** The plan below is what it replaced.

Encryption shows that a snapshot was made by someone with the session's keys. A past host has those. A signature would show which machine made it.

- Each agent makes an Ed25519 key when it starts. Home fetches the public key over the connection on which the agent has proved who it is, and records it with the instance and the time.
- An agent signs every manifest over its name and content. The content already includes the snapshot before it and the IDs of all pieces.
- Home keeps a list per session of the public keys that may sign, and until which snapshot. When a session leaves a machine, home closes that machine's entry with the last snapshot it accepted.
- The list is stored in the bucket too, signed with a key derived from the root key, with a number that only goes up. A new home machine with the root key can then use it. Rented machines get the matching public key, so they can check what they restore.
- `up`, `move`, `check` and `ls` ignore a manifest without a valid signature, and say so.

This closes 3. For 4, home also remembers each session's newest snapshot, and warns when the bucket offers an older one. A home machine that has lost everything but the root key can't notice that.

## Part 3: session keys that change

Only new keys stop a past host from reading later snapshots (2). Every session would get a key number, raised after each rental, and new pieces would use the new key. Pieces stored earlier stay readable with the old one, so a manifest has to name the key of each piece. Pieces that both keys cover are stored twice, so a session's storage can grow by up to its full size per rental.

Suggested: leave this out of the first step, as Part 1 already ends a past host's access to the bucket.

## Order and size

1. Part 1 without the lock (built). It takes away the most, and changes nothing that is stored.
2. Part 2. It adds a signature to manifests, so it is cheaper while there are few users.
3. The optional lock, then Part 3 if it is still wanted.

## Decisions for the maintainer

- Is it right that a host can list the whole bucket, or should saves wait for each other?
- Should satchel refuse storage providers without temporary keys? Now it only warns.
- Is storing a session again after each rental worth it, for Part 3?
