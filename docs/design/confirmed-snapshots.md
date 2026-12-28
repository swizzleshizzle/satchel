# Home confirms each snapshot

**Status: built.** This replaces part 2 of [limited-keys.md](limited-keys.md), "signed snapshots", with something simpler. [What was built](#what-was-built) says where the code differs from the plan.

## The problem

A past host keeps its session's keys. While its storage key still works, it can add a forged snapshot of that session, and `satchel up` would start that at home. It can also overwrite the newest snapshot. Someone who can delete in the bucket can make an older snapshot look like the newest.

## The idea

The first plan had every agent sign its snapshots, and home keep a list of whose signature counts from when to when. That isn't needed. An agent saves only when home orders it to, and the home command is still connected to the agent, which has proved who it is, when the save ends. So home can write down what it accepted:

- **The record** holds the snapshot's ID, a SHA-256 digest of its manifest, and a number that goes up with each record.
- The manifest names the pieces of the snapshot's list of files, and that list names the pieces of every file. A piece's name is made from its content. So the digest covers the whole snapshot.
- **It is sealed with a key derived from the root key**, which never leaves home. No agent can read or make one.
- It is stored as `sessions/<session>/confirmed` in every replica. With R2, a host's keys can't write there. Home also keeps its own copy in `~/.satchel`, outside the folder that containers can reach.

## What each command does

| Command | Change |
|---|---|
| `snapshot`, and the save in a `move` | The agent reports the ID and the digest of its new snapshot. Home checks that this is what is stored, and writes the record. In a move this comes before the lease changes. |
| `up`, `move` | Home tells the agent the ID and digest to restore. The agent refuses anything else, instead of taking the newest it finds. |
| `check`, `ls`, `debug index` | They look at the confirmed snapshot, and warn about newer ones that nobody confirmed. |

An agent restores the confirmed snapshot also if a newer, forged one lies beside it.

## When there is no matching record

| Case | What happens |
|---|---|
| The command was cut off after the save, before the record | The next `snapshot` or `move` makes a new snapshot and confirms that. If the session is gone, `up` stops, names the newer snapshot and its time, and says how to accept it: `satchel up demo --accept <id>`. |
| A session from before this version | `up` finds no record at all, neither in the bucket nor at home, and asks. A `snapshot` or a `move` confirms the one it takes. |
| The bucket has a lower number than home's copy | A command was cut off, or someone put an older record back. Home uses its own copy, warns, and renews the one in the bucket. |
| The confirmed snapshot is missing or differs | `up` stops, says which one, and names others that `--accept` can start. It never goes back to an older one by itself. |
| A new home machine with only the root key | It uses the record in the bucket. It can't notice that an older one was put back. |

## What this doesn't solve

- A host can put anything into the snapshot that it saves **during** its rental. That one is confirmed, because it is the session's real state.
- A host whose keys still work can damage pieces in the bucket. That is noticed when they are read, and repaired from the copy at home if that is intact.
- A save that was cut off before home saw it can't be told from a forged one with the same ID. The user has to know whom they rented from.
- An ordinary save, as a move makes it, only sees that a piece is there. A piece that is damaged in every replica would stay so if its file hasn't changed. `satchel snapshot` therefore reads what it would skip and stores bad pieces again. This costs a download of the stored part of the session. A move home does it only if the restore finds damage, as the restore reads everything anyway.
- A past host can still read later snapshots of its session while its keys work. That is part 3.

## What was built

- **The digest comes from the agent**, over the connection on which it has proved who it is. If home took it from the bucket, a past host could swap the manifest before home reads it. An agent of an older version doesn't report one, and its snapshot isn't confirmed.
- **A read asks for the digest too.** A copy with other content counts as damaged, however well it is sealed, and is replaced from a good copy.
- **Home doesn't check the parent.** After a command that was cut off, the parent is a snapshot that nobody confirmed, and the check would refuse the next save. It adds nothing: only an agent that has proved who it is can report a snapshot.
- **satchel never makes a first record by itself.** The plan had the newest snapshot confirmed once. But right after an update, a past host's keys can still work, and its snapshot would be the newest.
- **The record also names the image** that the snapshot was made from. A session on a rented machine can then come home even if its last snapshot is damaged.
- **Home's own copy of the record decides.** If a replica refuses the record, that is a warning, and the next command tries again.
- **The number is the time in seconds**, or one more than the last number if that is higher. So it also goes up if every copy of the record is lost.
- **`up --accept <id>` takes any snapshot of the session**, the confirmed one included. The record then lists the newer ones that the user passed over, so that `up` doesn't stop for them again. Without that, one forged snapshot dated far ahead would stop every `up`, as satchel never deletes. It lists at most 100, to stay small. With more, `up` asks each time, and `--accept` still works.
- **"No record" needs an answer from every replica.** If one doesn't answer, or its copy is damaged, and home has no copy of its own, the command stops. Otherwise a past host could have its own snapshot taken for the first one.
- **`up` proposes no ID if there are several unconfirmed ones**, as a past host can choose the time of its own. `satchel ls <name>` lists them all.
- **`--accept` refuses a snapshot that differs between replicas**, unless its digest is in the record.
- `up` stops for a newer unconfirmed snapshot. `move`, `check`, `ls` and `debug index` warn, and use the confirmed one.

The code is in `internal/session/confirmed.go`. Nothing that was stored before changed its format.

## Decisions

- **A snapshot that nobody confirmed:** `up` stops and asks. Starting the older one could lose work without the user noticing, and starting the newer one is what this is to prevent.
- **Sessions without any record:** `up` asks here too. It only happens to a session that has no container, and one answer is enough.
