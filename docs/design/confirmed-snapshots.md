# Plan: home confirms each snapshot

**Status: not built.** This replaces part 2 of [limited-keys.md](limited-keys.md), "signed snapshots", with something simpler.

## The problem

A past host keeps its session's keys. While its storage key still works, it can add a forged snapshot of that session, and `satchel up` would start that at home. It can also overwrite the newest snapshot. Someone who can delete in the bucket can make an older snapshot look like the newest.

## The idea

The first plan had every agent sign its snapshots, and home keep a list of whose signature counts from when to when. That isn't needed. An agent saves only when home orders it to, and the home command is still connected to the agent, which has proved who it is, when the save ends. So home can write down what it accepted:

- **The record** holds the snapshot's ID, a SHA-256 digest of its manifest, and a number that goes up by one with each record.
- The manifest names the pieces of the snapshot's list of files, and that list names the pieces of every file. A piece's name is made from its content. So the digest covers the whole snapshot.
- **It is sealed with a key derived from the root key**, which never leaves home. No agent can read or make one.
- It is stored as `sessions/<session>/confirmed` in every replica. With R2, a host's keys can't write there. Home also keeps its own copy in `~/.satchel`, outside the folder that containers can reach.

## What each command does

| Command | Change |
|---|---|
| `snapshot`, and the save in a `move` | Once the agent reports its new snapshot, home reads that manifest, checks that its parent is the confirmed snapshot, and writes the record. In a move this comes before the lease changes. |
| `up`, `move` | Home tells the agent the ID and digest to restore. The agent refuses anything else, instead of taking the newest it finds. |
| `check`, `ls`, `debug index` | They look at the confirmed snapshot, and warn about newer ones that nobody confirmed. |

An agent restores the confirmed snapshot also if a newer, forged one lies beside it.

## When there is no matching record

| Case | What happens |
|---|---|
| The command was cut off after the save, before the record | The next `snapshot` or `move` makes a new snapshot and confirms that. If the session is gone, `up` stops, names the newer snapshot with its time and host, and says how to accept it: `satchel up demo --accept <id>`. |
| A session from before this version | The first command that finds no record at all, neither in the bucket nor at home, confirms the newest snapshot and says so. |
| The bucket has a lower number than home's copy | Someone put an older record back. Home uses its own copy and warns. |
| The confirmed snapshot is missing or differs | `up` stops and says which one is missing. It never goes back to an older one by itself. |
| A new home machine with only the root key | It uses the record in the bucket. It can't notice that an older one was put back. |

## What this doesn't solve

- A host can put anything into the snapshot that it saves **during** its rental. That one is confirmed, because it is the session's real state.
- A host whose keys still work can damage pieces in the bucket. That is noticed when they are read, and repaired from the copy at home if that is intact.
- A past host can still read later snapshots of its session while its keys work. That is part 3.

## Steps

1. The record: its key, format, the copy at home, and the rule for the number. Tests for each case above.
2. Writing it in `snapshot` and `move`, with tests that cut the command off at each point.
3. Restoring by ID and digest in the agent.
4. `up` with `--accept`, then `check`, `ls` and `debug index`.
5. Documentation, and a live test with the stand-in for Vast: a second program with the session's keys and the lent storage keys adds a forged snapshot, and `up` must not start it.

Nothing that is stored now changes its format, and no step needs a rental or a new key.

## Decisions for the maintainer

- **A snapshot that nobody confirmed: stop and ask, or start the confirmed one with a warning?** Suggested: stop. Starting the older one could lose work without the user noticing, and starting the newer one is what this is to prevent.
- **Sessions without any record: confirm the newest one automatically?** Suggested: yes, once, with a message. Otherwise every existing session needs a manual step.
