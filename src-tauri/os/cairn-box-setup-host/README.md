# Box setup host

The orchestrator's side of pairing a new cairnos box. The exchange, the
messages and the box's own checks are in
[`cairn-box-setup`](../cairn-box-setup/README.md).

## Availability

No shipped binary links this crate, and `tests/unlinked.rs` fails if one does.
Its commands are declared in `WITHHELD_COMMANDS`
(`cairn-common/src/operator_floor.rs`), which gives each a floor and a remote
rule while the parity tests require that none has a handler.

Enabling box setup takes a code change that adds the dependency and the
handlers. It is allowed once identity has reviewed the exchange, a separate agent
review has tried to break it, and the acceptance tests pass, including both
flows on real hardware.

## One token, one box

`make_stick` returns the token once and keeps only its SHA-256. A stick works for
24 hours and pairs one box. Nothing is written back to it, so a read-only virtual
drive works too.

| The box presents | Result |
|---|---|
| The token, for the first time | Its certificate is pinned and the token is used, durably, before it is told "accepted" |
| The same token from the same certificate | The same answer, as a new connection |
| The same token from another certificate | Refused, and approval is blocked until a new stick is made. It may be a copied stick or the same box after a restart |
| Another token | Refused. Nothing is recorded, so nobody on the network can block a setup |

Stick removal counts once, within a minute of being asked for. Any other report
of it closes the setup until proceed or the ticket is recorded. It is evidence
that whoever set up the box controls its stick or virtual drive, not proof of
which machine it is.

## What is kept where

| Place | Holds |
|---|---|
| `box-setup.sealed` in the Cairn home | Each open setup's revision, last change, last activity and token hash |
| `box_setups` in `cairn.db` | The ceremony: pin, approval and ticket progress. Never a token or its hash |
| Existing ceremony tables | The signed approval |

Every change is written to the sealed file first and carries the next revision.
A row one revision behind has that change applied as a compare-and-set. Any
other difference closes the setup, if neither record moved while they were read.
Activity is recorded under the same lock that closes an idle setup, so a report
that arrives first keeps it open.
A grant never relies on either copy: it reads the spent approval from the
ceremony tables and encodes the act again to check its setup, box pin and role.

## Restores and restarts

| Event | Effect |
|---|---|
| A Cairn backup is restored | The sealed file is in no backup, so no token returns |
| A copy of the sealed file is put back | The file records its own inode and creation time, so a copy is discarded and every setup closes |
| The original file, kept by a move or hard link, is put back alone | It passes that check, but a setup whose row has moved on closes |
| The sealed file is missing or altered | Every open setup closes |
| The secret store's key is unavailable | Box setup is unavailable and the file stays |
| The host restarts | Setups that have not paired close and their tokens are deleted. A paired setup keeps its pin for two idle hours, and its used token's hash |
| The clock goes back | Open setups close |
| Cairn restarts | Nothing changes |

A filesystem may reuse a freed inode, so the creation time is what refuses a copy
that lands on the original's inode.

Three rollbacks cannot be detected on the machine itself:

- restoring a whole virtual machine with its memory;
- rolling back a live ZFS or Btrfs snapshot that holds both files, without a
  restart;
- putting back the original sealed file, kept by a move or hard link, with a
  matching `cairn.db`, without a restart. Cairn's own account can do this outside
  the agent sandbox, which denies writes to the file.

After any of them, a box still cannot join, and no disk is erased, without a
signed approval. A disk that does not record creation times cannot hold a setup,
and making a stick there fails.

## Reports from a box

Each pairing or resume gives a `SessionLink`. Whatever a box reports, and the
proceed and ticket sent to it, needs the link of the current connection. A later
connection ends the earlier one, even if its stream is still open.

## Approvals

An approval counts only if its ceremony opened after the current connection.
One that was never acted on is asked for again after a reconnection. Once
proceed is recorded, the same box may finish and receive its ticket without a
second signature, and can never be told to proceed again.

A report of a finished install is the box's claim. A ticket needs the spent
approval and, for an install, the recorded proceed. The setup is marked ticketed
before the grant is asked for, so it can no longer be cancelled. A refused
removal undoes that; any other failure is retried.
