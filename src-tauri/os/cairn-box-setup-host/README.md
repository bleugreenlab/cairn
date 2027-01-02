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
24 hours and pairs one box. Nothing is written back to the stick, so a read-only
virtual drive works too. The setup lasts at most 24 hours from pairing, and ends
sooner after two idle hours.

| The box presents | Result |
|---|---|
| The token, for the first time | Its certificate is pinned and the token is used, durably, before it is told "accepted" |
| The same token from the same certificate | The same answer, as a new connection |
| The same token from another certificate | Refused, and approval is blocked until a new stick is made. It may be a copied stick or the same box after a restart |
| Another token | Refused. Nothing is recorded, so nobody on the network can block a setup |

A second machine that tries the stick once the setup is ticketed is refused and
recorded, and the approved box still gets its ticket. By then a grant may exist
and a replaced machine may be gone, and the ticket travels only on the approved
box's connection. `Status::warning` then says to remove the machine that joined
if it is not the one that was set up, because the box that paired first may be
the one with the copied stick. If a replaced machine's removal is refused, the
setup returns to the step before the ticket. A second machine then blocks a
join, but not an install that has finished.

Stick removal counts once, within a minute of being asked for. Any other report
of it closes the setup until proceed or the ticket is recorded. After a recorded
ticket it changes nothing, and the box still gets that ticket. While a ticket is
being made the report is answered `Busy` and must be made again, because a
refused removal can still undo the ticket. Stick removal is evidence that whoever
set up the box controls its stick or virtual drive, not proof of which machine it
is.

## The approval keys on the stick

A stick carries a digest of the installation id and every approval key that can
sign when it is made: the active security keys and the active Mac key. The box
accepts no other set. `make_stick` refuses when there is no such key.

A key added or removed afterwards changes the set, so the box would refuse it.
The host then refuses to send the keys, accept an approval or record proceed, and
`Status::approval_keys_changed` says a new stick is needed. An approval that has
already passed proceed, or a join the box accepted, still ends in its ticket.

## What is kept where

| Place | Holds |
|---|---|
| `box-setup.sealed` in the Cairn home | Each open setup's revision, last change, last activity and token hash |
| `box_setups` in `cairn.db` | The ceremony: pin, approval keys' digest, approval and ticket progress, and the step a closed setup had reached. Never a token or its hash |
| Existing ceremony tables | The signed approval |

Every change is written to the sealed file first and carries the next revision.
A row one revision behind has that change applied as a compare-and-set. Any
other difference closes the setup, if neither record moved while they were read.
Text too long for the row is refused before either is written. If the database
still refuses a saved change, the setup closes; if it only fails for a while, the
change is applied later. The sealed file holds at most 8 MiB, and the last 64 KiB
is kept for closing setups, so a full file never stops a cancel.
Every time limit is checked under the same lock that records a change, before the
change. A report that arrives first keeps a setup open, and a resume that crosses
the idle limit during its handshake is refused.
A grant never relies on either copy: it reads the spent approval from the
ceremony tables and encodes the act again to check its setup, box pin and role.
An approval spent more than 24 hours ago, or more than a minute in the future, is
refused.

## Restores and restarts

| Event | Effect |
|---|---|
| A Cairn backup is restored | The sealed file is in no backup, so no token returns |
| A copy of the sealed file is put back | The file records its own inode and creation time, so a copy is discarded and every setup closes |
| The original file, kept by a move or hard link, is put back alone | It passes that check, but a setup whose row has moved on closes |
| The sealed file is missing or altered | Every open setup closes |
| The secret store's key is unavailable | Box setup is unavailable and the file stays |
| The host restarts | Every open setup closes, paired or not, and its token's hash is deleted |
| The clock is seen to go back | Setups that have not paired close. A paired setup closes if the clock is behind its last activity |
| The clock goes back unseen | The 24-hour limits, the idle limit and the minute for stick removal still hold |
| Cairn restarts | Nothing changes |

Elapsed time is the larger of what the wall clock and the time since boot show.
The time since boot counts sleep and cannot be set, but it starts again with the
host. Only the wall clock would then show how long a setup was idle, which is why
a restart closes every setup.

`Status::after_restart` tells the operator what a restart means for the step the
setup had reached:

| The setup was | The box |
|---|---|
| Not yet told to proceed | Erased nothing. It needs a new stick |
| Told to proceed | May finish installing, but gets no ticket. With a new stick it joins as an installed box, or installs again under a new approval |
| Ticketed | Can still join if it holds its ticket, until the ticket expires. Otherwise it needs a new stick |

A filesystem may reuse a freed inode, so the creation time is what refuses a copy
that lands on the original's inode.

Three rollbacks cannot be detected on the machine itself:

- restoring a whole virtual machine with its memory;
- rolling back a live ZFS or Btrfs snapshot that holds both files, without
  restarting the host;
- putting back the original sealed file, kept by a move or hard link, with a
  matching `cairn.db`, without restarting the host. A restart of Cairn alone does
  not reveal it. Cairn's own account can do this outside the agent sandbox, which
  denies writes to the file.

After the last two, the limits in the restored file still count from when it was
written:

- A paired setup comes back only within two hours of the last activity in that
  file, and only for the box that was paired. It can then stay in use until its
  original 24 hours end.
- A setup that had not paired comes back until its stick's original 24 hours end,
  for whoever holds the stick's token.

A rollback to before an approval needs a new signature for a join or an erase. A
rollback to after one reuses the approval already given, for the same setup, box
and role. It cannot make a box erase again, because the box spends each permit
itself. It can give the same box another ticket if the restored database also
lost the record that its first grant was used.

A disk that does not record creation times cannot hold a setup, and making a stick
there fails.

## Reports from a box

Each pairing or resume gives a `SessionLink`. Whatever a box reports, and the
proceed and ticket sent to it, needs the link of the current connection. A later
connection ends the earlier one, even if its stream is still open. `Session` also
carries the `Sequence` that connection starts from.

## Approvals

`challenged` records the challenge the box sent on the current connection and
whether it was for an install or a join. An approval counts only if its act names
that challenge and is of that kind. No clock is involved. A challenge is accepted
only while the setup is paired, and a new connection clears it, so an approval
the box never acted on is asked for again after a reconnection.

Two approvals outlive their connection, because the box has acted on them:

- An install past proceed. The same box may finish and receive its ticket without
  a second signature. It is told to proceed again only if it reports that it erased
  nothing, and then only after a new signature.
- A join the box accepted. `join_accepted` records its `JoinAccepted`, and a join
  is ticketed only after that. If the message is lost, a new approval is needed.

`Session` keeps its stream private. The only way to answer proceed on it is
`ReadyToErase::proceed`, which records it for that session's own setup first. The
box waits ten seconds for the answer. The sealed file's lock can be held for
longer, so the host checks under that lock that it is still in time, and otherwise
records nothing and returns `StoppedWaiting`. The setup then stays approved until
the box reconnects and is approved again.

From its ready signal until it has its answer and has checked the disks, a box
refuses a new connection as busy. Try again after that.

If the box drops the connection just as the host records proceed, or the network
or the disk is slow by several seconds, proceed can be recorded for a box that
never received it. When the box returns it reports `NothingErased`, and
`nothing_erased` takes the setup back to paired. The install then needs a new
challenge and a new signature. A disk that changed after proceed is reported the
same way.

Until the box returns, cancel is refused as too late. If it never does, the setup
closes at the idle limit, and the operator can make a new stick straight away.

`NothingErased` is the box's claim. A dishonest box gains nothing by it that it
could not do to its own disks already.

The host cannot tell when a dishonest box sends a challenge it already used on an
earlier connection. An old approval that names it is still for the same setup,
box pin and role.

`JoinAccepted` and a report of a finished install are the box's claims. A ticket
needs the spent approval, checked again each time, and the recorded acceptance or
proceed. The setup is marked ticketed before the grant is asked for, so it can no
longer be cancelled. A refused removal undoes that; any other failure is retried.

## What the signature does not cover

- **The executor id.** It is derived from the signed setup id, so there is nothing
  to choose.
- **Who asked for a removal, and whether they accepted that work was running.** The
  signed act names the machine being replaced. The acknowledgement affects only
  the work running there.

## Who can use a ticket

A ticket is not tied to the box's key. The installed system starts with a new key,
so there is nothing to tie it to. Any machine that holds the ticket can try it, and
the setup id, image digest, disk serial and role it must report are its own claims:
they catch a mistake, not a thief.

The protection is that the ticket travels only on the connection pinned to the
approved box, works once, and expires after an hour.
