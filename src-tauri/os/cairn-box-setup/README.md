# Cairnos box setup

The installer and orchestrator use this library over a byte stream. A new box
pairs only with a setup stick, which carries a setup id, a random 32-byte token,
the orchestrator's certificate pins, the installation id and a digest of its
approval keys.

## The exchange

1. The orchestrator dials the box. The session is TLS 1.3 with X25519MLKEM768
   only, both sides present a certificate, and there is no resumption or early
   data.
2. The box checks the orchestrator's certificate against the stick's pins and
   its signature. It writes nothing until that handshake has finished.
3. The box sends its setup id and token.
4. The orchestrator compares the token's SHA-256, durably records the box's
   certificate and the token as used, and only then answers "accepted".

Only the pinned orchestrator can receive the token, and only a holder of the
token can have sent it. A machine between them has no key the box accepts, so it
is never sent a token to pass on.

The box accepts four connections at once and one exchange at a time, each within
ten seconds. `pair` takes the orchestrator's decision as a closure and says
"accepted" only after it returns. The closure is dropped at the deadline, so a
durable write must be able to finish on its own.

## Afterwards

Each side pins the other's certificate. A lost "accepted" is safe: the box
offers the same token again to the same orchestrator. A dropped connection
resumes with fresh TLS and those pins. After two idle hours the box refuses both a
resume and another pairing. A box that restarts makes a new certificate, so it
needs a new stick. A restart of the orchestrator's machine ends every setup, so it
needs one then too; restarting only Cairn does not.

The idle limit and the ten minutes for an approval are measured by the time since
boot, which counts sleep. A box that cannot read it accepts neither.

Whoever copies a stick before it is used can appear as the new box. It cannot
join or erase anything without a signed approval. A stolen listener key could
pose as the orchestrator to a waiting box, but could not approve anything, because
the stick fixes the approval keys. That key also protects every executor. Nothing here says which physical machine a box is, and a boot label is
a discovery hint, not identity.

The approval keys arrive once per pairing, on whichever connection from the
pinned orchestrator first supplies them. The box checks them, with the
installation id and setup id, against its stick. A missing, extra, different or
repeated key is refused, and the order does not matter. A refused set fixes
nothing. Once a set is accepted, later keys are refused.

`approval_keys_digest` is a SHA-256 over length-prefixed values: a domain string,
the installation id, then each key's encoding in sorted order. A key's encoding is
its kind, its id and its complete public keys.

An approval challenge belongs to one connection, so reconnecting requires a new
approval, with the two exceptions below. Once a newer connection is accepted, an
older one can no longer be used to approve anything.

## Resuming after an approval

`Sequence` is the order of messages, and both ends run it. After a reconnection
the box chooses where it starts from its own record,
`ApprovalSession::resumed_sequence`:

| The box has | It starts by |
|---|---|
| Verified no approval | Accepting only `Details` |
| Verified a join approval | Accepting a ticket, or `Details` for a new approval |
| Received its erase permit | Sending `InstallComplete` when the install is done, then accepting a ticket |

A box therefore takes a ticket only for an approval it verified. It sends
`JoinAccepted` once it has verified a join approval, and is sent no ticket
before that. It repeats `InstallComplete`, because it cannot know whether the
first one arrived.

## Approval and erase

The install challenge is issued only for an already verified, completely
staged OCI image. Staging needs enough memory for the exact platform
manifest and the sum of its distinct compressed config and layer blobs.
The installer passes available memory after reserving its own runtime and
staging overhead. A missing, corrupt or oversized image is refused
before requesting approval. See [release signing](../../../docs/releases.md#cairnos-signing-and-verification)
for the signed manifest and the sequence policy.

The box uses the selected installation's approval keys captured once on
the initial paired channel. The local form signs the canonical act. The
remote form signs the enrollment envelope around the same act and its
exact text. The box can verify that signature but cannot establish
whether the remote enrollment is still active; the orchestrator checks
that. A hybrid Mac key always requires both signatures. A join approval
cannot yield an erase permit.

After checking the install signature, the box waits through the
cancellable countdown, requests live proceed on the paired channel, and
re-reads every approved descriptor from an exclusive disk handle. Only
that operation returns the one-use permit. The installer adapter supplies
real exclusive opens and reads the local inventory without modifying it;
the permit keeps those same handles and the verified image through the
write. It never reopens a disk by path. Each handle comes with the use that
was signed for it, system disk first, and is compared with its own signed
entry. The order the disks were sent in is not signed and is not used.

The box says it is ready only while the approval has at least a minute left, so it
cannot run out while the orchestrator answers. Until the box has its permit or
gives up, it refuses a new connection as busy, because proceed may already be
recorded for this one.

A box that said it was ready and got no permit reports `NothingErased`. It does so
on the same connection if a disk changed after proceed, and otherwise first thing
on its next one. It cannot know whether proceed was recorded, so it reports either
way, on every connection until it asks for a new approval.
`ApprovalSession::unerased_report` gives the message when one is due. Both ends
then start again from `Details`, and the install needs a new approval.

## Stick removal after an approval

The setup closes if the box reports stick removal after an approval, until
proceed for an install or the ticket for a join.

Nothing may follow that report until the box has accepted a join. After that the
box cannot know whether its ticket was already recorded, and a machine it replaces
may be gone. The orchestrator decides: it closes the setup if there is no ticket,
and otherwise delivers it, so the box must still accept a ticket.

| The stick goes | The box |
|---|---|
| During the countdown | Cancels, then reports it on the same connection |
| Between its ready signal and the answer | Drops the connection and erases nothing, because the orchestrator may have recorded proceed. On its next connection it reports `NothingErased`, then the removal |
| After proceed | Carries on with the one permit it was given |

That later report closes the setup, whether or not proceed was recorded.

`authorize_erase` returns `Cancelled` when the connection can still carry the
report and `Unanswered` when it cannot; after `Unanswered` every read, write and
flush on that connection fails. `await_erase_ready` gives the orchestrator either
the ready signal or the report.

A ticket is not tied to the box's key, because the installed system starts with a
new one. The setup id, image digest, disk serial and role that a joining machine
reports catch a mistake, not a stolen ticket. What protects a ticket is that it is
sent only on the pinned connection, works once and expires after an hour.

[Box setup host](../cairn-box-setup-host/README.md) is the orchestrator's side
and says what enabling box setup takes. The label words are described in
[vendor](vendor/README.md).
