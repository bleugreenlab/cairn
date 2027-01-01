# Cairnos box setup

The installer and orchestrator use this library over a byte stream. A new box
pairs only with a setup stick, which carries a setup id, a random 32-byte token
and the orchestrator's certificate pins.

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
resumes with fresh TLS and those pins, for up to two idle hours. A box that
restarts makes a new certificate, so it needs a new stick.

Whoever copies a stick before it is used can appear as the new box. It cannot
join or erase anything without a signed approval. A stolen listener key could
pose as the orchestrator to a waiting box; that key also protects every
executor. Nothing here says which physical machine a box is, and a boot label is
a discovery hint, not identity.

The approval keys arrive once per pairing, on whichever connection from the
pinned orchestrator first supplies them. Later keys are refused. An approval
challenge belongs to one connection, so reconnecting requires a new approval,
with the two exceptions below.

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
write. It never reopens a disk by path.

## Stick removal after an approval

The setup closes if the box reports stick removal after an approval, until
proceed for an install or the ticket for a join. Nothing may follow that report.

| The stick goes | The box |
|---|---|
| During the countdown | Cancels, then reports it on the same connection |
| Between its ready signal and the answer | Drops the connection and erases nothing, because the orchestrator may have recorded proceed. It reports the removal first thing on its next connection |
| After proceed | Carries on with the one permit it was given |

That later report closes the setup if proceed was not recorded. The approval is
already void by then, because reconnecting requires a new one. If proceed was
recorded, the orchestrator refuses the report and the setup closes at the idle
limit.

`authorize_erase` returns `Cancelled` when the connection can still carry the
report and `Unanswered` when it cannot; after `Unanswered` every read and write
on that connection fails. `await_erase_ready` gives the orchestrator either the
ready signal or the report.

[Box setup host](../cairn-box-setup-host/README.md) is the orchestrator's side
and says what enabling box setup takes. The label words are described in
[vendor](vendor/README.md).
