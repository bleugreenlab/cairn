# Cairnos box setup

The installer and orchestrator use the same pairing library over a byte
stream. The first contact requires TLS 1.3 with X25519MLKEM768 and possession
of both leaf certificate keys. Until the console-code exchange confirms
both parties, certificates are not identities. Stick mode additionally
checks the orchestrator certificate against the stick's pins. On a
successful exchange, peer certificate hashes become the resume pins;
resumption uses fresh TLS with those pins, expires after two idle hours,
and does not require entering the code again. An approval challenge
belongs to the original connection; reconnecting requires a new approval.
A boot label is a discovery
hint, not identity.

The approval keys arrive once per pairing, on whichever connection from the
pinned orchestrator first supplies them, so a connection lost just after
pairing can be resumed. Later keys are refused. If the box's final proof is
lost, the box has paired but the orchestrator holds no pin. `pair` returns
`Unconfirmed`, which a wrong code or token also produces. Calling `pair`
again with the same orchestrator certificate returns `AlreadyPaired` when
the box did pair, without spending an attempt. The answer only selects a
message and authenticates nothing. Restarting the box is the only way out
of that state, and of a pairing left idle for two hours: a restart makes a
new certificate and code, or reads the stick again. The console must offer
the restart while it waits for approval keys.

The box counts an attempt just before writing message B, even if the
connection closes without a proof. Six ASCII digits give 1 in 1,000,000
per blind online guess. A box allows three guesses per code and five
guessed codes per boot or explicit local console rearm. A code expires in
ten minutes, and one that expires without a guess does not count. An
orchestrator setup allows three attempts, each counted just before sending
its proof, the first message a false box can test a guess against. A busy
or refused connection spends none.
The union bound for one boot epoch and one setup is at most 18 in
1,000,000 (about 1 in 55,556). A rearm or a new setup is a new budget.
Stick mode allows at most three attempts at each endpoint per token or
setup; each blind guess is bounded by 1 in 2^256. The pin is a separate
requirement. These bounds do not apply after disclosure of a code or
token, and say nothing about whether a paired device is the intended
physical machine.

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

[Vendor provenance and review scope](vendor/README.md). The shipped app
has no dispatcher for this library. Enabling it requires a separate code
change after independent review.
