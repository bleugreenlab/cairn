# Box setup app

The desktop's side of setting up a new cairnos box: finding it on the network,
writing its setup stick or image, relaying to it and preparing its approval. The
exchange itself and the formats both sides read are in
[`cairn-box-setup`](../cairn-box-setup/README.md). This crate has no Tauri
dependency; `src-tauri/src/commands/new_box.rs` is its only user.

## Availability

`AVAILABLE` in `cairn-box-setup/src/contract.rs` is false. The native command
checks it before anything else, no background work starts, and the screens don't
render. `BOX_SETUP_AVAILABLE` in `src/lib/tauri/boxSetup.ts` must equal it, and a
test fails if it is true while any `box_setup_*` command is still withheld. What
turning it on takes is in
[`cairn-box-setup-host`](../cairn-box-setup-host/README.md).

## Finding a box

Anyone on the network can send an announcement, so each one is a hint. The list
keeps 256 boxes, shows five and gives at most one notice in ten minutes. When it
is full, a box made from the operator's own stick replaces the newest stranger.

Listening starts only after the operator asks for it, because macOS shows its
Local Network prompt at that moment. macOS reports a refused permission only as
"no route to host", returned at once. A missing machine gives the same error more
slowly, so the message says that macOS may be the cause.

`BoxAddress` can be made only by `BoxAddress::check`, which refuses this machine,
enrolled executors, addresses that can't be one machine, and every port but
`SETUP_PORT`. `relay` takes a `BoxAddress` and nothing else. The orchestrator
sends the executor addresses, because the desktop doesn't know them.

## Writing a stick or image

1. The installer's signatures are checked, and those same bytes are kept in
   memory for writing.
2. The seed is written into a copy of the `CAIRN-SEED` partition. That copy lies
   over the verified bytes, which never change.
3. Everything is written, then read back and compared, and the seed is read with
   the reader the box uses.

A finished stick no longer matches the installer's signature as a whole. Joining
an installed box needs no installer, so that media is the same partition alone on
a small disk.

`authopen`, part of macOS, asks for the password and passes back one open disk.
Cairn has no helper running as root, and the tool is told only the disk's path.
Only removable USB drives are offered. The drive is checked before the prompt and
again after it, by the id the kernel gives each plugging-in, because a prompt can
stay open long enough to swap the stick. The stick is then ejected, since macOS
would mount it where any app could read the token.

An image file is private before its first byte and takes its name only once it
has been checked. If writing fails or is cancelled, the token is cancelled too.

## Erasing a finished stick

A drive's label shows that it is a setup stick, not whose it is or whether its
token still works. Reading more takes the macOS password prompt, so
`erase_finished` runs after it: it reads the seed, asks the orchestrator about the
setup the seed names, and erases only if that setup has joined or closed. A stick
from another installation, or one that can't be looked up, is left alone. Making a
new setup stick on that drive still replaces it.

## Reconnecting

`connect` pairs a setup that is waiting and resumes any other. A paired setup
outlives a dropped connection and a restart of Cairn, so the screens offer to
reconnect from pairing until the box joins. They don't during the countdown,
because a new connection takes back an approval the box hasn't acted on. A restart
of the orchestrator's machine ends every setup, and then only a new stick helps.

## Approving

`SetupStatus::draft_act` builds the act for the screen, and the orchestrator must
build the act it signs with the same function. The command receives the text the
operator was shown and refuses if the act drafted now reads differently. An
approval needs a signature from a Mac key or security key; Touch ID alone is never
enough.
