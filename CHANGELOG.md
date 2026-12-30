# Changelog

## [0.2.2] - 2026-12-30

Under the npm tag `latest`. It works with jsflow-sdk 1.1 and later, as 0.2.1 did.

- **A page that wakes up is up to date at once.** A laptop or phone that had slept, and was linked again within 2 seconds,
  showed the document as it was before for up to 18 seconds: its room does not report so short a gap, so the provider did
  not ask for what it had missed. It now asks as soon as the room is connected again.
- **A last change that got lost is made up for sooner.** A peer that learns from another's regular check that it lacks
  something asks for it at once, not at its own next check.
- **The cursor of a page that is hidden, or gone, stays away.** On desktop Safari a hidden page lost its cursor at the others
  after `leaveHoldMs`, but its next renewal (every 15 seconds) brought it back for about 30 seconds more. After a crash or
  a closed tab, a cursor message that was still on its way could do the same. A cursor is now shown only while its peer is
  in the room, and for `leaveHoldMs` after a loss. One that arrives before its peer is shown with the peer, up to half a
  second later than before. It is the version of whoever sees the cursor that counts, so update every page.
- A provider in a room that stays open for days no longer keeps a small note of every visitor who has left.
- **A limit on nested values: 200 levels.** Yjs decodes arrays and objects inside one another by recursion, so from some
  thousand levels on one browser took an update that another one dropped. An update with a deeper value is now refused by
  every peer alike, before any of it is stored (README, Limits).
  **If a document already holds a deeper value,** put there with an earlier version, somebody who joins now gets none of
  the document until that value is removed. They are not `synced` meanwhile, so an app does not take the document for an
  empty one and put its template into it.
- **New: `provider.on('refused', ({ peer, reason }) => …)`** says why, once: `reason` is `'too_deep'`. Also when a peer
  that is `synced` refuses a later change. The console names it once for each peer.

## [0.2.1] - 2026-12-22

Under the npm tag `latest`. It works with jsflow-sdk 1.1 and later, as 0.2.0 did.

- `synced` no longer turns true on an empty document because the peer it asked was itself still syncing (two people
  opening a document at about the same time). Such a peer now says so, and the provider goes on to the next one, or
  waits for it. An app that puts a template into an empty document on `synced` could add it to the real one.
- The cost: people who open a new, empty document together are `synced` `syncTimeoutMs` (3 s by default) after
  they first reach one another, 4 to 5 s after joining in a test with five browsers. A person alone always waited
  `syncTimeoutMs`; people together, until now, one round trip.
- The fix works fully between peers that both run this version. An earlier version, asked while it syncs, still answers
  as before.
- On the wire: a peer that is still syncing answers a sync step 1 with an update (what it has, if anything) and then an
  empty update (`0x13 00 00`), both sent reliably, instead of a step 2. The empty one means "I am syncing too, ask
  someone else". Message kinds and formats are unchanged, and earlier versions just apply both.

## [0.2.0] - 2026-11-27

Under the npm tag `latest` (`npm install y-jsflow`). The code is 0.2.0-rc.2's, and the changes are those listed for
rc.1 and rc.2 below: with jsflow-sdk 1.2.0 or later, a peer that left the room (its `leave()`, a closed tab) loses its
cursor at once, and a lost peer's cursor goes `leaveHoldMs` after the loss rather than after the SDK reports it. With
jsflow-sdk 1.1 it works as 0.1.2 did.

## [0.2.0-rc.2] - 2026-11-27

The second release candidate for 0.2.0, for jsflow-sdk 1.2.0-rc.2 (npm `next`). Earlier SDKs work as with 0.2.0-rc.1.

- With jsflow-sdk 1.2.0-rc.2 or later, `leaveHoldMs` counts from the loss: a lost peer's cursor is removed
  `leaveHoldMs` after it went out of reach, not `leaveHoldMs` after the SDK reports it (which comes after the SDK's
  own hold, `holdMs`, 2 s by default). The SDK's `'peer'` down says how long that was (`unreachableMs`); the provider
  waits the rest, or nothing once it has passed. A browser whose last window closed (a loss, not a leave) has its
  cursor removed when it was with jsflow-sdk 1.1, no longer 2 s later. Earlier SDKs give no such field: counted
  from the report, as before.
- The README and types say so.

## [0.2.0-rc.1] - 2026-11-26

The release candidate for 0.2.0, for jsflow-sdk 1.2.0-rc.1 (npm `next`). Earlier SDKs work as with 0.1.2.


- A peer that left the room (its `leave()`, or a tab closed), as jsflow-sdk 1.2 reports it (`'peer'` down with
  `{ why: 'left' }`), has its cursor and state removed at once rather than after `leaveHoldMs`. This also ends a hold
  already running for it. Every other down is held as before. With jsflow-sdk 1.1 nothing changes: it gives no
  reason.
- The README and types say so (`leaveHoldMs`, `destroy()`, Awareness).

## [0.1.2] - 2026-11-23

- A phone page hidden for a few seconds (BYE on hide, the room `away`) is seen again at once when it is shown. The
  others drop its cursor after `leaveHoldMs`. But a page hidden for less than the mesh's 20 s dead window keeps its
  links, so its own room reports no peer going down or coming up, and 0.1.1's resend on a peer coming up never ran.
  The cursor came back at its next change or at y-protocols' 15 s renewal: 11.6 s in a published example.
  On `connected` after `away`, the provider now sends its state to every peer again.

## [0.1.1] - 2026-11-23

- A peer back after its `leaveHoldMs` ran out (a phone page hidden longer than that, a dropped link) is seen again
  at once. Its awareness clock is forgotten with its entries: y-protocols keeps a removed client's clock and takes
  only a higher one, so its resent state was ignored until its next change, up to 15 s on an idle page.
- A page back as a new peer within `leaveHoldMs` (offline and back, the same `Awareness`) keeps its cursor: the old
  peer's hold running out no longer removes it.
- The README: to reconnect, give the new provider the same `Awareness`.

## [0.1.0] - 2026-11-22

The first release.

- `JsflowProvider(room, doc, options)` syncs a `Y.Doc` and a y-protocols `Awareness` over a joined jsflow room
  (jsflow-sdk 1.0 or later; `path()` from 1.1 is used when present), on one app channel (default 13).
- Small edits are broadcast; larger ones go reliably to each peer, in parts above 64 KB.
- A joiner asks one peer for the document, direct before relay before mesh, and the next after `syncTimeoutMs`.
  State vectors go both ways when two peers meet.
- Repair: an update with a missing predecessor asks its sender at once; a periodic exchange with one random peer
  (`resyncMs`).
- Each peer sends only its own awareness state; an unreachable peer's is removed after `leaveHoldMs`, and
  `destroy()` removes your own at once.
- `yjs` and `y-protocols` are peer dependencies; no dependencies of its own.
- A large document arrives in parts, and the wait for an answer restarts with each part; a peer that answers and
  then becomes unreachable is asked again, and one unreachable for a moment keeps what it was sending and receiving
  for `leaveHoldMs`. Measured with 2 peers in Chrome: 5 MB in about 2 s over a direct connection, 13 s through a
  relay, 10 MB in 27 s through a relay. Large documents through a relay need jsflow-sdk 1.1.1 or later.
