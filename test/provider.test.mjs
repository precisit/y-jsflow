// y-jsflow against the in-process hub (test/hub.mjs), on a clock of its own (test/clock.mjs): convergence under loss, late
// joiners, reload, leave, large updates.
import { sleep } from './clock.mjs';
import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as Y from 'yjs';
import { Awareness, encodeAwarenessUpdate } from 'y-protocols/awareness';
import { JsflowProvider } from '../src/index.js';
import { Hub } from './hub.mjs';

const FAST = { resyncMs: 300, leaveHoldMs: 150, syncTimeoutMs: 120 };
async function until(cond, ms = 5000, what = 'condition') {
  const end = Date.now() + ms;
  while (!cond()) { if (Date.now() > end) throw new Error(`timed out waiting for ${what}`); await sleep(10); }
}
// the content (doc.toJSON() lists only the types a doc has opened, so each is opened by name) and the state vector
const content = (d) => JSON.stringify([d.getText('t').toString(), Object.entries(d.getMap('m').toJSON()).sort(([a], [b]) => (a < b ? -1 : 1))]);  // map keys come in any order
const same = (docs) => docs.every((d) => content(d) === content(docs[0])
  && Buffer.from(Y.encodeStateVector(d)).equals(Buffer.from(Y.encodeStateVector(docs[0]))));

function peer(hub, opts = {}, doc = new Y.Doc()) {
  const room = hub.join();
  const p = track(new JsflowProvider(room, doc, { ...FAST, ...opts }));
  return { room, doc, p, text: doc.getText('t'), map: doc.getMap('m') };
}
const done = (...ps) => { for (const x of ps) { x.p.destroy(); x.doc.destroy(); } };
// every provider a test makes is destroyed after it, passed or failed: a failed assertion used to leave providers'
// timers running, so the test process never ended (a hang instead of a failure). destroy() is idempotent.
const live = new Set();
const track = (p) => (live.add(p), p);   // a provider, or an Awareness a test made
afterEach(() => { for (const p of live) p.destroy(); live.clear(); });

// what a room sent, by kind (byte 0; a part counts as its inner kind)
function spy(room) {
  const sent = [];
  const rel = room.sendReliable.bind(room), bc = room.broadcast.bind(room);
  room.sendReliable = (to, d, o) => { sent.push({ to, kind: d[0] === 0x15 ? d[1] : d[0], reliable: true }); return rel(to, d, o); };
  room.broadcast = (d, o) => { sent.push({ to: null, kind: d[0], reliable: false }); return bc(d, o); };
  return sent;
}

test('three peers editing at once converge under 5 % datagram loss, duplicates and reordering', async () => {
  const hub = new Hub({ loss: 0.05, dup: 0.05, delayMs: [0, 25], seed: 7 });
  const a = peer(hub), b = peer(hub), c = peer(hub);
  await until(() => a.p.synced && b.p.synced && c.p.synced, 3000, 'synced');
  for (let i = 0; i < 300; i++) {
    const x = [a, b, c][i % 3];
    if (i % 7 === 6 && x.text.length > 3) x.text.delete(i % x.text.length, 2);
    else x.text.insert(i % (x.text.length + 1), String.fromCharCode(97 + (i % 26)));
    if (i % 5 === 0) x.map.set(`k${i % 11}`, i);
    if (i % 20 === 0) await sleep(5);
  }
  await until(() => same([a.doc, b.doc, c.doc]), 8000, 'convergence');
  assert.ok(a.text.length > 0);
  done(a, b, c);
});

test('a late joiner asks one peer for the document and downloads it once, gets all of it, and reports synced once', async () => {
  const hub = new Hub({ delayMs: [1, 5] });
  const a = peer(hub), b = peer(hub), c = peer(hub);
  await until(() => a.p.synced && b.p.synced && c.p.synced, 3000, 'synced');
  for (let i = 0; i < 200; i++) [a, b, c][i % 3].text.insert(0, `${i},`);
  await until(() => same([a.doc, b.doc, c.doc]), 3000, 'first three');
  const room = hub.join(), sent = spy(room), doc = new Y.Doc(), step2 = new Map();   // peer -> step 2 bytes received
  let syncedEvents = 0, askedBeforeSynced = null;   // whom it had asked when the first answer came (this listener runs before the provider's)
  room.on('message', (from, d) => {
    if (d[0] !== 0x12 && !(d[0] === 0x15 && d[1] === 0x12)) return;
    askedBeforeSynced ??= new Set(sent.filter((s) => s.kind === 0x11).map((s) => s.to));
    step2.set(from, (step2.get(from) ?? 0) + d.length);
  });
  // syncTimeoutMs out of reach: no timer races the answer, so the outcome does not depend on how busy the machine is.
  // With FAST's 120 ms of wall clock the asked peer's answer came too late now and then on a busy machine (seen
  // twice: "expected 1"), and the joiner rightly asked the next peer too; forcing the
  // wait to 1 ms reproduces it every time ("asked 1,2,3"). Asking the next after the wait has tests of its own below.
  const d = { room, doc, p: track(new JsflowProvider(room, doc, { ...FAST, resyncMs: 60000, syncTimeoutMs: 60000 })) };
  d.p.on('synced', () => syncedEvents++);
  await until(() => d.p.synced, 3000, 'late joiner synced');
  await until(() => same([a.doc, b.doc, c.doc, doc]), 3000, 'late joiner has everything');
  assert.equal(askedBeforeSynced.size, 1, `asked ${[...askedBeforeSynced]}`);
  await sleep(100);
  assert.equal(syncedEvents, 1);
  // after synced it sends its state vector to the peers that sent theirs (the exchange both ways): they answer with
  // what it still lacks, here nothing, so the document came once
  const size = Y.encodeStateAsUpdate(a.doc).length, big = [...step2.values()].filter((n) => n > size / 2);
  assert.equal(big.length, 1, `step 2 bytes by peer: ${JSON.stringify([...step2])}, document ${size}`);
  done(a, b, c, d);
});

test('a reload: the page comes back with a new id and its saved state; its offline edits reach the others, its old cursor goes', async () => {
  const hub = new Hub({ delayMs: [1, 5] });
  const a = peer(hub), b = peer(hub), c = peer(hub);
  c.p.awareness.setLocalStateField('user', { name: 'C' });
  await until(() => a.p.synced && b.p.synced && c.p.synced, 3000, 'synced');
  a.text.insert(0, 'hello ');
  await until(() => same([a.doc, b.doc, c.doc]), 3000, 'shared');
  await until(() => a.p.awareness.states.get(c.doc.clientID)?.user?.name === 'C', 3000, 'C\'s cursor at A');
  // the reload: saved state (as y-indexeddb would keep it), an edit made while the page was gone, a new id
  const saved = Y.encodeStateAsUpdate(c.doc), oldClient = c.doc.clientID;
  c.room.drop(); c.p.destroy(); c.doc.destroy();
  const doc = new Y.Doc(); Y.applyUpdate(doc, saved); doc.getText('t').insert(0, 'offline ');
  const c2 = peer(hub, {}, doc);
  await until(() => same([a.doc, b.doc, c2.doc]), 3000, 'offline edit everywhere');
  assert.ok(a.text.toString().includes('offline '));
  await until(() => !a.p.awareness.states.has(oldClient) && !b.p.awareness.states.has(oldClient), 3000, 'old cursor removed');
  done(a, b, c2);
});

test('a leave: destroy() removes my cursor at the others at once, well before the leave hold', async () => {
  const hub = new Hub({ delayMs: [1, 5] });
  const a = peer(hub, { leaveHoldMs: 10000 }), b = peer(hub, { leaveHoldMs: 10000 });
  b.p.awareness.setLocalStateField('user', { name: 'B' });
  await until(() => a.p.awareness.states.get(b.doc.clientID)?.user?.name === 'B', 3000, 'B\'s cursor at A');
  const t0 = Date.now();
  b.p.destroy(); b.room.leave();
  await until(() => !a.p.awareness.states.has(b.doc.clientID), 3000, 'B\'s cursor removed');
  assert.ok(Date.now() - t0 < 1000);
  b.doc.destroy(); done(a);
});

test('jsflow-sdk 1.2: a peer down with why \'left\' (a closed tab, told by the service) drops its cursor at once; \'lost\' is held', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub, { leaveHoldMs: 10000 }), b = peer(hub), c = peer(hub);
  b.p.awareness.setLocalStateField('user', { name: 'B' }); c.p.awareness.setLocalStateField('user', { name: 'C' });
  await until(() => a.p.awareness.states.get(b.doc.clientID)?.user?.name === 'B' && a.p.awareness.states.get(c.doc.clientID)?.user?.name === 'C', 3000, 'cursors at A');
  const t0 = Date.now();
  a.room._emit('peer', b.room.id, false, { why: 'left' });
  a.room._emit('peer', c.room.id, false, { why: 'lost' });
  await until(() => !a.p.awareness.states.has(b.doc.clientID), 1000, 'B removed at once');
  assert.ok(Date.now() - t0 < 500);
  assert.equal(a.p.awareness.states.get(c.doc.clientID)?.user?.name, 'C', 'a lost peer is held');
  // a 'left' that comes while a hold is already running ends it at once too
  a.room._emit('peer', c.room.id, false, { why: 'left' });
  await until(() => !a.p.awareness.states.has(c.doc.clientID), 1000, 'C removed');
  done(a, b, c);
});

test('jsflow-sdk 1.2: the hold counts from the loss (leaveHoldMs minus info.unreachableMs), never below 0; without the field (1.1) from the event', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub, { leaveHoldMs: 1000 }), b = peer(hub), c = peer(hub), d = peer(hub);
  for (const [x, n] of [[b, 'B'], [c, 'C'], [d, 'D']]) x.p.awareness.setLocalStateField('user', { name: n });
  const at = (x) => a.p.awareness.states.has(x.doc.clientID);
  await until(() => at(b) && at(c) && at(d), 3000, 'cursors at A');
  const t0 = Date.now();
  a.room._emit('peer', b.room.id, false, { why: 'lost', unreachableMs: 700 });    // 300 ms left of A's 1000
  a.room._emit('peer', c.room.id, false, { why: 'lost', unreachableMs: 2000 });   // past it: at once
  a.room._emit('peer', d.room.id, false, undefined);                              // jsflow-sdk 1.1: no info
  await until(() => !at(c), 200, 'C at once');
  await until(() => !at(b), 1000, 'B after about 300 ms');
  const tb = Date.now() - t0;
  assert.ok(tb >= 250 && tb < 700, `B after ${tb} ms`);
  assert.ok(at(d), 'D held the full leaveHoldMs');
  await until(() => !at(d), 2000, 'D after 1000 ms');
  assert.ok(Date.now() - t0 >= 950);
  done(a, b, c, d);
});

test('a cursor survives a short absence (a hidden page that comes back) and goes after a long one', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub, { leaveHoldMs: 300 }), b = peer(hub);
  b.p.awareness.setLocalStateField('user', { name: 'B' });
  await until(() => a.p.awareness.states.get(b.doc.clientID)?.user?.name === 'B', 3000, 'B\'s cursor at A');
  a.room._emit('peer', b.room.id, false); await sleep(100); a.room._emit('peer', b.room.id, true);
  await sleep(400);
  assert.equal(a.p.awareness.states.get(b.doc.clientID)?.user?.name, 'B', 'kept across a 100 ms absence');
  a.room._emit('peer', b.room.id, false);
  await until(() => !a.p.awareness.states.has(b.doc.clientID), 2000, 'removed after the hold');
  done(a, b);
});

// y-protocols keeps a client's clock after its state is removed and takes only a higher one. The
// hold removed the entries but kept the clock, so a peer back after leaveHoldMs resent its state at that clock and
// was ignored until its next change (an idle page renews every 15 s).
test('a peer back after its hold ran out (a dropped link, a long-hidden phone) is seen again at once', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub, { leaveHoldMs: 200 }), b = peer(hub, { leaveHoldMs: 200 });
  b.p.awareness.setLocalStateField('user', { name: 'B' });
  await until(() => a.p.awareness.states.get(b.doc.clientID)?.user?.name === 'B', 3000, 'B\'s cursor at A');
  a.room._emit('peer', b.room.id, false); b.room._emit('peer', a.room.id, false);
  await until(() => !a.p.awareness.states.has(b.doc.clientID), 2000, 'removed after the hold');
  a.room._emit('peer', b.room.id, true); b.room._emit('peer', a.room.id, true);   // B resends its state, unchanged
  await until(() => a.p.awareness.states.get(b.doc.clientID)?.user?.name === 'B', 1000, 'B\'s cursor at A again');
  done(a, b);
});

// A phone page hidden for a few seconds says BYE (its room: 'away'); the others drop
// its cursor after leaveHoldMs. It keeps its links (under the mesh's 20 s dead window), so its own room reports no
// peer down or up when it is shown, only 'connected' again. Nothing sent its state again before 0.1.2.
test('a page back from away (BYE on hide, links kept: no peer events at it) is seen again at once', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub, { leaveHoldMs: 200 }), b = peer(hub, { leaveHoldMs: 200 });
  b.p.awareness.setLocalStateField('user', { name: 'B' });
  await until(() => a.p.awareness.states.get(b.doc.clientID)?.user?.name === 'B', 3000, 'B\'s cursor at A');
  b.room._emit('state', 'away'); a.room._emit('peer', b.room.id, false);          // B's BYE: down at A only
  await until(() => !a.p.awareness.states.has(b.doc.clientID), 2000, 'removed at A after the hold');
  a.room._emit('peer', b.room.id, true); b.room._emit('state', 'connected');      // shown: up at A, connected at B
  await until(() => a.p.awareness.states.get(b.doc.clientID)?.user?.name === 'B', 1000, 'B\'s cursor at A again');
  done(a, b);
});

// The SDK hands over a broadcast whenever it arrives, also from a peer it has told as gone: one that was on its way (the
// service's 'left' can overtake it), or the renewal every 15 s of a hidden page, whose room is 'away' but whose timers run
// (desktop Safari). Such a presence ended the hold, or came after it, and nothing removed it for 30 s and more.
// b's presence as it is now, or with a new name: → a function that lets it arrive at a, from b's peer
const presence = (a, b, name) => {
  if (name) b.p.awareness.setLocalStateField('user', { name });
  const body = encodeAwarenessUpdate(b.p.awareness, [b.doc.clientID]), m = new Uint8Array(body.length + 1), id = b.room.id;
  m[0] = 0x14; m.set(body, 1);
  return () => a.room._emit('message', id, m, { channel: 13, broadcast: true, reliable: false });
};
const nameAt = (a, b) => a.p.awareness.states.get(b.doc.clientID)?.user?.name;
async function goneAtA(why) {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub, { leaveHoldMs: 300 }), b = peer(hub);
  b.p.awareness.setLocalStateField('user', { name: 'B' });
  await until(() => nameAt(a, b) === 'B', 3000, 'B\'s cursor at A');
  b.room.broadcast = () => {};                                    // from here on the test says what arrives at A, and when
  a.room._emit('peer', b.room.id, false, { why });
  return { hub, a, b };
}

test('a presence that arrives after its peer was told as gone does not keep the cursor: it goes with the hold', async () => {
  const { a, b } = await goneAtA('lost');
  await sleep(100); presence(a, b, 'B2')();
  assert.equal(nameAt(a, b), 'B2', 'taken while the peer is held');
  await sleep(150); assert.equal(nameAt(a, b), 'B2', 'held');
  await sleep(100); assert.equal(nameAt(a, b), undefined, 'gone 300 ms after the loss, not after the message');
  done(a, b);
});

for (const why of ['left', 'lost']) test(`a presence from a peer that is gone ('${why}', its hold over) is not shown, and is shown at once when the peer is up again`, async () => {
  const { a, b } = await goneAtA(why);
  await sleep(350); assert.equal(nameAt(a, b), undefined, 'gone');
  let changes = 0; a.p.awareness.on('change', () => changes++);
  for (let i = 0; i < 3; i++) { presence(a, b, `B${i}`)(); await sleep(100); }
  assert.equal(changes, 0, 'nothing shown, not for a moment');
  a.room._emit('peer', b.room.id, true, {});                      // back under the same id; its presence came before its 'peer' event
  assert.equal(nameAt(a, b), 'B2', 'the last one, at once');
  await sleep(1000); assert.equal(nameAt(a, b), 'B2', 'and it stays');
  done(a, b);
});

test('a peer that is back while its hold runs, its presence before its \'peer\' event, keeps its cursor', async () => {
  const { a, b } = await goneAtA('lost');
  await sleep(200); presence(a, b, 'B2')();
  await sleep(50); a.room._emit('peer', b.room.id, true, {});
  await sleep(1000); assert.equal(nameAt(a, b), 'B2');
  done(a, b);
});

test('a reload: a late presence of the old peer does not touch the new one\'s cursor, with a new client id or the same', async () => {
  const { hub, a, b } = await goneAtA('lost'), aw = b.p.awareness, late = presence(a, b);
  const c = peer(hub); c.p.awareness.setLocalStateField('user', { name: 'C' });                       // a page that starts anew
  b.p._ownAwareness = false; b.p.destroy();                       // and one that goes on with its document and Awareness (README, `awareness`)
  const room = hub.join(), d = { room, doc: b.doc, p: track(new JsflowProvider(room, b.doc, { ...FAST, awareness: aw })) };
  aw.setLocalState({ user: { name: 'D' } });
  await until(() => nameAt(a, c) === 'C' && nameAt(a, d) === 'D', 3000, 'both cursors at A');
  late();                                                         // from the old peer, while it is held
  await sleep(400); assert.equal(nameAt(a, d), 'D', 'past the old peer\'s hold');
  late();                                                         // and after
  await sleep(400); assert.equal(nameAt(a, d), 'D'); assert.equal(nameAt(a, c), 'C');
  done(a, c, d); aw.destroy();
});

test('somebody who joins while a page is hidden does not see its cursor before it is up', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const b = peer(hub); hub.rooms.delete(b.room.id);               // hidden: out of the room, its timers run
  const a = peer(hub); hub.rooms.set(b.room.id, b.room);
  presence(a, b, 'B')(); assert.equal(nameAt(a, b), undefined);
  a.room._emit('peer', b.room.id, true, {}); assert.equal(nameAt(a, b), 'B');
  done(a, b);
});

// A room open for days, with many visitors: what the provider keeps of each goes when they do, late messages or not.
test('300 visitors come, say something and leave for good, their last presence late: the provider keeps next to nothing of them', async () => {
  const hub = new Hub(), a = peer(hub, { leaveHoldMs: 100, syncTimeoutMs: 20 }), send = (id, m, reliable = false) => a.room._emit('message', id, m, { channel: 13, broadcast: !reliable, reliable });
  await until(() => a.p.synced, 1000, 'synced');
  a.room.sendReliable = async () => true;                         // whatever A sends them is taken
  const framed = (kind, body) => Uint8Array.of(kind, ...body), ids = [];
  for (let id = 1000; id < 1300; id++) {
    const doc = new Y.Doc(), aw = track(new Awareness(doc)), updates = []; doc.on('update', (u) => updates.push(u)); ids.push(doc.clientID);
    aw.setLocalStateField('user', { name: `v${id}` });
    doc.getText('t').insert(0, 'x'); doc.getText('t').insert(1, 'y');
    a.room._emit('peer', id, true, {});
    send(id, framed(0x14, encodeAwarenessUpdate(aw, [doc.clientID])));
    send(id, framed(0x13, updates[1]));                           // the one before it was lost: A asks for it
    send(id, framed(0x11, Y.encodeStateVector(doc)), true);       // and it knows more than A
    a.room._emit('peer', id, false, { why: id % 2 ? 'left' : 'lost' });
    await sleep(110);
    send(id, framed(0x14, encodeAwarenessUpdate(aw, [doc.clientID])));
  }
  const kept = Object.entries(a.p).filter(([, v]) => v instanceof Map || v instanceof Set).map(([k, v]) => [k, v.size]).filter(([, n]) => n > 5);
  assert.deepEqual(kept, [['_early', 100]], 'the last 100 late ones, and nothing else');
  assert.deepEqual([...a.p.awareness.states.keys()], [a.doc.clientID], 'nobody is shown');
  a.room._emit('peer', 1299, true, {}); assert.ok(a.p.awareness.states.has(ids.at(-1)), 'the newest are the ones kept');
  done(a);
});

test('a newcomer in a full room, who hears everybody\'s presence before its own room reports any of them, sees them all', async () => {
  const hub = new Hub(), a = peer(hub), all = [];
  for (let id = 1000; id < 1063; id++) {                          // more than any plan's room holds
    const doc = new Y.Doc(), aw = track(new Awareness(doc)); all.push(doc.clientID); aw.setLocalStateField('user', { name: `p${id}` });
    a.room._emit('message', id, Uint8Array.of(0x14, ...encodeAwarenessUpdate(aw, [doc.clientID])), { channel: 13, broadcast: false, reliable: true });
  }
  for (let id = 1000; id < 1063; id++) a.room._emit('peer', id, true, {});
  assert.equal(all.filter((c) => a.p.awareness.states.has(c)).length, 63);
  done(a);
});

// A page that slept (a closed laptop, a locked phone) and is back within the SDK's own hold (2 s): what was sent meanwhile is lost, and its room reports
// no peer down or up, only 'joining' and 'connected'. The others saw it go and come, and send it their step 1. resyncMs is out of reach here.
function asleep(hub, ...xs) {
  const ids = new Set(xs.map((x) => x.room.id)), deliver = hub.deliver; hub.deliver = (from, to, ...m) => { if (!ids.has(to) && !ids.has(from)) deliver.call(hub, from, to, ...m); };
  const others = [...hub.rooms.values()].filter((r) => !ids.has(r.id)); for (const r of others) for (const id of ids) r._emit('peer', id, false);
  return () => { hub.deliver = deliver; for (const x of xs) { x.room._emit('state', 'joining'); x.room._emit('state', 'connected'); } for (const r of others) for (const id of ids) r._emit('peer', id, true); };
}
const SLOW = { resyncMs: 600000 };
for (const [what, act] of [['edits', (a) => a.text.insert(0, 'while you slept ')], ['only a deletion', (a) => a.text.delete(0, 4)], ['a large change', (a) => a.text.insert(0, 'x'.repeat(200000))]])
  test(`a page that slept and is back before its room reports anybody gone has what it missed at once: ${what}`, async () => {
    const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, SLOW), b = peer(hub, SLOW), c = peer(hub, SLOW);
    await until(() => a.p.synced && b.p.synced && c.p.synced, 3000, 'synced'); a.text.insert(0, 'hello world'); await until(() => same([a.doc, b.doc, c.doc]), 3000, 'shared'); await sleep(500);
    const wake = asleep(hub, b); act(a); await until(() => same([a.doc, c.doc]), 3000, 'those awake'); await sleep(20000); assert.ok(!same([a.doc, b.doc]), 'B missed it');
    wake(); await until(() => same([a.doc, b.doc, c.doc]), 1000, 'B has it'); done(a, b, c);
  });
test('a last update that one peer lost: the other one\'s regular step 1 shows it, and it is asked for at once', async () => {
  const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, { resyncMs: 2000 }), b = peer(hub, SLOW); await until(() => a.p.synced && b.p.synced, 3000, 'synced'); a.text.insert(0, 'hello'); await until(() => same([a.doc, b.doc]), 3000, 'shared'); await sleep(500);
  const deliver = hub.deliver; hub.deliver = (f, t, d, i) => { if (!i.broadcast) deliver.call(hub, f, t, d, i); }; a.text.insert(0, 'lost '); await sleep(100); hub.deliver = deliver; assert.ok(!same([a.doc, b.doc]), 'lost at B');
  await until(() => same([a.doc, b.doc]), 3000, 'made up for'); done(a, b);
});
test('two peers that each know something the other can never take do not ask each other without end', async () => {
  const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, { resyncMs: 5000 }), b = peer(hub, { resyncMs: 5000 }); await until(() => a.p.synced && b.p.synced, 3000, 'synced'); await sleep(500);
  const deliver = hub.deliver; let asked = 0; hub.deliver = (f, t, d, i) => { if (d[0] === 0x11) asked++; if (d[0] === 0x11 || d[0] === 0x14) deliver.call(hub, f, t, d, i); }; a.text.insert(0, 'a'); b.text.insert(0, 'b');
  await sleep(60000); assert.ok(asked <= 60, `${asked} questions in a minute`); done(a, b);
});

// From about 5,200 levels on (Node 26) Yjs ran out of stack as it decoded, so one peer took an update that the next one dropped
test('a value nested up to 200 levels arrives; a deeper one is refused whole, at every depth alike, and the others go on', async () => {
  const deep = (n) => { let v = 1; for (let i = 0; i < n; i++) v = i % 2 ? [v] : { b: v }; return v; }, warn = console.warn, warned = []; console.warn = (...x) => warned.push(x.join(' '));
  try {
    for (const [n, fine] of [[1, true], [199, true], [200, true], [201, false], [1000, false], [5000, false], [5600, false]]) {
      const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, SLOW), b = peer(hub, SLOW), c = peer(hub, SLOW); await until(() => a.p.synced && b.p.synced && c.p.synced, 3000, 'synced');
      warned.length = 0; b.doc.transact(() => { b.map.set('x', deep(n)); b.map.set('beside', 1); }); await sleep(500);
      assert.equal(a.map.has('x'), fine, `${n} levels`); assert.equal(a.map.has('beside'), fine, `${n}: the whole update or nothing`); assert.equal(warned.length > 0, !fine, `${n}: said on the console`);
      c.map.set('y', n); await until(() => a.map.get('y') === n, 1000, 'the others go on'); Y.applyUpdate(new Y.Doc(), Y.encodeStateAsUpdate(a.doc)); done(a, b, c);
    }
  } finally { console.warn = warn; }
});

// A document from before the limit. An app puts its template into an empty document on 'synced', and that reaches everybody
const nested = (n) => { let v = 1; for (let i = 0; i < n; i++) v = [v]; return v; };
const quietly = async (f) => { const warn = console.warn, warned = []; console.warn = (...x) => warned.push(x.join(' ')); try { await f(warned); } finally { console.warn = warn; } };
const heard = (x) => { const r = []; x.p.on('refused', (i) => r.push(i)); return r; }, OFTEN = { resyncMs: 2000, syncTimeoutMs: 500 };
const withDeep = () => { const d = new Y.Doc(); d.getText('t').insert(0, 'text'); d.getMap('m').set('x', nested(500)); return d; };
test('a newcomer whose every answer was refused is not synced, and hears why once; when the value is gone it has everything', () => quietly(async (warned) => {
  const hub = new Hub({ delayMs: [1, 5] }), first = withDeep(), copy = new Y.Doc(); Y.applyUpdate(copy, Y.encodeStateAsUpdate(first));
  const a = peer(hub, OFTEN, first), b = peer(hub, OFTEN, copy); await until(() => a.p.synced && b.p.synced, 5000, 'the two who have it'); await sleep(3000); warned.length = 0;
  const n = peer(hub, OFTEN), why = heard(n), asked = spy(n.room); await sleep(5000); assert.equal(n.p.synced, false); assert.equal(why.length, 1); assert.equal(why[0].reason, 'too_deep'); assert.ok([a.room.id, b.room.id].includes(why[0].peer));
  await sleep(60_000); assert.equal(n.p.synced, false, 'nor later'); assert.equal(why.length, 1, 'said once'); assert.ok(warned.length <= 2, `${warned.length} lines on the console`); const steps = asked.filter((x) => x.kind === 0x11).length; assert.ok(steps <= 20, `asked ${steps} times in a minute`);
  a.map.delete('x'); await until(() => n.p.synced, 2 * OFTEN.resyncMs, 'synced once the value is gone'); assert.ok(same([a.doc, b.doc, n.doc])); assert.equal(n.text.toString(), 'text'); done(a, b, n);
}));
// README, Limits: the way out. An editor's UndoManager keeps what it deleted, so that it can be undone, and that copy goes on sending it.
test('a deep value is out of the way once it is deleted with an origin the UndoManager does not track, or, deleted for undo, once that copy is loaded again', () => quietly(async () => {
  for (const [origin, inTheWay] of [['repair', false], [null, true]]) {
    const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, OFTEN, withDeep()), undo = new Y.UndoManager(a.map); await until(() => a.p.synced, 5000, 'the one who has it');
    const n = peer(hub, OFTEN); await sleep(1000); assert.equal(n.p.synced, false);
    a.doc.transact(() => a.map.delete('x'), origin); await sleep(8 * OFTEN.resyncMs); assert.equal(n.p.synced, !inTheWay, String(origin));
    if (inTheWay) { const saved = Y.encodeStateAsUpdate(a.doc), again = new Y.Doc(); a.room.leave(); Y.applyUpdate(again, saved); const b = peer(hub, OFTEN, again); await until(() => n.p.synced, 8 * OFTEN.resyncMs, 'synced by the loaded copy'); done(b); }
    assert.equal(n.text.toString(), 'text'); undo.destroy(); done(a, n);
  }
}));
test('five newcomers whom the only holder cannot serve do not ask one another without end: about once in resyncMs each', () => quietly(async () => {
  const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, OFTEN, withDeep()); await until(() => a.p.synced, 5000, 'the one who has it');
  const ns = Array.from({ length: 5 }, () => peer(hub, OFTEN)); await sleep(3000); const asked = ns.map((n) => spy(n.room));
  for (const gone of [false, true]) { if (gone) a.room.leave(); for (const x of asked) x.length = 0; await sleep(60_000); const most = Math.max(...asked.map((x) => x.filter((m) => m.kind === 0x11).length)); assert.ok(most <= 45, `${most} times in a minute, ${60_000 / OFTEN.resyncMs} intervals`); }
  assert.ok(ns.every((n) => !n.p.synced)); done(a, ...ns);
}));
test('one answer refused, another one taken: synced by that one, and nothing is said', () => quietly(async () => {
  const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, SLOW, withDeep()), good = new Y.Doc(); good.getText('t').insert(0, 'good'); const b = peer(hub, SLOW, good); await until(() => a.p.synced && b.p.synced, 8000, 'the two');
  const n = peer(hub, OFTEN), why = heard(n); await until(() => n.p.synced, 3000, 'synced'); assert.ok(n.text.toString().includes('good')); assert.equal(why.length, 0, 'before synced nobody was told'); done(a, b, n);
}));
test('a room where nobody answers is synced after the wait, as before; so is one whose answer an observer of the app fails on', () => quietly(async () => {
  const hub = new Hub({ delayMs: [1, 5] }); hub.join(); const n = peer(hub, OFTEN), why = heard(n); await until(() => n.p.synced, 3000, 'synced'); assert.equal(why.length, 0); done(n);
  const hub2 = new Hub({ delayMs: [1, 5] }), a = peer(hub2, OFTEN); await until(() => a.p.synced, 3000, 'a'); a.text.insert(0, 'text'); const doc = new Y.Doc(); doc.getText('t').observe(() => { throw new Error('a bug of the app'); });
  const m = peer(hub2, OFTEN, doc), said = heard(m); await until(() => m.p.synced, 5000, 'synced all the same'); assert.equal(m.text.toString(), 'text'); assert.equal(said.length, 0); done(a, m);
}));
test('a peer that is synced and refuses a later change hears of it once', () => quietly(async (warned) => {
  const hub = new Hub({ delayMs: [1, 5] }), a = peer(hub, OFTEN), b = peer(hub, OFTEN); await until(() => a.p.synced && b.p.synced, 5000, 'synced'); await sleep(1000); const why = heard(b); warned.length = 0;
  a.map.set('x', nested(300)); for (let i = 0; i < 30; i++) { a.text.insert(0, 'x'); await sleep(1000); } assert.deepEqual(why, [{ peer: a.room.id, reason: 'too_deep' }]); assert.equal(warned.length, 1); assert.equal(b.p.synced, true); done(a, b);
}));

// The same client id can come back as a new peer before the old one's hold runs out: a page offline and back within
// leaveHoldMs, reusing its Awareness. The old peer's hold must not remove the new peer's entry.
test('a page back as a new peer within the hold keeps its cursor when the old peer\'s hold runs out', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub, { leaveHoldMs: 300 }), aw = track(new Awareness(new Y.Doc()));
  const b = peer(hub, { awareness: aw }, aw.doc);
  aw.setLocalStateField('user', { name: 'B' });
  await until(() => a.p.awareness.states.get(aw.clientID)?.user?.name === 'B', 3000, 'B\'s cursor at A');
  b.room.state = 'left'; b.room.drop(); b.p.destroy();   // offline without a goodbye: A sees the peer go down
  const room = hub.join(), p = track(new JsflowProvider(room, aw.doc, { ...FAST, awareness: aw }));
  aw.setLocalState({ user: { name: 'B' } });             // back, as a new peer, the same Awareness
  await sleep(600);                                      // past the old peer's hold
  assert.equal(a.p.awareness.states.get(aw.clientID)?.user?.name, 'B', 'kept: the new peer announced it');
  p.destroy(); aw.destroy(); aw.doc.destroy(); done(a);
});

test('a 200 KB paste travels in parts and arrives whole', async () => {
  const hub = new Hub({ delayMs: [1, 5] });
  const a = peer(hub), b = peer(hub), c = peer(hub);
  await until(() => a.p.synced && b.p.synced && c.p.synced, 3000, 'synced');
  const sent = spy(a.room);
  const big = 'x'.repeat(200_000);
  a.text.insert(0, big);
  await until(() => same([a.doc, b.doc, c.doc]), 5000, 'paste everywhere');
  assert.equal(b.text.toString(), big);
  assert.ok(sent.filter((s) => s.kind === 0x13 && s.reliable).length >= 2 * 4, 'parts to both peers');
  done(a, b, c);
});

test('a document that takes longer than syncTimeoutMs to arrive: the joiner waits for it while parts come, synced only with all of it', async () => {
  const hub = new Hub({ delayMs: [30, 30] });          // each reliable message 30 ms after the one before: ~20 parts take ~600 ms
  const a = peer(hub);
  a.text.insert(0, 'y'.repeat(1_200_000));
  await until(() => a.p.synced, 2000, 'a synced');
  const room = hub.join(), doc = new Y.Doc(), p = track(new JsflowProvider(room, doc, { ...FAST, resyncMs: 60000, syncTimeoutMs: 300 }));   // the first part comes after ~3 hops of 30 ms
  let lenAtSynced = -1; p.on('synced', () => (lenAtSynced = doc.getText('t').length));
  await until(() => p.synced, 5000, 'joiner synced');
  assert.equal(lenAtSynced, 1_200_000, 'synced with the whole document, not after the first wait');
  p.destroy(); doc.destroy(); done(a);
});

test('the asked peer drops while answering and comes back: the joiner asks it again, not synced without its document', async () => {
  const hub = new Hub({ delayMs: [30, 30] });
  const a = peer(hub);
  a.text.insert(0, 'z'.repeat(1_200_000));
  await until(() => a.p.synced, 2000, 'a synced');
  const room = hub.join(), doc = new Y.Doc(), p = track(new JsflowProvider(room, doc, { ...FAST, resyncMs: 60000, syncTimeoutMs: 300 }));
  let lenAtSynced = -1; p.on('synced', () => (lenAtSynced = doc.getText('t').length));
  // the link drops after a few parts: the joiner sees a down, and the rest of that answer (its part id) never arrives
  let parts = 0, cutId = null;
  const deliver = hub.deliver.bind(hub);
  hub.deliver = (from, to, data, info) => {
    if (to === room.id && data[0] === 0x15) {
      const id = new DataView(data.buffer, data.byteOffset, data.byteLength).getUint32(2);
      if (id === cutId) return;
      if (cutId === null && ++parts === 4) {          // both ends see the link down (the sender drops its queue to the joiner)
        cutId = id; a.room.chains.delete(room.id); room._emit('peer', a.room.id, false); a.room._emit('peer', room.id, false);
        setTimeout(() => { room._emit('peer', a.room.id, true); a.room._emit('peer', room.id, true); }, 200);
        return;
      }
    }
    deliver(from, to, data, info);
  };
  await until(() => p.synced, 8000, 'joiner synced');
  assert.equal(lenAtSynced, 1_200_000, 'synced with the whole document');
  p.destroy(); doc.destroy(); done(a);
});

test('a link that drops for a moment mid-answer (the SDK keeps delivering): the document comes once, not started over', async () => {
  // the waits this is not about are out of reach, at both ends: with 300 ms of wall clock for a part, and the 150 ms a holds
  // its queue for a peer that is down 100 ms, a busy machine could start the answer over (seen once, 2026-12-22)
  const LONG = { resyncMs: 60000, syncTimeoutMs: 60000, leaveHoldMs: 60000 };
  const hub = new Hub({ delayMs: [30, 30] });
  const a = peer(hub, { leaveHoldMs: LONG.leaveHoldMs });
  a.text.insert(0, 'w'.repeat(1_200_000));
  await until(() => a.p.synced, 10000, 'a synced');
  const room = hub.join(), doc = new Y.Doc(), p = track(new JsflowProvider(room, doc, { ...FAST, ...LONG }));
  let lenAtSynced = -1, step2 = 0, parts = 0;
  p.on('synced', () => (lenAtSynced = doc.getText('t').length));
  room.on('message', (from, d) => {
    if (d[0] === 0x15 && d[1] === 0x12) { step2 += d.length; if (++parts === 4) {   // both ends see the peer down for 100 ms
      room._emit('peer', a.room.id, false); a.room._emit('peer', room.id, false);
      setTimeout(() => { room._emit('peer', a.room.id, true); a.room._emit('peer', room.id, true); }, 100);
    } }
  });
  await until(() => p.synced, 30000, 'joiner synced');
  assert.equal(lenAtSynced, 1_200_000, 'synced with the whole document');
  const size = Y.encodeStateAsUpdate(a.doc).length;
  assert.ok(step2 < 1.2 * size, `received ${step2} step 2 bytes for a ${size} byte document: not started over`);
  p.destroy(); doc.destroy(); done(a);
});

test('alone in the room: synced after the wait, with nothing asked', async () => {
  const hub = new Hub();
  const a = peer(hub);
  assert.equal(a.p.synced, false);
  await until(() => a.p.synced, 1000, 'synced alone');
  done(a);
});

test('a joiner that starts alone (join() resolves before the first link) asks as soon as a peer comes up, not after the wait', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const a = peer(hub);
  a.text.insert(0, 'from a');
  await until(() => a.p.synced, 2000, 'a synced');
  const room = hub.join(); room.state = 'joining';          // linked to nobody yet: peers() is empty
  const doc = new Y.Doc(), p = track(new JsflowProvider(room, doc, { ...FAST, syncTimeoutMs: 3000 }));
  await sleep(50);
  const t0 = Date.now();
  room.state = 'connected'; room._emit('state', 'connected');
  await until(() => p.synced, 2000, 'synced');
  assert.ok(Date.now() - t0 < 500, `synced after ${Date.now() - t0} ms, not the 3000 ms wait`);
  assert.equal(doc.getText('t').toString(), 'from a');
  p.destroy(); doc.destroy(); done(a);
});

test('a peer that never answers is skipped: the joiner asks the next one', async () => {
  const hub = new Hub({ delayMs: [1, 3] });
  const silent = hub.join();                 // in the room, no provider: never answers
  const a = peer(hub);
  a.text.insert(0, 'from a');
  await until(() => a.p.synced, 2000, 'a synced');
  const b = peer(hub);
  await until(() => b.p.synced, 2000, 'b synced past the silent peer');
  await until(() => same([a.doc, b.doc]), 2000, 'b has a\'s text');
  done(a, b); silent.drop();
});

// A peer that was asked while it was syncing itself answered with a step 2, and the asker was synced on it
test('people who open a document together, linked to each other first: each is synced only with the document, so a template seeded into an empty one is never added', async () => {
  for (const n of [2, 5]) for (const seed of [1, 2, 3]) {
    const hub = new Hub({ delayMs: [2, 12], seed });
    const c = peer(hub); c.text.insert(0, 'THE DOCUMENT'); await until(() => c.p.synced, 1000, 'the holder');
    const rooms = Array.from({ length: n }, () => hub.join());
    for (const r of rooms) r.path = (p) => (p === c.room.id ? 'relay' : 'direct');      // each asks the others first
    const seen = [], joiners = rooms.map((room) => { const doc = new Y.Doc(), p = track(new JsflowProvider(room, doc, { ...FAST, syncTimeoutMs: 1000 })), t0 = Date.now();
      p.on('synced', () => { const t = doc.getText('t'); seen.push([t.toString(), Date.now() - t0]); if (!t.length) t.insert(0, '[template]'); }); return { p, doc }; });
    await until(() => joiners.every((j) => j.p.synced), 3000, 'all synced');
    assert.deepEqual(seen.map((x) => x[0]), Array(n).fill('THE DOCUMENT'));
    assert.ok(seen.every((x) => x[1] < 900), `asked on at once, no wait: ${seen.map((x) => x[1])} ms`);
    await sleep(50); assert.equal(c.text.toString(), 'THE DOCUMENT');
    done(c, ...joiners);
  }
});

test('a joiner linked only to one that is still downloading a large document waits for it, past syncTimeoutMs, and gets it when that one has it', async () => {
  const hub = new Hub({ delayMs: [20, 20] });
  const c = peer(hub); await until(() => c.p.synced, 1000, 'the holder');
  c.text.insert(0, 'x'.repeat(1_400_000));                                         // 22 parts, 20 ms each: longer than syncTimeoutMs
  const b = peer(hub, { syncTimeoutMs: 150 });
  await sleep(100);
  const room = hub.join(); room.peers = () => (hub.rooms.has(b.room.id) ? [b.room.id] : []);
  const doc = new Y.Doc(), a = track(new JsflowProvider(room, doc, { ...FAST, syncTimeoutMs: 150 }));
  let len = null; a.on('synced', () => { len = doc.getText('t').length; });
  await until(() => a.synced, 6000, 'a synced');
  assert.equal(len, 1_400_000);
  a.destroy(); doc.destroy(); done(b, c);
});

test('people opening a new, empty document together are synced after one syncTimeoutMs, however many they are (alone: the same)', async () => {
  for (const n of [2, 6]) {
    const hub = new Hub({ delayMs: [2, 12] }), t0 = Date.now(), ps = Array.from({ length: n }, () => peer(hub, { syncTimeoutMs: 300 }));
    await until(() => ps.every((x) => x.p.synced), 3000, 'all synced');
    assert.ok(Date.now() - t0 >= 290 && Date.now() - t0 < 450, `${n} people: ${Date.now() - t0} ms`);
    done(...ps);
  }
});

test('people who keep arriving in a new, empty document do not put off synced: each newcomer is asked, but the wait does not start over', async () => {
  const hub = new Hub({ delayMs: [2, 6] }), first = peer(hub, { syncTimeoutMs: 400 }), t0 = Date.now(), ps = [first];
  let at = null; first.p.on('synced', () => { at = Date.now() - t0; });
  for (let i = 0; i < 12; i++) { await sleep(100); ps.push(peer(hub, { syncTimeoutMs: 400 })); }
  await until(() => at !== null, 3000, 'the first one synced');
  assert.ok(at < 700, `synced after ${at} ms, with a newcomer every 100 ms`);
  done(...ps);
});

test('destroy() detaches every listener; a garbage message is dropped, not thrown', async () => {
  const hub = new Hub();
  const a = peer(hub), b = peer(hub);
  const before = a.room.listeners();
  assert.ok(before >= 3);
  const warn = console.warn; console.warn = () => {};
  try { b.room.broadcast(new Uint8Array([0x13, 1, 2, 3]), { channel: 13 }); await sleep(20); } finally { console.warn = warn; }
  a.p.destroy();
  assert.equal(a.room.listeners(), 0);
  a.doc.destroy(); done(b);
});

test('channel must be an app channel', () => {
  const hub = new Hub(), room = hub.join(), doc = new Y.Doc();
  assert.throws(() => new JsflowProvider(room, doc, { channel: 14 }), /channel/);
  doc.destroy();
});
