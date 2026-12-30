// y-jsflow: a Yjs provider over a jsflow room.
// It takes a joined Room and syncs one Y.Doc and a y-protocols Awareness over one app channel.
//
// Wire (one jsflow message each; byte 0 is the kind, version 1 in the high nibble):
//   0x11 sync step 1   [sv]       my state vector: "send me what I lack"           sendReliable to one peer
//   0x12 sync step 2   [update]   the diff for a step 1                            sendReliable to the asker
//   0x13 update        [update]   a local change                                   broadcast if it fits a datagram, else sendReliable to each peer
//   0x14 awareness     [update]   my own awareness state (never another's)        broadcast; sendReliable to a new peer
//   0x15 part          [kind u8][id u32][index u16][count u16][bytes]   a reliable message above MAX_RELIABLE, in order
//
// Late joiner: asks one peer (direct before relay before mesh), the next after syncTimeoutMs without a part of its
// answer (a large document arrives in parts, for many seconds over a relay). A synced peer sends
// its step 1 to every peer that comes up, so a newcomer's own edits flow back without a full exchange both ways.
// A peer that is itself still syncing answers a step 1 with an update (what it has), never a step 2, which would say
// "this is the document" (seen: two people opening a document together were each `synced`, empty),
// and an empty update after it. Those go reliably, and nothing else that small does, so the asker knows to go on to the
// next peer. If every peer it can reach is syncing, it waits: until one of them has more than it does (that one sends
// its step 1 once synced, and is asked again), or for syncTimeoutMs with no sign of progress: nobody here has the document.
// Repair: an update that leaves Yjs with pending structs (one before it was lost) asks its sender at once; every
// resyncMs each peer sends step 1 to one random peer (lost deletions, a lost last update). A step 1 that knows more
// than my document is answered with a step 1 of mine, and a page whose room was not 'connected' for a while (it slept)
// asks one peer as it is again: a room says nothing of peers that were out of reach for under 2 s, so no peer comes up.
// Refused: a step 2 that holds a value nested too deep (checked) is no answer. The next peer is asked; while all who answered were refused,
// the provider is not 'synced' (an app would put its template into a document that only looks empty), says why once ('refused'), and asks one of them
// again when something of theirs comes in, at most every resyncMs, or after four times that: the value may be gone by then.
// Awareness: each peer sends only its own state, so a peer's entries are known exactly and removed leaveHoldMs
// after it becomes unreachable (a hidden Safari page says BYE and comes back), with their clocks, so that it is
// seen again at once if it comes back later; a page back after 'away' sends its state to every peer again.
// A state counts only while its peer is in the room: the room hands over a broadcast whenever it arrives, also one that a 'left'
// overtook, or the 15 s renewal of a page that is 'away'. Such a one is kept, and shown once the peer is up.
import * as Y from 'yjs';
import { encodeAwarenessUpdate, applyAwarenessUpdate, removeAwarenessStates, Awareness } from 'y-protocols/awareness';

const MAX_DATAGRAM = 1052, MAX_RELIABLE = 65536;   // jsflow-sdk 1.x (jsflow.d.ts); the SDK is not imported
const STEP1 = 0x11, STEP2 = 0x12, UPDATE = 0x13, AWARENESS = 0x14, PART = 0x15;
const PART_HEAD = 10, PART_BYTES = MAX_RELIABLE - PART_HEAD;
const ASK_BACK_MS = 5000;                          // at most one such question to a peer in this time
const NOTHING = new Uint8Array([0, 0]);            // a Yjs update with no structs and no deletions
const EARLY_MAX = 100;                             // more than a room holds: a newcomer may hear everybody before its room reports one
const MAX_DEPTH = 200;                             // of arrays and objects inside one another in one value (a Y.Map in a Y.Map is not one)
const RANK = { direct: 0, relay: 1, mesh: 2 };

// Yjs decodes, and later encodes, a nested value by recursion: from some thousand levels on a browser runs out of stack, each at another depth, so an
// update would be taken by one peer and not by the next. One fixed limit instead, checked on each value as Yjs reads it; an update over it is refused
// whole, before anything of it is in the document.
function checked(v) {
  let level = [v];
  for (let depth = 0; level.length; depth++) {
    if (depth >= MAX_DEPTH) throw Object.assign(new RangeError(`a value nested deeper than ${MAX_DEPTH} levels`), { reason: 'too_deep' });
    const next = [];
    for (const x of level) if (x !== null && typeof x === 'object' && !(x instanceof Uint8Array)) for (const y of Array.isArray(x) ? x : Object.values(x)) if (y !== null && typeof y === 'object') next.push(y);
    level = next;
  }
  return v;
}
const V1 = Y.UpdateDecoderV1;                       // exported from Yjs 13.6.9 on; with an older one there is no limit
const Decoder = V1 && class extends V1 {
  readAny() { return checked(super.readAny()); }
  readJSON() { return checked(super.readJSON()); }
};
const apply = (doc, update, origin) => (Decoder ? Y.applyUpdateV2(doc, update, origin, Decoder) : Y.applyUpdate(doc, update, origin));   // V2 is the function that takes a decoder: the format is V1

const frame = (kind, body) => { const b = new Uint8Array(body.length + 1); b[0] = kind; b.set(body, 1); return b; };

export class JsflowProvider {
  /**
   * @param {import('jsflow-sdk').Room} room a joined room
   * @param {Y.Doc} doc
   * @param {{ channel?: number, awareness?: Awareness, resyncMs?: number, leaveHoldMs?: number, syncTimeoutMs?: number }} [opts]
   */
  constructor(room, doc, opts = {}) {
    const channel = opts.channel ?? 13;
    if (!Number.isInteger(channel) || channel < 0 || channel > 13) throw new TypeError('y-jsflow: channel must be an integer 0–13');
    this.room = room; this.doc = doc; this.channel = channel;
    this.awareness = opts.awareness ?? new Awareness(doc);
    this.synced = false;
    this.resyncMs = opts.resyncMs ?? 15000; this.leaveHoldMs = opts.leaveHoldMs ?? 5000; this.syncTimeoutMs = opts.syncTimeoutMs ?? 3000;
    this._ownAwareness = !opts.awareness;
    this._listeners = new Map();
    this._timers = new Set();
    this._clients = new Map();     // peer -> Set of awareness client ids it announced
    this._holds = new Map();       // peer -> timer: an unreachable peer's queue, parts and awareness go when it fires
    this._here = new Set();        // the peers that are up, by the room's events
    this._early = new Map();       // peer -> the last awareness message that came while it was not (at most EARLY_MAX)
    this._parts = new Map();       // `${peer}:${id}` -> { kind, count, chunks: [] }
    this._queues = new Map();      // peer -> { items: [], running }: reliable sends, in order, waiting for queue space
    this._partId = 0;
    this._asked = new Set();       // peers asked for sync step 2 this round
    this._askedPeer = null;        // the peer asked last, while not synced
    this._answering = false;       // a part of its answer has arrived: it is answering, not silent
    this._asking = null;           // the timer of the outstanding ask, or of the wait while no peer is reachable
    this._alone = false;           // _asking is that wait: a peer coming up ends it at once
    this._lastGapAsk = new Map();  // peer -> ms
    this._greeted = new Set();     // peers I sent step 1 to since they came up: they send me what I lack
    this._owed = new Set();        // peers whose step 1 came while I was syncing: my step 1 goes to them once synced
    this._syncing = new Set();     // peers that answered that they are still syncing themselves
    this._giveUpAt = null;         // when the wait for them ends: set at the first, moved only by a sign of progress
    this._toldAt = 0;              // when I last told the owed that my own answer is still coming in
    this._destroyed = false;
    this._away = false;            // the room said 'away' (BYE on hide) and is not connected again yet
    this._gap = false;             // the room said anything but 'connected' since it last was
    this._refused = new Map();     // peer -> why its answer could not be taken, while not synced
    this._refusedAt = -Infinity;   // when I last asked one of them
    this._toldRefused = false;
    this._warned = new Set();      // peers whose refusal the console has heard of
    this._askedBack = new Map();   // peer -> when I last asked it because its step 1 knew more

    this._onUpdate = (update, origin) => { if (origin !== this) this._sendUpdate(update); };
    this._onAwareness = ({ added, updated, removed }, origin) => {
      if (origin !== 'local') return;   // remote states (origin: this provider) and timeouts are not ours to send
      const mine = [...added, ...updated, ...removed].filter((c) => c === this.doc.clientID);
      if (mine.length) this._sendAwareness(null);
    };
    this._onMessage = (from, data, info) => { if (info.channel === this.channel && data.length) this._receive(from, data, info); };
    // jsflow-sdk 1.2 says why a peer went down (info.why 'left': it left the room): then nothing is held. On a loss
    // it says how long the peer had already been out of reach (info.unreachableMs, the SDK's own hold): the hold
    // here counts from the loss, not from the event (earlier SDKs: from the event)
    this._onPeer = (peer, up, info) => {
      if (up) return this._peerUp(peer);
      const out = typeof info?.unreachableMs === 'number' ? info.unreachableMs : 0;
      this._peerDown(peer, info?.why === 'left', out);
    };
    this._onState = (s) => {
      if (s === 'away') this._away = true;
      if (s === 'connected') {
        if (this._away) { this._away = false; this._resendAwareness(); }
        if (!this.synced) this._askNow();
        else if (this._gap && this.room.peers().length) this._sendStep1(this._ranked()[0]);
        this._gap = false;
      } else this._gap = true;
      if (s === 'left' || s === 'superseded' || s === 'evicted') this._stop();
    };

    doc.on('update', this._onUpdate);
    this.awareness.on('update', this._onAwareness);
    room.on('message', this._onMessage).on('peer', this._onPeer).on('state', this._onState);
    for (const p of room.peers()) this._peerUp(p, true);
    this._ask();
    this._scheduleResync();
  }

  /** @param {'synced' | 'refused'} ev @param {(x: any) => void} f */
  on(ev, f) { if (!this._listeners.has(ev)) this._listeners.set(ev, new Set()); this._listeners.get(ev).add(f); return this; }
  off(ev, f) { this._listeners.get(ev)?.delete(f); return this; }
  _emit(ev, ...a) { for (const f of this._listeners.get(ev) ?? []) f(...a); }

  /** Clears my awareness state at the others, stops syncing and detaches. The room stays joined: leave() is the app's. */
  destroy() {
    if (this._destroyed) return;
    if (this.awareness.getLocalState() !== null) this.awareness.setLocalState(null);   // broadcast as a removal by _onAwareness
    this._stop();
    if (this._ownAwareness) this.awareness.destroy();
  }

  _stop() {
    if (this._destroyed) return;
    this._destroyed = true;
    this.doc.off('update', this._onUpdate);
    this.awareness.off('update', this._onAwareness);
    this.room.off('message', this._onMessage).off('peer', this._onPeer).off('state', this._onState);
    for (const t of this._timers) clearTimeout(t);
    this._timers.clear(); this._holds.clear(); this._here.clear(); this._early.clear(); this._parts.clear(); this._queues.clear(); this._greeted.clear(); this._owed.clear(); this._syncing.clear();
  }

  _later(ms, f) { const t = setTimeout(() => { this._timers.delete(t); if (!this._destroyed) f(); }, ms); this._timers.add(t); return t; }
  _cancel(t) { if (t) { clearTimeout(t); this._timers.delete(t); } }

  _setSynced() {
    if (this.synced) return;
    this.synced = true; this._cancel(this._asking); this._asking = null; this._alone = false; this._refused.clear(); this._toldRefused = false;
    const peers = new Set(this.room.peers());
    for (const p of this._owed) if (peers.has(p)) this._sendStep1(p);   // also: "I have it now, ask me again"
    this._owed.clear(); this._syncing.clear();
    this._emit('synced', true);
  }

  // ---- sync: whom to ask ----
  _ranked() {
    const peers = this.room.peers();
    const rank = (p) => { try { return RANK[this.room.path?.(p)] ?? 3; } catch { return 3; } };
    return peers.map((p, i) => [p, rank(p), i]).sort((a, b) => a[1] - b[1] || a[2] - b[2]).map((x) => x[0]);
  }

  _ask() {
    if (this.synced || this._destroyed || this._asking) return;
    const peers = this._ranked();
    if (!peers.length) {                                    // alone (or not linked yet): synced if still alone after a wait
      this._alone = true;
      this._asking = this._later(this.syncTimeoutMs, () => { this._asking = null; this._alone = false; if (!this.room.peers().length) this._asLong(); else this._ask(); });
      return;
    }
    let next = peers.find((p) => !this._asked.has(p));
    if (next === undefined && peers.some((p) => this._syncing.has(p))) {   // those left are syncing too: wait for one of them
      this._alone = true; this._giveUpAt ??= Date.now() + this.syncTimeoutMs;       // a newcomer, asked meanwhile, does not start it over
      this._asking = this._later(Math.max(0, this._giveUpAt - Date.now()), () => { this._asking = null; this._alone = false; this._asLong(); });
      return;
    }
    if (next === undefined) {                              // every reachable peer asked, none answered: no provider there
      this._asLong();                                      // to sync with now (a late answer still applies)
      return;
    }
    this._asked.add(next); this._askedPeer = next; this._answering = false;
    this._sendStep1(next);
    this._waitAnswer();
  }

  // nobody is left to ask: synced with what is here, unless there is a document that I could not take
  _asLong() {
    if (!this._refused.size) return this._setSynced();
    const here = new Set(this.room.peers()), all = [...this._refused], [peer, reason] = all.find(([p]) => here.has(p)) ?? all[0];
    this._tellRefused(peer, reason);
    this._askRefused(peer, 4 * this.resyncMs);
  }

  _tellRefused(peer, reason) { if (!this._toldRefused) { this._toldRefused = true; this._emit('refused', { peer, reason }); } }

  // ask `peer` again, whose answer was refused, in `ms`; a wait under way gives way to a shorter one
  _askRefused(peer, ms) {
    this._cancel(this._asking); this._alone = true;               // somebody new is asked at once
    this._asking = this._later(ms, () => { this._asking = null; this._alone = false; this._refusedAt = Date.now(); this._asked.delete(peer); this._ask(); });
  }

  // the wait for the asked peer's answer; each part of it starts the wait again
  _waitAnswer() {
    this._cancel(this._asking);
    this._asking = this._later(this.syncTimeoutMs, () => { this._asking = null; this._ask(); });
  }

  // a peer is reachable now: if only the alone wait is pending, ask at once (join() resolves before the first link, so
  // a joiner usually starts alone; waiting out syncTimeoutMs would delay every join's synced by that much)
  _askNow(next = false) {
    if (this.synced || this._destroyed) return;
    if (this._alone || next) { this._cancel(this._asking); this._asking = null; this._alone = false; }
    this._ask();
  }

  // while a large answer comes in: those waiting for me hear, at most once a second, that it does
  _tellOwed() {
    const t = Date.now(), peers = this.room.peers();
    if (t - this._toldAt < Math.min(1000, this.syncTimeoutMs / 3)) return;
    this._toldAt = t;
    for (const p of this._owed) if (peers.includes(p)) this._reliable(p, UPDATE, NOTHING);
  }

  _sendStep1(peer) { this._greeted.add(peer); this._reliable(peer, STEP1, Y.encodeStateVector(this.doc)); }

  // (once synced: until then _ask decides whom to ask, and an answer to this would look like one to it)
  _scheduleResync() {
    const ms = this.resyncMs * (0.8 + 0.4 * Math.random());
    this._later(ms, () => {
      const peers = this.room.peers();
      if (this.synced && peers.length) this._sendStep1(peers[Math.floor(Math.random() * peers.length)]);
      this._scheduleResync();
    });
  }

  // ---- peers ----
  _peerUp(peer, initial = false) {
    const hold = this._holds.get(peer);
    if (hold) { this._cancel(hold); this._holds.delete(peer); }
    this._here.add(peer);
    // a peer that comes up often sends its state before my room reports it (jsflow-sdk looks every 500 ms)
    const early = this._early.get(peer);
    if (early) { this._early.delete(peer); this._handle(peer, AWARENESS, early); }
    if (this.awareness.getLocalState() !== null) this._sendAwareness(peer);
    if (this.synced) this._sendStep1(peer);
    else if (!initial) this._askNow();
  }

  _peerDown(peer, left = false, outMs = 0) {
    this._here.delete(peer);
    // the asked peer went away while answering (a dropped link): ask it again if it comes back, rather than count it
    // as a peer that never answers (and be 'synced' without its document)
    if (!this.synced && peer === this._askedPeer && this._answering) this._asked.delete(peer);
    if (this._holds.has(peer) && !left) return;
    this._cancel(this._holds.get(peer));
    // Unreachable is not gone: a link that drops for a moment (a relay over its bandwidth cap, a hidden phone page)
    // comes back, and the SDK keeps its reliable stream meanwhile. So for leaveHoldMs the peer keeps what is queued
    // for it, a message arriving in parts and its cursor; a large document is not started over at every blip.
    // (counted from the loss: the SDK may have held the peer for outMs already)
    this._holds.set(peer, this._later(left ? 0 : Math.max(0, this.leaveHoldMs - outMs), () => {
      this._holds.delete(peer);
      this._queues.delete(peer); this._greeted.delete(peer); this._owed.delete(peer); this._syncing.delete(peer); this._lastGapAsk.delete(peer); this._askedBack.delete(peer);
      for (const k of this._parts.keys()) if (k.startsWith(`${peer}:`)) this._parts.delete(k);
      // its entries go, and so do their clocks: y-protocols keeps a removed client's clock and takes only a higher
      // one, so the peer coming back (resending its state at the same clock) would be ignored until its next change.
      // An id another peer announced since is that peer's now (_awareness), not in this set, and stays.
      const ids = [...(this._clients.get(peer) ?? [])];
      this._clients.delete(peer);
      const shown = ids.filter((c) => this.awareness.states.has(c));
      if (shown.length) removeAwarenessStates(this.awareness, shown, this);
      for (const c of ids) this.awareness.meta.delete(c);
    }));
  }

  // ---- sending ----
  _sendUpdate(update) {
    if (update.length + 1 <= MAX_DATAGRAM) { this.room.broadcast(frame(UPDATE, update), { channel: this.channel }); return; }
    for (const p of this.room.peers()) this._reliable(p, UPDATE, update);
  }

  // Back after 'away' (BYE on hide: phones, desktop Safari): the others dropped my cursor after leaveHoldMs, but a
  // page hidden for less than the mesh's dead window (20 s) keeps its links, so its room reports no peer down and
  // up, and _peerUp does not run. My state goes to every peer again, reliably, as to a new peer; a peer that still
  // has it (a hide shorter than its hold) ignores it, at the same clock.
  _resendAwareness() {
    if (this.awareness.getLocalState() === null) return;
    for (const p of this.room.peers()) this._sendAwareness(p);
  }

  _sendAwareness(peer) {
    const body = encodeAwarenessUpdate(this.awareness, [this.doc.clientID]);
    if (peer !== null) { this._reliable(peer, AWARENESS, body); return; }
    if (body.length + 1 <= MAX_DATAGRAM) this.room.broadcast(frame(AWARENESS, body), { channel: this.channel });
    else for (const p of this.room.peers()) this._reliable(p, AWARENESS, body);
  }

  _reliable(peer, kind, body) {
    const msgs = [];
    if (body.length + 1 <= MAX_RELIABLE) msgs.push(frame(kind, body));
    else {
      const id = (this._partId = (this._partId + 1) >>> 0), count = Math.ceil(body.length / PART_BYTES);
      if (count > 0xffff) throw new RangeError('y-jsflow: message too large');
      for (let i = 0; i < count; i++) {
        const chunk = body.subarray(i * PART_BYTES, (i + 1) * PART_BYTES), m = new Uint8Array(PART_HEAD + chunk.length), v = new DataView(m.buffer);
        m[0] = PART; m[1] = kind; v.setUint32(2, id); v.setUint16(6, i); v.setUint16(8, count); m.set(chunk, PART_HEAD);
        msgs.push(m);
      }
    }
    let q = this._queues.get(peer);
    if (!q) this._queues.set(peer, (q = { items: [], running: false }));
    q.items.push(...msgs);
    if (!q.running) this._pump(peer, q);
  }

  // In order per peer; a full SDK queue (sendReliable resolves false) is retried, not dropped.
  async _pump(peer, q) {
    q.running = true;
    try {
      while (q.items.length && !this._destroyed && this._queues.get(peer) === q) {
        let ok = false;
        try { ok = await this.room.sendReliable(peer, q.items[0], { channel: this.channel }); } catch { ok = false; }
        if (ok) q.items.shift();
        else await new Promise((r) => this._later(200, r));
      }
    } finally { q.running = false; }
  }

  // ---- receiving ----
  _receive(from, data, info) {
    const kind = data[0];
    if (kind === PART) return this._part(from, data);
    this._handle(from, kind, data.subarray(1));
    if (kind === UPDATE && info.reliable && data.length === 1 + NOTHING.length && !this.synced) this._peerSyncing(from);
  }

  // does a state vector know more than my document?
  _lacks(sv) {
    const mine = Y.decodeStateVector(Y.encodeStateVector(this.doc));
    for (const [client, clock] of Y.decodeStateVector(sv)) if (clock > (mine.get(client) ?? 0)) return true;
    return false;
  }

  // `from` was asked and is still syncing itself: ask the next peer now, or wait on
  _peerSyncing(from) {
    if (this._syncing.has(from)) this._giveUpAt = Date.now() + this.syncTimeoutMs;   // said so before: its document is coming in
    this._syncing.add(from);
    if (this._alone || (from === this._askedPeer && !this._answering)) this._askNow(true);
  }

  _part(from, m) {
    if (m.length < PART_HEAD) return;
    const v = new DataView(m.buffer, m.byteOffset, m.byteLength), kind = m[1], id = v.getUint32(2), index = v.getUint16(6), count = v.getUint16(8);
    const key = `${from}:${id}`;
    let p = this._parts.get(key);
    if (!p) { if (index !== 0) return; this._parts.set(key, (p = { kind, count, chunks: [] })); }
    if (index !== p.chunks.length || count !== p.count) { this._parts.delete(key); return; }   // reliable is in order: anything else is a restart
    p.chunks.push(m.slice(PART_HEAD));
    if (p.kind === STEP2 && !this.synced && from === this._askedPeer && this._asking && !this._alone) { this._answering = true; this._waitAnswer(); this._tellOwed(); }
    if (p.chunks.length < count) return;
    this._parts.delete(key);
    const body = new Uint8Array(p.chunks.reduce((n, c) => n + c.length, 0));
    let o = 0; for (const c of p.chunks) { body.set(c, o); o += c.length; }
    this._handle(from, kind, body);
  }

  _handle(from, kind, body) {
    try {
      if (kind === STEP1) {
        const diff = Y.encodeStateAsUpdate(this.doc, body);
        if (this.synced) this._reliable(from, STEP2, diff);
        else { if (diff.length > NOTHING.length) this._reliable(from, UPDATE, diff); this._reliable(from, UPDATE, NOTHING); }
        // it was syncing, and now has something I lack: ask it again
        if (!this.synced && this._syncing.has(from) && this._lacks(body)) { this._syncing.delete(from); this._asked.delete(from); if (this._alone) this._askNow(); }
        // or it has the document now, and I have all of it already: only its answer can say so to one who was refused (no oftener than any refused one is asked)
        else if (!this.synced && this._syncing.has(from) && this._refused.size && this._alone) this._askRefused(from, Math.max(0, this._refusedAt + this.resyncMs - Date.now()));
        // the exchange both ways (as y-protocols' sync does): its step 1 gets it what it lacks; mine gets me what I
        // lack, which matters when it saw me before I saw it (its updates in between went to everyone but me).
        // While syncing, only after the one peer asked has answered: a joiner downloads the document once.
        if (this.synced && !this._greeted.has(from)) this._sendStep1(from);
        else if (this.synced && Date.now() - (this._askedBack.get(from) ?? -Infinity) >= ASK_BACK_MS && this._lacks(body)) { this._askedBack.set(from, Date.now()); this._sendStep1(from); }
        if (!this.synced) this._owed.add(from);
      }
      else if (kind === STEP2) { apply(this.doc, body, this); this._setSynced(); }
      else if (kind === UPDATE) { apply(this.doc, body, this); this._gapCheck(from); }
      else if (kind === AWARENESS) this._awareness(from, body);
    } catch (e) {
      // a malformed message from one peer must not stop the provider; Yjs throws on garbage
      const reason = e?.reason;                              // ours alone: an error in the app's own observers comes this way too, after the update was taken
      if (typeof console !== 'undefined' && !(reason && this._warned.has(from))) console.warn('y-jsflow: dropped a message from peer', from, e?.message ?? e);
      if (!reason) return;
      this._warned.add(from);
      if (this.synced) this._tellRefused(from, reason);
      else if (kind === STEP2) { this._refused.set(from, reason); if (from === this._askedPeer && !this._alone) this._askNow(true); }
    }
  }

  // Yjs keeps structs whose predecessors it has not seen as pending: one update before this was lost. Ask its
  // sender (at most once a second each) for a diff.
  _gapCheck(from) {
    const s = this.doc.store;
    if (!s?.pendingStructs && !s?.pendingDs) return;
    const now = Date.now();
    if (!this.synced && this._refused.has(from)) { if (this._alone) this._askRefused(from, Math.max(0, this._refusedAt + this.resyncMs - now)); return; }   // its whole document would come again
    if (now - (this._lastGapAsk.get(from) ?? 0) < 1000) return;
    this._lastGapAsk.set(from, now);
    this._sendStep1(from);
  }

  _awareness(from, body) {
    if (!this._here.has(from)) {
      this._early.delete(from); this._early.set(from, body);   // the newest last; those who left for good fall out at the front
      if (this._early.size > EARLY_MAX) this._early.delete(this._early.keys().next().value);
      if (!this._holds.has(from)) return;                  // while it is held its cursor is still shown, and may move; the hold runs on
    }
    const seen = [];
    const note = ({ added, updated, removed }, origin) => { if (origin === this) seen.push([added, updated, removed]); };
    this.awareness.on('update', note);
    try { applyAwarenessUpdate(this.awareness, body, this); } finally { this.awareness.off('update', note); }
    let set = this._clients.get(from);
    if (!set) this._clients.set(from, (set = new Set()));
    for (const [added, updated, removed] of seen) {
      for (const c of [...added, ...updated]) {
        if (c === this.doc.clientID) continue;
        set.add(c);
        // the same client id from a new peer (a page offline and back within leaveHoldMs): its entry is the new
        // peer's, so the old peer's hold running out leaves it alone
        for (const [p, s] of this._clients) if (p !== from) s.delete(c);
      }
      for (const c of removed) set.delete(c);
    }
  }
}
