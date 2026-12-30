// The tests' own clock, so that a limit in ms holds on any machine: time passes only in sleep(), from one timer to the
// next, and what a timer sets off has run before the next one does. Computing takes no time here. On the real clock a busy
// machine failed them with nothing wrong (552, 659 and 714 ms where 550 was the limit).
// Import it before anything else: lib0 keeps the Date.now it finds when it loads.
const settled = ((later) => () => new Promise((r) => later(r)))(setImmediate);   // every promise that can go on has gone on
let now = Date.now(), last = 0;
const timers = new Map();                                                        // id -> { at, run }, in the order they were set
const at = (ms) => now + Math.max(1, Math.trunc(ms) || 0);                       // whole ms, at least 1, as in Node
Date.now = () => now;
globalThis.setTimeout = (f, ms, ...a) => { const id = ++last; timers.set(id, { at: at(ms), run: () => { timers.delete(id); f(...a); } }); return id; };
globalThis.setInterval = (f, ms, ...a) => { const id = ++last, t = { at: at(ms), run: () => { t.at = at(ms); f(...a); } }; timers.set(id, t); return id; };
globalThis.clearTimeout = globalThis.clearInterval = (id) => { timers.delete(id); };

export async function sleep(ms) {
  const end = at(ms);
  for (await settled(); ; await settled()) {
    let next = null;
    for (const t of timers.values()) if (t.at <= end && (!next || t.at < next.at)) next = t;
    if (!next) break;
    now = next.at; next.run();
  }
  now = end;
}
