import type * as Y from 'yjs';
import type { Awareness } from 'y-protocols/awareness';

/** The part of a jsflow-sdk Room the provider uses (jsflow-sdk 1.0 or later; path() from 1.1 is used when present). */
export interface RoomLike {
  readonly state: string;
  peers(): number[];
  path?(peer: number): 'direct' | 'relay' | 'mesh' | null;
  on(ev: 'message', f: (from: number, data: Uint8Array, info: { channel: number; broadcast: boolean; reliable: boolean }) => void): this;
  on(ev: 'peer', f: (id: number, up: boolean) => void): this;
  on(ev: 'state', f: (s: string) => void): this;
  off(ev: string, f: (...a: any[]) => void): this;
  broadcast(data: Uint8Array, o?: { channel?: number }): void;
  sendReliable(to: number, data: Uint8Array, o?: { channel?: number }): Promise<boolean>;
}

export interface JsflowProviderOptions {
  /** The app channel the provider uses for everything, 0–13. Default 13; keep it free of the app's own messages. */
  channel?: number;
  /** An existing y-protocols Awareness for this document. Default: a new one, destroyed with the provider. To reconnect, give the new provider the same Awareness: a new one starts its clock at 0 and the others ignore it until it passes the old one. */
  awareness?: Awareness;
  /** How often (ms, ±20 %) the provider compares state with one random peer, to repair lost updates. Default 15000. */
  resyncMs?: number;
  /** How long (ms) a peer that became unreachable keeps its awareness entries (cursor, name). Default 5000. With jsflow-sdk 1.2 or later it counts from the loss (the 'peer' event's `unreachableMs`, the SDK's own hold, is part of it), and a peer reported as left (`why: 'left'`) loses them at once. */
  leaveHoldMs?: number;
  /** How long (ms) to wait for one peer's answer before asking the next, counted from the last part of it received (a large document arrives in parts); also how long an empty room waits before 'synced'. Default 3000. */
  syncTimeoutMs?: number;
}

/**
 * Syncs a Y.Doc and its awareness over a joined jsflow room.
 * @example
 * const room = await join({ app: 'pk_…', room: 'doc-42' });
 * const doc = new Y.Doc();
 * const provider = new JsflowProvider(room, doc);
 * provider.on('synced', () => console.log('up to date'));
 */
export class JsflowProvider {
  constructor(room: RoomLike, doc: Y.Doc, opts?: JsflowProviderOptions);
  readonly room: RoomLike;
  readonly doc: Y.Doc;
  readonly awareness: Awareness;
  readonly channel: number;
  /**
   * true once a peer's copy of the document has been applied; also once the room had no one else after syncTimeoutMs, or
   * only peers that were still syncing themselves,
   * or every reachable peer was asked and none answered (none runs the provider). It never turns false again.
   * It stays false while there is a document but every copy of it was refused: see 'refused'.
   */
  readonly synced: boolean;
  on(ev: 'synced', f: (synced: true) => void): this;
  off(ev: 'synced', f: (synced: true) => void): this;
  /**
   * What a peer sent was refused: 'too_deep', a value with arrays and objects nested deeper than 200 levels. While not `synced`: nobody's copy of the
   * document could be taken, so it only looks empty; `synced` follows once the value is gone. While `synced`: that peer's changes no longer arrive.
   * Said once, and again only if it happens after a later 'synced'. @since 0.2.2
   */
  on(ev: 'refused', f: (info: { peer: number; reason: 'too_deep' }) => void): this;
  off(ev: 'refused', f: (info: { peer: number; reason: 'too_deep' }) => void): this;
  /** Removes my awareness state at the others (at once in a live page; as the page unloads, the removal goes down with it and they drop it after leaveHoldMs, or at once with jsflow-sdk 1.2 or later), stops syncing and detaches. The room stays joined: call room.leave() yourself. */
  destroy(): void;
}
