// SUPER SMASH BHS: accounts, leaderboard, presence, invites, match relay (Encore.ts port).
// The client connects with a WebSocket to  /ws  ; messages are the same JSON objects as before.
import { api, StreamInOut } from "encore.dev/api";
import { SQLDatabase } from "encore.dev/storage/sqldb";
import crypto from "node:crypto";

const db = new SQLDatabase("game", { migrations: "./migrations" });

type Msg = Record<string, any>;
interface User { n: string; salt: string; h: string; w: number; l: number; k: number; a: number; b: number }

// ---- persistence: in-memory cache, written through to Postgres ----
const users: Record<string, User> = {};
const dirty = new Set<string>();
let timer: ReturnType<typeof setTimeout> | null = null;

const ready = (async () => {
  for await (const r of db.query<{ key: string; name: string; salt: string; hash: string; w: number; l: number; k: number; a: number; b: number }>`SELECT * FROM users`) {
    users[r.key] = { n: r.name, salt: r.salt, h: r.hash, w: r.w, l: r.l, k: r.k, a: r.a, b: r.b };
  }
})();

async function flush() {
  const keys = [...dirty]; dirty.clear();
  for (const key of keys) {
    const u = users[key]; if (!u) continue;
    try {
      await db.exec`INSERT INTO users (key, name, salt, hash, w, l, k, a, b)
        VALUES (${key}, ${u.n}, ${u.salt}, ${u.h}, ${u.w}, ${u.l}, ${u.k}, ${u.a}, ${u.b})
        ON CONFLICT (key) DO UPDATE SET w = ${u.w}, l = ${u.l}, k = ${u.k}, a = ${u.a}, b = ${u.b}`;
    } catch (e) { dirty.add(key); console.error("save failed", e); }
  }
}
const save = (key: string, now = false) => {
  dirty.add(key);
  if (now) { void flush(); return; }
  if (timer) return;
  timer = setTimeout(() => { timer = null; void flush(); }, 2000);
};

const hash = (p: string, s: string) => crypto.scryptSync(p, s, 32).toString("hex");

// ---- connections ----
interface Conn { send(o: Msg): void; close(): void; isOpen(): boolean }
interface Client { ws: Conn; status: string; match: number | null }
interface Match { id: number; a: string; b: string; started: boolean; done: boolean }

const on = new Map<string, Client>();
const matches = new Map<number, Match>();
const invs = new Map<string, { tm: ReturnType<typeof setTimeout> }>();
let mid = 1;

const tx = (w: Conn | undefined, o: Msg) => { if (w && w.isOpen()) { try { w.send(o); } catch { /* socket gone */ } } };
const to = (k: string, o: Msg) => { const c = on.get(k); if (c) tx(c.ws, o); };
const nm = (k: string) => (users[k] ? users[k].n : k);
const bcast = (o: Msg) => on.forEach(c => tx(c.ws, o));
const plist = () => ({ t: "players", l: [...on.entries()].map(([k, c]) => ({ n: nm(k), s: c.match ? "match" : c.status })) });
const board = () => ({
  t: "board",
  l: Object.values(users)
    .map(u => ({ n: u.n, w: u.w, k: u.k, a: Math.round(u.a), b: Math.round(u.b) }))
    .sort((x, y) => y.w - x.w || y.k - x.k)
    .slice(0, 50),
});

function endFor(k: string) { // leave current match; opponent wins by forfeit if the fight had started
  const c = on.get(k); if (!c || c.match == null) return;
  const m = matches.get(c.match); c.match = null; if (!m) return;
  matches.delete(m.id);
  const o = m.a === k ? m.b : m.a, oc = on.get(o);
  if (oc && oc.match === m.id) oc.match = null;
  if (m.started && !m.done && users[o]) { users[o].w++; if (users[k]) users[k].l++; save(o); save(k); }
  to(o, { t: "opp_left" }); bcast(plist()); bcast(board());
}

function handle(ws: Conn, m: Msg, st: { me: string | null }) {
  if (m.t === "signup" || m.t === "login") {
    const n = String(m.name || "").trim(), p = String(m.pass || ""), k = n.toLowerCase();
    if (!/^[A-Za-z0-9_]{3,16}$/.test(n) || p.length < 4) return tx(ws, { t: "auth", ok: 0, err: "Name: 3-16 letters/numbers/_  ·  Password: 4+ characters" });
    if (m.t === "signup") {
      if (users[k]) return tx(ws, { t: "auth", ok: 0, err: "That name is taken" });
      const salt = crypto.randomBytes(8).toString("hex");
      users[k] = { n, salt, h: hash(p, salt), w: 0, l: 0, k: 0, a: 0, b: 0 }; save(k, true);
    } else {
      const u = users[k];
      if (!u || u.h !== hash(p, u.salt)) return tx(ws, { t: "auth", ok: 0, err: "Wrong username or password" });
    }
    const old = on.get(k);
    if (old) { tx(old.ws, { t: "kicked" }); endFor(k); on.delete(k); old.ws.close(); }
    st.me = k; on.set(k, { ws, status: "menu", match: null });
    tx(ws, { t: "auth", ok: 1, n: users[k].n }); tx(ws, board()); bcast(plist()); return;
  }
  const me = st.me; if (!me) return;
  const c = on.get(me); if (!c || c.ws !== ws) return;
  if (m.t === "status") { if (m.s === "menu" || m.s === "bot") { c.status = m.s; bcast(plist()); } }
  else if (m.t === "board") tx(ws, board());
  else if (m.t === "invite") { // always delivered, even if the target is mid-match or fighting a bot
    const t = String(m.to || "").toLowerCase();
    if (t === me || !on.has(t)) return tx(ws, { t: "err", msg: "Player is offline" });
    const id = me + ">" + t; const prev = invs.get(id); if (prev) clearTimeout(prev.tm);
    invs.set(id, { tm: setTimeout(() => { invs.delete(id); to(t, { t: "invite_gone", from: nm(me) }); }, 30000) });
    to(t, { t: "invited", from: nm(me) });
  } else if (m.t === "invite_reply") {
    const f = String(m.from || "").toLowerCase(), id = f + ">" + me, iv = invs.get(id);
    if (!iv || !on.has(f)) return;
    clearTimeout(iv.tm); invs.delete(id);
    if (!m.accept) return to(f, { t: "declined", n: nm(me) });
    endFor(me); endFor(f);
    const mt: Match = { id: mid++, a: f, b: me, started: false, done: false };
    matches.set(mt.id, mt); c.match = on.get(f)!.match = mt.id;
    to(f, { t: "match_start", id: mt.id, host: 1, opp: nm(me) });
    to(me, { t: "match_start", id: mt.id, host: 0, opp: nm(f) });
    bcast(plist());
  } else if (m.t === "rel") {
    const mt = c.match != null ? matches.get(c.match) : undefined;
    if (mt) to(mt.a === me ? mt.b : mt.a, { t: "rel", d: m.d });
  } else if (m.t === "started") {
    const mt = c.match != null ? matches.get(c.match) : undefined; if (mt) mt.started = true;
  } else if (m.t === "result") {
    const mt = c.match != null ? matches.get(c.match) : undefined;
    if (!mt || mt.done || mt.id !== m.id || mt.a !== me) return; // host reports
    mt.done = true;
    const P = [mt.a, mt.b], W = m.w === 1 ? 1 : 0, kos = m.kos || [0, 0], dmg = m.dmg || [0, 0];
    P.forEach((k, i) => {
      const u = users[k]; if (!u) return;
      u.k += Math.min(+kos[i] || 0, 3); u.a += Math.min(+dmg[i] || 0, 3000); u.b += Math.min(+dmg[1 - i] || 0, 3000);
      if (i === W) u.w++; else u.l++;
      save(k);
    });
    bcast(board());
  } else if (m.t === "leave") endFor(me);
}

function onClose(ws: Conn, me: string | null) {
  if (!me) return;
  const cur = on.get(me); if (!cur || cur.ws !== ws) return;
  endFor(me); on.delete(me);
  for (const [id, iv] of invs) {
    if (id.startsWith(me + ">")) { clearTimeout(iv.tm); invs.delete(id); to(id.split(">")[1], { t: "invite_gone", from: nm(me) }); }
  }
  bcast(plist());
}

// Clients connect to  wss://<host>/ws
export const ws = api.streamInOut<Msg, Msg>(
  { path: "/ws", expose: true },
  async (stream: StreamInOut<Msg, Msg>) => {
    await ready;
    let open = true;
    const conn: Conn = {
      send: o => { void stream.send(o); },
      close: () => { open = false; try { void stream.close(); } catch { /* already closed */ } },
      isOpen: () => open,
    };
    const st = { me: null as string | null };
    try {
      for await (const m of stream) {
        if (m && typeof m === "object") handle(conn, m, st);
      }
    } catch { /* connection dropped */ }
    finally { open = false; onClose(conn, st.me); }
  },
);

// Used by hosting platforms / uptime checks (replaces the old /health route).
export const health = api.raw({ expose: true, method: "GET", path: "/health" }, (_req, resp) => { resp.end("ok"); });
