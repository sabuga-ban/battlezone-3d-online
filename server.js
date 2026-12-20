// Fire Max - servidor online (Node + ws)
// Etapa A: Battle Royale (salas publicas) + fila 1v1.
// O jogo e o "dono" da fisica; o servidor valida login/ban, calcula o DANO,
// decide quem morreu, quem pegou o item primeiro e repassa tudo aos outros.
'use strict';
const http = require('http');
const { WebSocketServer } = require('ws');

// ---------- armas (espelho da tabela WP do jogo) ----------
const WP = [
  { n: 'UMP',      dmg: 14,  hd: 21,  pel: 1, rate: 0.09,  range: 35 },
  { n: 'DESERT',   dmg: 55,  hd: 200, pel: 1, rate: 0.38,  range: 45 },
  { n: 'SHOTGUN',  dmg: 9,   hd: 50,  pel: 8, rate: 0.85,  range: 16 },
  { n: 'MP40',     dmg: 13,  hd: 20,  pel: 1, rate: 0.075, range: 30 },
  { n: 'AWM',      dmg: 110, hd: 200, pel: 1, rate: 1.4,   range: 90 },
  { n: 'XM8',      dmg: 17,  hd: 26,  pel: 1, rate: 0.085, range: 45 },
  { n: 'MP5',      dmg: 12,  hd: 19,  pel: 1, rate: 0.068, range: 28 },
  { n: 'CARAPINA', dmg: 34,  hd: 80,  pel: 1, rate: 0.22,  range: 55 },
  { n: 'AC80',     dmg: 95,  hd: 200, pel: 1, rate: 1.1,   range: 100 },
];

const HP_MAX = 200;
const BR_MAX = 20;
const VER = ['azul', 'amarelo', 'dourado'];
const num = (v, lo, hi, d = 0) => (Number.isFinite(v) ? Math.min(hi, Math.max(lo, v)) : d);
const int = (v, lo, hi, d = 0) => Math.round(num(+v, lo, hi, d));
const send = (ws, o) => { if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(o)); } catch (e) { /* socket caiu */ } } };

// ---------- dependencias reais (Supabase) ----------
function realDeps(env) {
  const { SUPABASE_URL, SUPABASE_ANON_KEY, FM_SERVER_SECRET } = env;
  const rpc = async (name, args) => {
    const r = await fetch(`${SUPABASE_URL}/rest/v1/rpc/${name}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', apikey: SUPABASE_ANON_KEY, Authorization: `Bearer ${SUPABASE_ANON_KEY}` },
      body: JSON.stringify(args),
    });
    if (!r.ok) throw new Error(`rpc ${name}: ${r.status} ${await r.text()}`);
    return r.json();
  };
  return {
    // confere o token do jogador no Supabase Auth e devolve o id dele
    async verify(token) {
      if (typeof token !== 'string' || token.length < 20 || token.length > 4000) return null;
      const r = await fetch(`${SUPABASE_URL}/auth/v1/user`, { headers: { apikey: SUPABASE_ANON_KEY, Authorization: `Bearer ${token}` } });
      if (!r.ok) return null;
      const u = await r.json();
      return u && u.id ? { id: u.id } : null;
    },
    // perfil confiavel (apelido, selo, ban) vindo do banco
    profile: (userId) => rpc('fm_server_profile', { p_secret: FM_SERVER_SECRET, p_user: userId }),
  };
}

// ---------- servidor ----------
function createServer(deps, opts = {}) {
  const O = Object.assign({ countdownMs: 20000, fullCountdownMs: 3000, joinTimeoutMs: 10000, msgPerSec: 150 }, opts);
  let nextId = 1;           // ids numericos dos jogadores
  let nextPid = 1000000;    // ids de itens criados pelo servidor (nao colidem com os do mapa)
  const rooms = new Set();
  const q1 = [];            // fila 1v1: [{ws}]

  // ===== Battle Royale =====
  class Room {
    constructor() {
      this.phase = 'lobby'; this.players = new Map(); this.taken = new Set();
      this.crates = new Map(); this.cdTimer = null; this.cdEnd = 0; this.seed = 0;
    }
    humans() { return [...this.players.values()]; }
    broadcast(o, except) { for (const p of this.players.values()) if (p !== except) send(p.ws, o); }
    all(o) { this.broadcast(o, null); }

    startCountdown(ms) {
      clearTimeout(this.cdTimer);
      this.cdEnd = Date.now() + ms;
      this.all({ t: 'countdown', ms });
      this.cdTimer = setTimeout(() => this.start(), ms);
    }
    start() {
      if (this.phase !== 'lobby') return;
      this.phase = 'play'; clearTimeout(this.cdTimer);
      this.seed = 1 + Math.floor(Math.random() * 2147483000);
      this.startedAt = Date.now();
      this.all({ t: 'start', seed: this.seed });
    }
    add(p) {
      this.players.set(p.id, p);
      const n = this.players.size;
      if (n >= 2 && this.phase === 'lobby') {
        if (!this.cdTimer) this.startCountdown(O.countdownMs);
        else if (n >= BR_MAX && this.cdEnd - Date.now() > O.fullCountdownMs) this.startCountdown(O.fullCountdownMs);
      }
    }
    remove(p) {
      if (!this.players.delete(p.id)) return;
      if (p.alive && this.phase === 'play') { p.alive = false; }
      this.broadcast({ t: 'left', id: p.id });
      if (this.players.size === 0) { clearTimeout(this.cdTimer); rooms.delete(this); }
    }

    // unico lugar onde alguem morre: o servidor decide quem recebe o abate
    eliminate(victim, claimedBy) {
      if (!victim.alive) return;
      victim.alive = false;
      let by = 0;
      const ld = victim.lastDmg;
      if (ld && Date.now() - ld.t < 20000 && this.players.has(ld.by) && ld.by !== victim.id) by = ld.by;
      if (by) { const k = this.players.get(by); k.kills++; }
      this.all({ t: 'kill', id: victim.id, by });
    }

    hit(att, m) {
      if (this.phase !== 'play' || !att.alive) return;
      const tgt = this.players.get(int(m.id, 0, 1e9));
      const w = WP[int(m.w, -1, 99, -1)];
      if (!tgt || tgt === att || !tgt.alive || !w) return;
      const n = int(m.n, 0, 8), hn = int(m.hn, 0, 8);
      if (n + hn < 1 || n + hn > w.pel) return;
      const now = Date.now();
      const key = `${tgt.id}:${m.w}`;
      if (att.lastHit[key] && now - att.lastHit[key] < w.rate * 1000 * 0.6) return;   // cadencia impossivel
      att.lastHit[key] = now;
      const dist = Math.hypot(att.x - tgt.x, att.y - tgt.y, att.z - tgt.z);
      if (dist > w.range * 1.5 + 12) return;                                          // longe demais pra essa arma
      const raw = n * w.dmg + hn * w.hd;
      const d = Math.max(1, Math.round(raw * (1 - 0.3 * (tgt.vest ? 1 : 0))));
      tgt.hp = Math.max(0, tgt.hp - d);
      tgt.lastDmg = { by: att.id, t: now };
      att.damage += d; if (hn > 0) att.headshots += hn;
      this.all({ t: 'dmg', id: tgt.id, d, hp: tgt.hp, by: att.id, hs: hn > 0 });
      if (tgt.hp <= 0) this.eliminate(tgt, att.id);
    }

    loot(p, m) {
      if (p.alive || p.crated || this.phase !== 'play') return;
      p.crated = true;
      const w = (Array.isArray(m.w) ? m.w : []).slice(0, 2).map((x) => ({ i: int(x && x.i, -1, 99, -1), am: int(x && x.am, 0, 999) }));
      const res = (Array.isArray(m.res) ? m.res : []).slice(0, 8).map((x) => int(x, 0, 9999));
      const pid = nextPid++;
      this.crates.set(pid, { claimed: new Set() });
      this.all({ t: 'crate', x: p.x, z: p.z, y: p.y, w, res, kit: int(m.kit, 0, 5), ice: int(m.ice, 0, 99), vest: m.vest ? 1 : 0, helm: m.helm ? 1 : 0, pid, by: p.id });
    }
  }

  function findRoom() {
    for (const r of rooms) if (r.phase === 'lobby' && r.players.size < BR_MAX) return r;
    const r = new Room(); rooms.add(r); return r;
  }

  const userConn = new Map();   // userId -> ws do BR (um jogo por conta)

  async function joinBR(ws, m) {
    const u = await deps.verify(m.token);
    if (!u) { send(ws, { t: 'kicked' }); return ws.close(); }
    const prof = await deps.profile(u.id);
    if (!prof || prof.banned) { send(ws, { t: 'banned' }); return ws.close(); }
    const old = userConn.get(u.id);
    if (old && old !== ws) { send(old, { t: 'kicked' }); try { old.close(); } catch (e) { /* ok */ } }
    userConn.set(u.id, ws);
    const room = findRoom();
    const skin = m.skin && typeof m.skin === 'object' && JSON.stringify(m.skin).length < 2000 ? m.skin : null;
    const ver = VER.includes(prof.verified) ? prof.verified : null;
    const p = { id: nextId++, ws, userId: u.id, pid: prof.player_id || null, nick: String(prof.nick || m.n || 'Jogador').slice(0, 20), skin, ver,
      x: 0, y: 0, z: 0, hp: HP_MAX, alive: true, kills: 0, damage: 0, headshots: 0, vest: 0, helm: 0, lastHit: {}, lastHeal: 0, watching: 0 };
    ws.ctx = { kind: 'br', room, p, userId: u.id };
    const others = room.humans().map((o) => ({ id: o.id, n: o.nick, skin: o.skin, pid: o.pid, ver: o.ver }));
    send(ws, { t: 'welcome', id: p.id, players: others, cd: room.cdTimer ? Math.max(0, room.cdEnd - Date.now()) : 0, you: { ver, owner: false } });
    room.add(p);
    room.broadcast({ t: 'joined', id: p.id, n: p.nick, skin: p.skin, pid: p.pid, ver }, p);
  }

  function watchers(room, target) {
    const l = room.humans().filter((x) => x.watching === target.id).map((x) => ({ n: x.nick }));
    send(target.ws, { t: 'watchers', l });
  }

  function onBR(ws, m) {
    const { room, p } = ws.ctx;
    switch (m.t) {
      case 's': {
        const x = +m.x, y = +m.y, z = +m.z;
        if (![x, y, z].every((v) => Number.isFinite(v) && Math.abs(v) < 5000)) return;
        p.x = x; p.y = y; p.z = z;
        room.broadcast({ t: 's', id: p.id, x, y, z, r: num(+m.r, -10, 10), a: int(m.a, 0, 15), w: int(m.w, -1, 99, -1), cy: num(+m.cy, -10, 10), cp: num(+m.cp, -10, 10) }, p);
        break;
      }
      case 'shot': {
        if (!Array.isArray(m.o) || !Array.isArray(m.d) || m.o.length !== 3 || m.d.length !== 3) return;
        const o = m.o.map((v) => num(+v, -5000, 5000)), d = m.d.map((v) => num(+v, -5000, 5000));
        room.broadcast({ t: 'shot', id: p.id, w: int(m.w, -1, 99, -1), o, d }, p);
        break;
      }
      case 'hit': room.hit(p, m); break;
      case 'dead': room.eliminate(p, 0); break;
      case 'loot': room.loot(p, m); break;
      case 'armor': p.vest = m.v ? 1 : 0; p.helm = m.h ? 1 : 0; break;
      case 'heal': {
        const now = Date.now();
        if (p.alive && now - p.lastHeal > 2500) { p.lastHeal = now; p.hp = Math.min(HP_MAX, p.hp + int(m.v, 0, 100)); }
        break;
      }
      case 'em': room.broadcast({ t: 'em', id: p.id, e: int(m.e, -1, 99, -1) }, p); break;
      case 'i': room.broadcast({ t: 'i', x: num(+m.x, -5000, 5000), z: num(+m.z, -5000, 5000), y: num(+m.y, -20, 20), b: int(m.b, 0, 1e9) }, p); break;
      case 'take': {
        if (room.phase !== 'play' || !p.alive) return;
        const id = int(m.id, 0, 1e9, -1);
        if (id < 0 || room.taken.has(id)) return;
        room.taken.add(id);
        room.all({ t: 'took', id, by: p.id });
        break;
      }
      case 'drop': {
        if (room.phase !== 'play' || !p.alive) return;
        const pid = nextPid++;
        room.all({ t: 'drop', k: String(m.k || '').slice(0, 12), i: int(m.i, -1, 99, -1), n: int(m.n, 0, 999), am: int(m.am, 0, 999),
          x: num(+m.x, -5000, 5000), z: num(+m.z, -5000, 5000), y: num(+m.y, -20, 200), pid });
        break;
      }
      case 'ctake': {
        const c = room.crates.get(int(m.pid, 0, 1e9, -1));
        if (!c || room.phase !== 'play' || !p.alive || !Array.isArray(m.items)) return;
        const got = [];
        for (const it of m.items.slice(0, 12)) {
          const k = `${String(it.k).slice(0, 8)}:${int(it.i, -1, 99, -1)}:${int(it.n, 0, 999)}`;
          if (c.claimed.has(k)) continue;
          c.claimed.add(k);
          got.push({ k: String(it.k).slice(0, 8), i: int(it.i, -1, 99, -1), n: int(it.n, 0, 999) });
        }
        room.all({ t: 'ctook', pid: int(m.pid, 0, 1e9), by: p.id, got });
        break;
      }
      case 'watch': {
        const prev = room.players.get(p.watching);
        p.watching = int(m.id, 0, 1e9);
        if (prev) watchers(room, prev);
        const tg = room.players.get(p.watching);
        if (tg) watchers(room, tg);
        break;
      }
      case 'react': {
        const tg = room.players.get(p.watching);
        if (tg) send(tg.ws, { t: 'react', e: int(m.e, 0, 3), n: p.nick });
        break;
      }
      case 'cr_start': send(ws, { t: 'cr_err' }); break;   // salas personalizadas: etapa do social
      default: break;
    }
  }

  // ===== 1v1 =====
  const q1Remove = (ws) => { const i = q1.findIndex((x) => x.ws === ws); if (i >= 0) q1.splice(i, 1); };
  const q1Count = () => q1.forEach((x) => send(x.ws, { t: 'q1n', n: q1.length }));
  function onQ1Join(ws) {
    q1Remove(ws);
    ws.ctx = { kind: 'q1', opp: null };
    const other = q1.shift();
    if (other && other.ws.readyState === 1) {
      other.ws.ctx.opp = ws; ws.ctx.opp = other.ws;
      send(other.ws, { t: 'q1p', host: true });
      send(ws, { t: 'q1p', host: false });
    } else q1.push({ ws });
    q1Count();
  }
  function q1Leave(ws) {
    q1Remove(ws);
    const opp = ws.ctx && ws.ctx.opp;
    if (opp) { send(opp, { t: 'q1x' }); if (opp.ctx) opp.ctx.opp = null; ws.ctx.opp = null; }
    q1Count();
  }

  // ===== conexoes =====
  const server = http.createServer((req, res) => {
    if (req.url === '/healthz') { res.writeHead(200); return res.end('ok'); }
    res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('Fire Max server online');
  });
  const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

  wss.on('connection', (ws) => {
    ws.isAlive = true; ws.ctx = null; ws.cnt = 0; ws.strikes = 0;
    ws.on('pong', () => { ws.isAlive = true; });
    const joinTimer = setTimeout(() => { if (!ws.ctx) ws.close(); }, O.joinTimeoutMs);
    const rate = setInterval(() => { ws.strikes = ws.cnt > O.msgPerSec ? ws.strikes + 1 : 0; ws.cnt = 0; if (ws.strikes >= 3) ws.close(); }, 1000);

    ws.on('message', (raw) => {
      ws.cnt++;
      let m; try { m = JSON.parse(raw); } catch (e) { return; }
      if (!m || typeof m.t !== 'string') return;
      try {
        if (!ws.ctx) {
          if (m.t === 'join') { ws.ctx = { kind: 'pending' }; joinBR(ws, m).catch(() => { send(ws, { t: 'kicked' }); ws.close(); }); }
          else if (m.t === 'q1') onQ1Join(ws);
          else if (m.t === 'cs_join') send(ws, { t: 'cs_fail', why: 'indisponivel' });
          return;
        }
        if (ws.ctx.kind === 'br') onBR(ws, m);
        else if (ws.ctx.kind === 'q1') {
          if (m.t === 'm' && ws.ctx.opp) send(ws.ctx.opp, { t: 'm', p: m.p });
          else if (m.t === 'q1c') q1Leave(ws);
        }
      } catch (e) { console.error('erro msg', m.t, e.message); }
    });

    ws.on('close', () => {
      clearTimeout(joinTimer); clearInterval(rate);
      if (!ws.ctx) return;
      if (ws.ctx.kind === 'br') {
        const { room, p, userId } = ws.ctx;
        if (userConn.get(userId) === ws) userConn.delete(userId);
        if (room.phase === 'play' && p.alive) room.eliminate(p, 0);
        room.remove(p);
      } else if (ws.ctx.kind === 'q1') q1Leave(ws);
    });
    ws.on('error', () => {});
  });

  const beat = setInterval(() => {
    wss.clients.forEach((ws) => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; try { ws.ping(); } catch (e) { /* ok */ } });
  }, 25000);
  wss.on('close', () => clearInterval(beat));

  return { server, wss, rooms, close: () => { clearInterval(beat); wss.clients.forEach((c) => c.terminate()); rooms.forEach((r) => clearTimeout(r.cdTimer)); server.close(); } };
}

module.exports = { createServer, realDeps, WP };

if (require.main === module) {
  const need = ['SUPABASE_URL', 'SUPABASE_ANON_KEY', 'FM_SERVER_SECRET'].filter((k) => !process.env[k]);
  if (need.length) { console.error('Faltam variaveis de ambiente: ' + need.join(', ')); process.exit(1); }
  const PORT = process.env.PORT || 10000;
  const app = createServer(realDeps(process.env));
  app.server.listen(PORT, () => console.log(`Fire Max server ouvindo na porta ${PORT}`));
}
