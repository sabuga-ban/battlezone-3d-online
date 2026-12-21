// Fire Max - servidor online v3 (Node + ws)
// BR (salas publicas e personalizadas) + 1v1 + Contra Squad + Squad + Chat (squad/global/guilda).
// O jogo e o "dono" da fisica; o servidor valida login/ban, calcula o DANO,
// decide quem morreu, quem pegou o item primeiro e repassa tudo aos outros.
'use strict';
const http = require('http');
const crypto = require('crypto');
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

// ---------- regras do jogo espelhadas (mochila, zona, movimento) ----------
const MAG = [30, 7, 5, 32, 5, 30, 30, 15, 6];            // pente por arma
const RES = [270, 63, 35, 256, 25, 240, 240, 90, 30];    // reserva maxima por arma
const AMP = [30, 14, 10, 32, 5, 30, 30, 15, 6];          // municao por pacote
const AW = [0.4, 1, 2, 0.4, 2, 0.4, 0.4, 0.5, 2];       // peso da municao
const BAGCAP = 400;
const MAP_ITEMS = 5000;                                   // ids de itens do mapa (os do servidor comecam em 1.000.000)
const ZONE_R = [125, 75, 48, 28, 14, 4];
const V_H = 16, V_UP = 14, V_DOWN = 60, POS_SLACK = 4;    // limites de movimento (m/s e folga em m)
const HP_MAX = 200;
const BR_MAX = 20;
const SQ_MAX = 4;
const VER = ['azul', 'amarelo', 'dourado'];
const SLOTS = ['h', 'm', 'b', 'c', 't'];
const num = (v, lo, hi, d = 0) => (Number.isFinite(v) ? Math.min(hi, Math.max(lo, v)) : d);
const int = (v, lo, hi, d = 0) => Math.round(num(+v, lo, hi, d));
const send = (ws, o) => { if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(o)); } catch (e) { /* socket caiu */ } } };
const cleanMsg = (s) => String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 100);
const rid = (n) => crypto.randomBytes(n).toString('hex');
const roomCode = () => { const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let s = ''; for (let i = 0; i < 6; i++) s += A[crypto.randomInt(A.length)]; return s; };

// ---------- dependencias reais (Supabase) ----------
function realDeps(env) {
  const { SUPABASE_URL, SUPABASE_ANON_KEY, FM_SERVER_SECRET } = env;
  const sig = () => (typeof AbortSignal !== 'undefined' && AbortSignal.timeout ? AbortSignal.timeout(8000) : undefined);
  const rpc = async (name, args) => {
    const r = await fetch(`${SUPABASE_URL}/rest/v1/rpc/${name}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', apikey: SUPABASE_ANON_KEY, Authorization: `Bearer ${SUPABASE_ANON_KEY}` },
      body: JSON.stringify(args),
      signal: sig(),
    });
    if (!r.ok) throw new Error(`rpc ${name}: ${r.status} ${await r.text()}`);
    return r.json();
  };
  return {
    // confere o token do jogador no Supabase Auth e devolve o id dele
    async verify(token) {
      if (typeof token !== 'string' || token.length < 20 || token.length > 4000) return null;
      const r = await fetch(`${SUPABASE_URL}/auth/v1/user`, { headers: { apikey: SUPABASE_ANON_KEY, Authorization: `Bearer ${token}` }, signal: sig() });
      if (!r.ok) return null;
      const u = await r.json();
      return u && u.id ? { id: u.id } : null;
    },
    // perfil confiavel (apelido, selo, ban) vindo do banco
    profile: (userId) => rpc('fm_server_profile', { p_secret: FM_SERVER_SECRET, p_user: userId }),
    // perfil + roupa + guilda + amigos (squad/chat)
    social: (userId) => rpc('fm_server_social', { p_secret: FM_SERVER_SECRET, p_user: userId }),
    // resultado da partida decidido pelo servidor: acha a sessao aberta pelo jogo (match_begin) e fecha com os numeros do servidor.
    // So liga com FM_SERVER_MATCH=1 (depois de aplicar a migracao no banco).
    matchEnd: env.FM_SERVER_MATCH === '1'
      ? async (userId, r) => {
          const sid = await rpc('fm_server_session', { p_secret: FM_SERVER_SECRET, p_user: userId, p_mode: r.mode });
          if (!sid) return null;                           // jogador sem sessao (offline/sem login): nada a fechar
          return rpc('fm_server_result', { p_secret: FM_SERVER_SECRET, p_user: userId, p_session: sid, p_mode: r.mode, p_placement: r.placement,
            p_won: r.won, p_kills: r.kills, p_damage: r.damage, p_headshots: r.headshots, p_total: r.total });
        }
      : null,
  };
}

// ---------- servidor ----------
function createServer(deps, opts = {}) {
  const O = Object.assign({ countdownMs: 20000, fullCountdownMs: 3000, joinTimeoutMs: 10000, msgPerSec: 150, csGroupWaitMs: 30000, csPendingMs: 25000 }, opts);
  let nextId = 1;           // ids numericos dos jogadores
  let nextPid = 1000000;    // ids de itens criados pelo servidor (nao colidem com os do mapa)
  let nextSid = 1;          // ids de squad
  const rooms = new Set();
  const privRooms = new Map();   // codigo -> { room, allowed:Set(userId), host:userId }
  const csMatches = new Set();
  const csGroups = [];           // fila Contra Squad: { size, members:[{ws,p}], t0 }
  const csPending = new Map();   // qid -> { squad, need:Set, joined:Map, timer }
  const q1 = [];                 // fila 1v1: [{ws}]
  const userConn = new Map();    // userId -> ws de jogo (um jogo por conta)

  // perfil do jogador: tenta o perfil completo; se a funcao nova nao existir, cai no perfil basico
  async function loadProfile(userId) {
    if (deps.social) { try { const r = await deps.social(userId); if (r) return r; } catch (e) { if (!deps.profile) throw e; } }
    const p = await deps.profile(userId);
    return p ? Object.assign({ equipped: {}, friends: [], gid: null, tag: null }, p) : null;
  }

  // ===== regras comuns de combate (BR e Contra Squad) =====
  class Arena {
    constructor() { this.players = new Map(); this.phase = 'lobby'; }
    humans() { return [...this.players.values()]; }
    broadcast(o, except) { for (const p of this.players.values()) if (p !== except) send(p.ws, o); }
    all(o) { this.broadcast(o, null); }

    // unico lugar onde alguem morre: o servidor decide quem recebe o abate
    eliminate(victim) {
      if (!victim.alive) return;
      victim.alive = false;
      let by = 0;
      const ld = victim.lastDmg;
      if (ld && Date.now() - ld.t < 20000 && this.players.has(ld.by) && ld.by !== victim.id) by = ld.by;
      if (by) { const k = this.players.get(by); k.kills++; }
      this.all({ t: 'kill', id: victim.id, by });
      this.afterElim(victim);
    }
    afterElim() { /* sobrescrito */ }

    // manda o resultado do jogador ao banco (uma vez so). Falha de rede so entra no log.
    report(p, r) {
      if (p.reported || !deps.matchEnd) return;
      p.reported = true;
      Promise.resolve().then(() => deps.matchEnd(p.userId, r)).catch((e) => console.error('matchEnd', p.userId, e && e.message));
    }

    // analise estatistica: nao bane sozinha, so registra para voce revisar
    suspect(p, why) { if (!p.warned) { p.warned = true; console.warn(`suspeito (${why}): ${p.nick} [${p.userId}] hits=${p.hits} hs=${p.hsHits} mov=${p.flags}`); } }

    hit(att, m) {
      if (this.phase !== 'play' || !att.alive) return;
      const tgt = this.players.get(int(m.id, 0, 1e9));
      const w = WP[int(m.w, -1, 99, -1)];
      if (!tgt || tgt === att || !tgt.alive || !w) return;
      if (this.isCS && tgt.team === att.team) return;                                  // sem fogo amigo
      const n = int(m.n, 0, 8), hn = int(m.hn, 0, 8);
      if (n + hn < 1 || n + hn > w.pel) return;
      const now = Date.now();
      const wi = int(m.w, -1, 99, -1);
      const st = att.shotT[wi] || (att.shotT[wi] = { t: 0, n: 0 });
      if (now - st.t < 60) { if (++st.n > 4) return; }                                 // mesmo disparo atingindo varios alvos
      else if (now - st.t < w.rate * 1000 * 0.6) return;                               // cadencia global impossivel
      else { st.t = now; st.n = 1; }
      const key = `${tgt.id}:${m.w}`;
      if (att.lastHit[key] && now - att.lastHit[key] < w.rate * 1000 * 0.6) return;   // cadencia impossivel
      att.lastHit[key] = now;
      const dist = Math.hypot(att.x - tgt.x, att.y - tgt.y, att.z - tgt.z);
      if (dist > w.range * 1.5 + 12) return;                                          // longe demais pra essa arma
      // o cliente manda 'hit' antes do 'shot' do mesmo disparo: guarda e resolve quando o rastro chegar
      att.pending.push({ tgt, wi, n, hn, t: now });
      if (att.pending.length > 8) att.pending.shift();
    }

    // chega o 'shot' (origem o, ponto de impacto d): confere se o rastro realmente acabou no alvo
    resolveShot(att, wi, o, d) {
      const list = att.pending; att.pending = [];
      const now = Date.now();
      const w = WP[wi];
      if (!list.length || !w) return;
      if (Math.hypot(o[0] - att.x, o[2] - att.z) > 6) return;                       // origem do tiro longe de onde o jogador esta
      for (const h of list) {
        if (h.wi !== wi || now - h.t > 400 || !h.tgt.alive) continue;
        const tgt = h.tgt;
        if (w.pel === 1) {                                                          // arma de 1 projetil: o impacto tem que estar no corpo do alvo
          const dh = Math.hypot(d[0] - tgt.x, d[2] - tgt.z);
          if (dh > 2.5 || d[1] < tgt.y - 1 || d[1] > tgt.y + 3) continue;
        } else {                                                                     // espingarda: o ultimo chumbo pode ter errado; confere so o alcance real da origem
          if (Math.hypot(o[0] - tgt.x, o[1] - tgt.y, o[2] - tgt.z) > w.range * 1.5 + 6) continue;
        }
        const raw = h.n * w.dmg + h.hn * w.hd;
        const dmg = Math.max(1, Math.round(raw * (1 - 0.3 * (tgt.vest ? 1 : 0))));
        tgt.hp = Math.max(0, tgt.hp - dmg);
        tgt.lastDmg = { by: att.id, t: now };
        att.damage += dmg; if (h.hn > 0) att.headshots += h.hn;
        att.hits += h.n + h.hn; att.hsHits += h.hn;
        if (att.hits >= 30 && att.hsHits / att.hits > 0.8) this.suspect(att, 'headshots demais');
        this.all({ t: 'dmg', id: tgt.id, d: dmg, hp: tgt.hp, by: att.id, hs: h.hn > 0 });
        if (tgt.hp <= 0) this.eliminate(tgt);
      }
    }
  }

  const mkPlayer = (ws, userId, prof, m) => {
    const skin = m && m.skin && typeof m.skin === 'object' && JSON.stringify(m.skin).length < 2000 ? m.skin : null;
    const ver = VER.includes(prof.verified) ? prof.verified : null;
    return { id: nextId++, ws, userId, pid: prof.player_id || null, nick: String(prof.nick || (m && m.n) || 'Jogador').slice(0, 20), skin, ver,
      x: 0, y: 0, z: 0, hp: HP_MAX, alive: true, kills: 0, damage: 0, headshots: 0, vest: 0, helm: 0, lastHit: {}, lastHeal: 0, watching: 0,
      held: 0, heals: 0, lastTake: 0, lastDrop: 0, hasPos: false, sT: 0, shotT: {}, flags: 0,
      pending: [], hits: 0, hsHits: 0, reported: false, warned: false };
  };

  // ===== Battle Royale =====
  class Room extends Arena {
    constructor(priv) {
      super();
      this.priv = priv || null;    // { code, host:userId } em salas personalizadas
      this.taken = new Set(); this.crates = new Map(); this.drops = new Map(); this.cdTimer = null; this.cdEnd = 0; this.seed = 0; this.zoneTimer = null;
    }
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
      this.startCount = this.players.size;
      for (const p of this.players.values()) p.hasPos = false;      // o aviao/queda reposiciona todo mundo
      this.zoneTimer = setInterval(() => this.zoneTick(), 1000);
      this.all({ t: 'start', seed: this.seed });
    }
    // colocacao entre os jogadores reais: quem morre agora fica na posicao (vivos + 1); o ultimo vivo vence
    afterElim(victim) {
      if (this.phase !== 'play' || this.startCount < 2) return;
      const alive = this.humans().filter((x) => x.alive);
      // o banco pontua por posicao numa sala de 10: reescala (numa sala de 2, o 2o nao pode contar como 'top 3')
      const res = (p, placement, won) => ({ mode: 'br', kills: p.kills, placement: won ? 1 : Math.max(2, Math.ceil(placement * 10 / this.startCount)), won, damage: p.damage, headshots: p.headshots, total: this.startCount });
      if (Date.now() - this.startedAt < 45000) return;                 // partida relampago (combinada entre contas) nao vale ranking
      this.report(victim, res(victim, alive.length + 1, false));
      if (alive.length === 1) this.report(alive[0], res(alive[0], 1, true));
    }
    // mesma formula da zona do jogo (centro e raio saem da semente e do tempo)
    zone() {
      const s = Math.abs(this.seed) | 0;
      const t = Math.max(0, (Date.now() - this.startedAt) / 1000 - 12);
      const n = Math.min(5, (t / 45) | 0), f = n < 5 ? Math.max(0, ((t % 45) - 30) / 15) : 0;
      const r = ZONE_R[n] + ((ZONE_R[n + 1] === undefined ? 4 : ZONE_R[n + 1]) - ZONE_R[n]) * f, q = Math.min(1, n + f);
      return { n, r, cx: ((s % 50) - 25) * q, cz: (((s >> 6) % 50) - 25) * q };
    }
    // dano da zona decidido aqui: quem trapaceia ignorando a zona no cliente ainda morre no servidor
    zoneTick() {
      if (this.phase !== 'play') return;
      const { n, r, cx, cz } = this.zone();
      for (const p of [...this.players.values()]) {
        if (!p.alive || !p.hasPos) continue;
        if (Math.hypot(p.x - cx, p.z - cz) <= r) continue;
        p.hp = Math.max(0, p.hp - (3 + n * 2));
        this.all({ t: 'dmg', id: p.id, d: 0, hp: p.hp, by: 0, hs: false });   // d:0 so atualiza a vida; o cliente ja aplica o dano da zona sozinho
        if (p.hp <= 0) this.eliminate(p);
      }
    }
    add(p) {
      this.players.set(p.id, p);
      if (this.priv) return;       // sala personalizada: so o dono inicia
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
      if (this.players.size === 0) {
        clearTimeout(this.cdTimer); clearInterval(this.zoneTimer); rooms.delete(this);
        if (this.priv) privRooms.delete(this.priv.code);
      }
    }
    loot(p, m) {
      if (p.alive || p.crated || this.phase !== 'play') return;
      p.crated = true;
      // limpa o que o cliente diz que tinha: pente <= pente da arma, reserva <= limite da arma e da mochila
      const w = [];
      for (const x of (Array.isArray(m.w) ? m.w : []).slice(0, 2)) {
        const i = int(x && x.i, -1, 99, -1);
        if (i < 0 || i >= WP.length || w.some((y) => y.i === i)) w.push({ i: -1, am: 0 });
        else w.push({ i, am: int(x && x.am, 0, MAG[i]) });
      }
      const res = [];
      let weight = 0;
      for (let i = 0; i < WP.length; i++) {
        const raw = Array.isArray(m.res) ? int(m.res[i], 0, 9999) : 0;
        const n = Math.max(0, Math.min(raw, RES[i], Math.floor((BAGCAP - weight) / AW[i])));
        weight += n * AW[i]; res.push(n);
      }
      let kit = int(m.kit, 0, 5), ice = int(m.ice, 0, 5);
      let vest = m.vest ? 1 : 0, helm = m.helm ? 1 : 0;
      // orcamento de itens: cada arma, pacote de municao, kit, gelo e peca de armadura precisa ter sido pego antes
      const units = () => w.filter((x) => x.i >= 0).length + res.reduce((a, n, i) => a + Math.ceil(n / AMP[i]), 0) + kit + ice + vest + helm;
      const budget = p.held + p.kills;
      while (units() > budget) {                       // corta o excesso, do menos para o mais importante
        if (helm) helm = 0;
        else if (vest) vest = 0;
        else if (ice > 0) ice--;
        else if (kit > 0) kit--;
        else {
          const i = res.findIndex((n) => n > 0);
          if (i >= 0) res[i] = Math.max(0, res[i] - AMP[i]);
          else { const k = w.findLastIndex((x) => x.i >= 0); if (k < 0) break; w[k] = { i: -1, am: 0 }; }
        }
      }
      const pid = nextPid++;
      this.crates.set(pid, { w: w.map((x) => x.i), res: res.slice(), kit, ice, vest, helm });
      this.all({ t: 'crate', x: p.x, z: p.z, y: p.y, w, res, kit, ice, vest, helm, pid, by: p.id });
    }
  }

  function findRoom() {
    for (const r of rooms) if (!r.priv && r.phase === 'lobby' && r.players.size < BR_MAX) return r;
    const r = new Room(); rooms.add(r); return r;
  }

  // dono da conexao de jogo: derruba a anterior da mesma conta
  function claimUser(userId, ws) {
    const old = userConn.get(userId);
    if (old && old !== ws) { send(old, { t: 'kicked' }); try { old.close(); } catch (e) { /* ok */ } }
    userConn.set(userId, ws);
  }

  async function joinBR(ws, m) {
    const u = await deps.verify(m.token);
    if (!u) { send(ws, { t: 'kicked' }); return ws.close(); }
    const prof = await loadProfile(u.id);
    if (!prof || prof.banned) { send(ws, { t: 'banned' }); return ws.close(); }
    if (ws.readyState !== 1) return;
    let room, host = false;
    const code = m.code ? String(m.code).toUpperCase().slice(0, 12) : null;
    if (code) {
      const pr = privRooms.get(code);
      if (!pr || !pr.allowed.has(u.id) || pr.room.phase !== 'lobby') { send(ws, { t: 'cr_err' }); return ws.close(); }
      room = pr.room; host = pr.host === u.id;
    }
    claimUser(u.id, ws);
    if (!room) room = findRoom();
    const p = mkPlayer(ws, u.id, prof, m);
    ws.ctx = { kind: 'br', room, p, userId: u.id };
    const others = room.humans().map((o) => ({ id: o.id, n: o.nick, skin: o.skin, pid: o.pid, ver: o.ver }));
    send(ws, { t: 'welcome', id: p.id, players: others, cd: room.cdTimer ? Math.max(0, room.cdEnd - Date.now()) : 0, you: { ver: p.ver, owner: false },
      priv: room.priv ? { code: room.priv.code, host } : undefined });
    room.add(p);
    room.broadcast({ t: 'joined', id: p.id, n: p.nick, skin: p.skin, pid: p.pid, ver: p.ver }, p);
  }

  function watchers(room, target) {
    const l = room.humans().filter((x) => x.watching === target.id).map((x) => ({ n: x.nick }));
    send(target.ws, { t: 'watchers', l });
  }

  // mensagens de jogo (BR e Contra Squad compartilham quase tudo)
  function onGame(ws, m) {
    const { room, p } = ws.ctx;
    switch (m.t) {
      case 's': {
        const x = +m.x, y = +m.y, z = +m.z;
        if (![x, y, z].every((v) => Number.isFinite(v) && Math.abs(v) < 5000)) return;
        const now = Date.now();
        if (room.phase === 'play' && p.hasPos && p.alive) {
          // so confere durante a partida; usa o tempo desde a ultima posicao ACEITA (assim lag nao pune ninguem)
          const dt = Math.max(0.05, (now - p.sT) / 1000);
          const dh = Math.hypot(x - p.x, z - p.z), dy = y - p.y;
          if (dh > V_H * dt + POS_SLACK || dy > V_UP * dt + POS_SLACK || -dy > V_DOWN * dt + POS_SLACK) { if (++p.flags >= 20) room.suspect(p, 'movimento impossivel'); return; }
        }
        p.x = x; p.y = y; p.z = z; p.hasPos = true; p.sT = now;
        room.broadcast({ t: 's', id: p.id, x, y, z, r: num(+m.r, -10, 10), a: int(m.a, 0, 15), w: int(m.w, -1, 99, -1), cy: num(+m.cy, -10, 10), cp: num(+m.cp, -10, 10) }, p);
        break;
      }
      case 'shot': {
        if (!Array.isArray(m.o) || !Array.isArray(m.d) || m.o.length !== 3 || m.d.length !== 3) return;
        const o = m.o.map((v) => num(+v, -5000, 5000)), d = m.d.map((v) => num(+v, -5000, 5000));
        const wsh = int(m.w, -1, 99, -1);
        room.broadcast({ t: 'shot', id: p.id, w: wsh, o, d }, p);
        room.resolveShot(p, wsh, o, d);
        break;
      }
      case 'hit': room.hit(p, m); break;
      case 'dead': if (room.phase === 'play') room.eliminate(p); break;
      case 'armor': {
        let v = m.v ? 1 : 0, h = m.h ? 1 : 0;
        if (!room.isCS) { while (v + h > p.held) { if (h) h = 0; else v = 0; } }   // no BR a armadura vem de itens pegos
        p.vest = v; p.helm = h;
        break;
      }
      case 'heal': {
        const now = Date.now();
        // kits possiveis = itens pegos + abates (cada abate da 1 kit) + 1 de folga; o uso leva 4s no cliente
        if (p.alive && now - p.lastHeal > 3500 && p.heals < p.held + p.kills + 1) { p.lastHeal = now; p.heals++; p.hp = Math.min(HP_MAX, p.hp + Math.min(100, int(m.v, 0, 100))); }
        break;
      }
      case 'em': room.broadcast({ t: 'em', id: p.id, e: int(m.e, -1, 99, -1) }, p); break;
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
      case 'cr_start': {
        if (room.priv && room.priv.host === p.userId && room.phase === 'lobby') room.start();
        else send(ws, { t: 'cr_err' });
        break;
      }
      default: break;
    }
    if (room.isCS) return;
    // abaixo: so Battle Royale (itens e loot)
    switch (m.t) {
      case 'loot': room.loot(p, m); break;
      case 'i': room.broadcast({ t: 'i', x: num(+m.x, -5000, 5000), z: num(+m.z, -5000, 5000), y: num(+m.y, -20, 20), b: int(m.b, 0, 1e9) }, p); break;
      case 'take': {
        if (room.phase !== 'play' || !p.alive) return;
        const id = int(m.id, 0, 1e9, -1);
        const now = Date.now();
        if (id < 0 || room.taken.has(id) || now - p.lastTake < 120 || p.held >= 60) return;
        const dr = room.drops.get(id);
        if (dr) room.drops.delete(id);
        else if (id >= MAP_ITEMS) return;                    // id que nao existe no mapa nem foi dropado
        p.lastTake = now;
        room.taken.add(id);
        p.held++;
        room.all({ t: 'took', id, by: p.id });
        break;
      }
      case 'drop': {
        if (room.phase !== 'play' || !p.alive) return;
        const now = Date.now();
        if (p.held < 1 || now - p.lastDrop < 150) return;   // so larga o que pegou antes
        const k = String(m.k || '');
        if (!['w', 'am', 'kit', 'ice', 'vest', 'helm'].includes(k)) return;
        const i = int(m.i, -1, 99, -1);
        if ((k === 'w' || k === 'am') && (i < 0 || i >= WP.length)) return;
        const n = k === 'am' ? int(m.n, 1, AMP[i]) : k === 'kit' || k === 'ice' ? 1 : 0;
        const am = k === 'w' ? int(m.am, 0, MAG[i]) : 0;
        p.lastDrop = now; p.held--;
        const pid = nextPid++;
        room.drops.set(pid, { k, i, n, am });
        room.all({ t: 'drop', k, i, n, am,
          x: num(+m.x, -5000, 5000), z: num(+m.z, -5000, 5000), y: num(+m.y, -20, 200), pid });
        break;
      }
      case 'ctake': {
        const pid = int(m.pid, 0, 1e9, -1);
        const c = room.crates.get(pid);
        if (!c || room.phase !== 'play' || !p.alive || !Array.isArray(m.items)) return;
        const got = [];
        for (const it of m.items.slice(0, 12)) {
          const k = String(it && it.k).slice(0, 8);
          const i = int(it && it.i, -1, 99, -1);
          if (k === 'w') { if (c.w[i] === undefined || c.w[i] < 0) continue; c.w[i] = -1; got.push({ k, i, n: 1 }); }
          else if (k === 'r') { const n = Math.min(int(it.n, 0, 999), c.res[i] || 0); if (n < 1) continue; c.res[i] -= n; got.push({ k, i, n }); }
          else if (k === 'kit' || k === 'ice') { const n = Math.min(int(it.n, 0, 999), c[k]); if (n < 1) continue; c[k] -= n; got.push({ k, i: -1, n }); }
          else if (k === 'vest' || k === 'helm') { if (!c[k]) continue; c[k] = 0; got.push({ k, i: -1, n: 1 }); }
        }
        if (!got.length) return;
        p.held += got.length;
        room.all({ t: 'ctook', pid, by: p.id, got });
        break;
      }
      default: break;
    }
  }

  // ===== Contra Squad (times, rodadas, primeiro a 5) =====
  class CSMatch extends Arena {
    constructor(a, b) {
      super();
      this.isCS = true; this.phase = 'buy';
      this.teams = [a, b]; this.score = [0, 0]; this.target = 5; this.round = 0; this.over = false; this.timers = new Set();
      this.seed = 1 + Math.floor(Math.random() * 2147483000);
      this.size = Math.max(a.length, b.length);
      this.teams.forEach((team, ti) => team.forEach((p, si) => {
        p.team = ti; p.slot = si; p.alive = true; p.hp = HP_MAX;
        this.players.set(p.id, p);
        p.ws.ctx = { kind: 'cs', room: this, p, userId: p.userId };
      }));
      const list = this.humans().map((p) => ({ id: p.id, n: p.nick, skin: p.skin, pid: p.pid, ver: p.ver, team: p.team, slot: p.slot }));
      for (const p of this.humans()) send(p.ws, { t: 'cs_init', id: p.id, team: p.team, score: [0, 0], target: this.target, size: this.size, seed: this.seed, players: list });
      csMatches.add(this);
      this.later(2500, () => this.nextRound());
    }
    later(ms, fn) { const t = setTimeout(() => { this.timers.delete(t); fn(); }, ms); this.timers.add(t); return t; }
    clearTimers() { this.timers.forEach(clearTimeout); this.timers.clear(); }
    connected(i) { return this.teams[i].filter((p) => this.players.has(p.id)).length; }
    aliveCount(i) { return this.teams[i].filter((p) => this.players.has(p.id) && p.alive).length; }

    nextRound() {
      if (this.over) return;
      this.round++; this.phase = 'buy';
      for (const p of this.humans()) { p.alive = true; p.hp = HP_MAX; p.lastDmg = null; p.hasPos = false; }
      this.all({ t: 'cs_round', n: this.round, score: this.score.slice() });
      this.later(6000, () => this.live());
    }
    live() {
      if (this.over || this.phase !== 'buy') return;
      this.phase = 'play';
      this.all({ t: 'cs_live' });
      this.rt = this.later(100000, () => this.endRound(null));
    }
    afterElim() { this.check(); }
    check() {
      if (this.over || this.phase !== 'play') return;
      const a0 = this.aliveCount(0), a1 = this.aliveCount(1);
      if (a0 === 0 && a1 === 0) this.endRound(-1);
      else if (a0 === 0) this.endRound(1);
      else if (a1 === 0) this.endRound(0);
    }
    endRound(w) {
      if (this.over || this.phase !== 'play') return;
      this.phase = 'end';
      if (this.rt) { clearTimeout(this.rt); this.timers.delete(this.rt); this.rt = null; }
      if (w === null) { const a0 = this.aliveCount(0), a1 = this.aliveCount(1); w = a0 > a1 ? 0 : a1 > a0 ? 1 : -1; }
      if (w >= 0) this.score[w]++;
      this.all({ t: 'cs_rend', w, score: this.score.slice() });
      if (w >= 0 && this.score[w] >= this.target) this.later(3500, () => this.finish(w));
      else if (this.round >= 15) this.later(3500, () => this.finish(this.score[0] > this.score[1] ? 0 : this.score[1] > this.score[0] ? 1 : -1));
      else this.later(4500, () => this.nextRound());
    }
    finish(w) {
      if (this.over) return;
      this.over = true; this.phase = 'done'; this.clearTimers();
      this.all({ t: 'cs_end', w, score: this.score.slice() });
      for (const p of this.humans()) { const won = w >= 0 && p.team === w; this.report(p, { mode: 'cs', kills: p.kills, placement: won ? 1 : 2, won, damage: p.damage, headshots: p.headshots, total: 2 }); }
      setTimeout(() => csMatches.delete(this), 30000);
    }
    remove(p) {
      if (!this.players.delete(p.id)) return;
      if (!this.over) this.report(p, { mode: 'cs', kills: p.kills, placement: 2, won: false, damage: p.damage, headshots: p.headshots, total: 2 });   // saiu no meio: conta como derrota
      if (p.alive) { p.alive = false; this.all({ t: 'kill', id: p.id, by: 0 }); }
      this.broadcast({ t: 'left', id: p.id });
      if (this.over) { if (this.players.size === 0) csMatches.delete(this); return; }
      const c0 = this.connected(0), c1 = this.connected(1);
      if (!c0 && !c1) { this.over = true; this.clearTimers(); csMatches.delete(this); }
      else if (!c0) this.finish(1);
      else if (!c1) this.finish(0);
      else this.check();
    }
  }

  const csWaiting = () => csGroups.reduce((n, g) => n + g.members.length, 0);
  function csBroadcastWait() { const n = csWaiting(); csGroups.forEach((g) => g.members.forEach((x) => send(x.ws, { t: 'cs_wait', n }))); }
  function csStart(a, b) { new CSMatch(a.members.map((x) => x.p), b.members.map((x) => x.p)); }
  function csTryMatch() {
    for (let i = 0; i < csGroups.length; i++) {
      for (let j = i + 1; j < csGroups.length; j++) {
        if (csGroups[i].size === csGroups[j].size) {
          const a = csGroups[i], b = csGroups[j];
          csGroups.splice(j, 1); csGroups.splice(i, 1);
          csStart(a, b); return csTryMatch();
        }
      }
    }
    // ninguem do mesmo tamanho: depois de um tempo, junta os dois grupos que esperam ha mais tempo
    if (csGroups.length >= 2 && Date.now() - csGroups[0].t0 > O.csGroupWaitMs) {
      const a = csGroups.shift(), b = csGroups.shift();
      csStart(a, b); return csTryMatch();
    }
  }
  function csEnqueue(g) {
    csGroups.push(g);
    g.members.forEach((x) => { if (x.ws.ctx) x.ws.ctx.grp = g; });
    csTryMatch(); csBroadcastWait();
  }
  // tira a conexao da fila / espera do squad; avisa os outros do grupo
  function csDrop(ws, why) {
    const ctx = ws.ctx;
    if (!ctx || ctx.kind !== 'cspend') return;
    ctx.cancelled = true;
    if (ctx.grp) {
      const i = csGroups.indexOf(ctx.grp);
      if (i >= 0) csGroups.splice(i, 1);
      ctx.grp.members.forEach((x) => { if (x.ws !== ws) { send(x.ws, { t: 'cs_fail', why }); if (x.ws.ctx) x.ws.ctx.cancelled = true; } });
      ctx.grp = null; csBroadcastWait();
    }
    if (ctx.pend) {
      const pend = ctx.pend; ctx.pend = null;
      csPendingFail(pend, why, ws);
    }
  }
  function csPendingFail(pend, why, except) {
    clearTimeout(pend.timer);
    csPending.delete(pend.qid);
    if (pend.squad) pend.squad.cs = null;
    pend.joined.forEach((x) => { if (x.ws !== except) { send(x.ws, { t: 'cs_fail', why }); if (x.ws.ctx) x.ws.ctx.cancelled = true; } });
  }

  async function csJoinWs(ws, m) {
    const fail = (why) => { send(ws, { t: 'cs_fail', why }); try { ws.close(); } catch (e) { /* ok */ } };
    const u = await deps.verify(m.token);
    if (!u) return fail('login');
    const prof = await loadProfile(u.id);
    if (!prof || prof.banned) return fail('login');
    if (ws.readyState !== 1 || ws.ctx.cancelled) return;
    const sc = socialByUser.get(u.id);
    const qid = m.qid ? String(m.qid).slice(0, 40) : null;
    if (!qid && sc && sc.sq && sc.sq.members.length > 1) return fail('em_squad');
    let pend = null;
    if (qid) {
      pend = csPending.get(qid);
      if (!pend || !pend.need.has(u.id)) return fail('cancelado');
    }
    claimUser(u.id, ws);
    const p = mkPlayer(ws, u.id, prof, m);
    ws.ctx.userId = u.id;
    if (pend) {
      ws.ctx.pend = pend;
      pend.joined.set(u.id, { ws, p });
      if (pend.joined.size === pend.need.size) {
        clearTimeout(pend.timer); csPending.delete(pend.qid);
        if (pend.squad) pend.squad.cs = null;
        const members = [...pend.joined.values()];
        members.forEach((x) => { if (x.ws.ctx) x.ws.ctx.pend = null; });
        csEnqueue({ size: members.length, members, t0: Date.now() });
      }
      return;
    }
    csEnqueue({ size: 1, members: [{ ws, p }], t0: Date.now() });
  }

  // ===== Social: squad, chat, guilda =====
  const socialByUser = new Map();   // userId -> sc
  const socialByPid = new Map();    // player_id -> sc
  const squads = new Map();         // sid -> squad
  const invites = new Map();        // `${sid}:${userId}` -> timestamp
  const gHist = [];                 // ultimas mensagens do chat global

  const eqOf = (equipped) => { const e = {}; for (const k of SLOTS) { const v = equipped && equipped[k]; if (Number.isInteger(v)) e[k] = v; } return e; };
  const sqView = (s) => ({ sid: s.sid, owner: s.owner.pid, mode: s.mode, members: s.members.map((m) => ({ pid: m.pid, nick: m.nick, eq: m.eq })) });
  const sqBroadcast = (s) => { const v = sqView(s); s.members.forEach((m) => send(m.ws, { t: 'sq', sq: v })); };
  const sqSys = (s, text, except) => s.members.forEach((m) => { if (m !== except) send(m.ws, { t: 'sq_msg', m: text }); });
  const sqErr = (sc, c) => send(sc.ws, { t: 'sq_err', c });
  const applyProfile = (sc, prof) => {
    sc.nick = String(prof.nick || 'Jogador').slice(0, 20);
    sc.ver = VER.includes(prof.verified) ? prof.verified : null;
    sc.eq = eqOf(prof.equipped);
    sc.friends = new Set((Array.isArray(prof.friends) ? prof.friends : []).map(String));
    sc.gid = prof.gid || null; sc.tag = prof.tag || null;
  };

  function newSquad(owner) {
    const s = { sid: nextSid++, owner, members: [owner], mode: null, cs: null };
    squads.set(s.sid, s); owner.sq = s;
    sqBroadcast(s);
    return s;
  }
  function sqDissolve(s, text) {
    csPendingForSquad(s, 'cancelado');
    s.members.forEach((m) => { m.sq = null; send(m.ws, { t: 'sq', sq: null }); if (text) send(m.ws, { t: 'sq_msg', m: text }); });
    squads.delete(s.sid);
    for (const k of invites.keys()) if (k.startsWith(`${s.sid}:`)) invites.delete(k);
  }
  function csPendingForSquad(s, why) { if (s.cs) csPendingFail(s.cs, why, null); }
  function sqLeave(sc, kicked) {
    const s = sc.sq; if (!s) return;
    sc.sq = null;
    s.members = s.members.filter((m) => m !== sc);
    if (kicked) send(sc.ws, { t: 'sq_kicked' });
    send(sc.ws, { t: 'sq', sq: null });
    csPendingForSquad(s, 'cancelado');
    if (s.members.length <= 1) { sqDissolve(s, 'O squad foi desfeito.'); return; }
    if (s.owner === sc) s.owner = s.members[0];
    sqSys(s, `${sc.nick} ${kicked ? 'foi removido do' : 'saiu do'} squad.`);
    sqBroadcast(s);
  }

  function socialDrop(sc) {
    if (socialByUser.get(sc.userId) === sc) socialByUser.delete(sc.userId);
    if (socialByPid.get(sc.pid) === sc) socialByPid.delete(sc.pid);
    if (sc.sq) sqLeave(sc, false);
  }

  async function sAuth(ws, m) {
    const fail = (why) => { send(ws, { t: 'auth_err', why }); try { ws.close(); } catch (e) { /* ok */ } };
    const u = await deps.verify(m.token);
    if (!u) return fail('token');
    const prof = await loadProfile(u.id);
    if (!prof || prof.banned) return fail('banido');
    if (ws.readyState !== 1) return;
    const sc = { ws, userId: u.id, pid: String(prof.player_id || ''), nick: '', ver: null, eq: {}, friends: new Set(), gid: null, tag: null, st: 'lobby', sq: null, lastChat: 0, lastInv: 0 };
    applyProfile(sc, prof);
    if (!sc.pid) return fail('perfil');
    const old = socialByUser.get(u.id);
    if (old && old.ws !== ws) {
      // mesma conta em outro aparelho (ou reconexao): a nova assume o squad
      send(old.ws, { t: 'auth_err', why: 'outra_conexao' });
      if (old.sq) {
        sc.sq = old.sq;
        old.sq.members = old.sq.members.map((x) => (x === old ? sc : x));
        if (old.sq.owner === old) old.sq.owner = sc;
        old.sq = null;
      }
      socialByUser.delete(u.id); if (socialByPid.get(old.pid) === old) socialByPid.delete(old.pid);
      old.ws.ctx = { kind: 'dead' };
      try { old.ws.close(); } catch (e) { /* ok */ }
    }
    ws.ctx = { kind: 'social', sc };
    socialByUser.set(u.id, sc); socialByPid.set(sc.pid, sc);
    send(ws, { t: 'auth_ok', pid: sc.pid, hist: gHist.slice(-50) });
    send(ws, { t: 'gd_me', gid: sc.gid, tag: sc.tag });
    if (sc.sq) sqBroadcast(sc.sq);
  }

  async function refreshProfile(sc) {
    try {
      const prof = await loadProfile(sc.userId);
      if (!prof || prof.banned) { send(sc.ws, { t: 'auth_err', why: 'banido' }); try { sc.ws.close(); } catch (e) { /* ok */ } return; }
      const g0 = sc.gid;
      applyProfile(sc, prof);
      send(sc.ws, { t: 'gd_me', gid: sc.gid, tag: sc.tag });
      if (sc.sq) sqBroadcast(sc.sq);
      return g0;
    } catch (e) { /* sem rede com o banco: mantem o que ja tem */ }
  }

  const chatOut = (sc, ch, text) => ({ t: 'chat', ch, pid: sc.pid, nick: sc.nick, gtag: sc.tag || undefined, ver: sc.ver || undefined, m: text });

  async function onSocial(ws, m) {
    const sc = ws.ctx.sc;
    switch (m.t) {
      case 'status': sc.st = m.st === 'match' ? 'match' : 'lobby'; break;
      case 'sq_refresh': {
        const u = await deps.verify(m.token);
        if (u && u.id === sc.userId) await refreshProfile(sc);
        break;
      }
      case 'gd_refresh': await refreshProfile(sc); break;
      case 'sq_create': if (!sc.sq && sc.st === 'lobby') newSquad(sc); break;
      case 'sq_invite': {
        const now = Date.now();
        if (now - sc.lastInv < 600) return sqErr(sc, 'rapido');
        sc.lastInv = now;
        const tpid = String(m.pid || '');
        const tg = socialByPid.get(tpid);
        if (!tg) return sqErr(sc, 'offline');
        if (!sc.friends.has(tpid)) { await refreshProfile(sc); if (!sc.friends.has(tpid)) return sqErr(sc, 'nao_amigo'); }
        if (sc.st !== 'lobby' || tg.st !== 'lobby') return sqErr(sc, 'ocupado');
        if (tg.sq) return sqErr(sc, 'em_squad');
        let s = sc.sq;
        if (s && s.owner !== sc) return sqErr(sc, 'so_dono');
        if (s && s.members.length >= SQ_MAX) return sqErr(sc, 'cheio');
        if (!s) s = newSquad(sc);
        invites.set(`${s.sid}:${tg.userId}`, now);
        send(tg.ws, { t: 'sq_inv', sid: s.sid, from: { nick: sc.nick, pid: sc.pid } });
        break;
      }
      case 'sq_accept': {
        const sid = int(m.sid, 0, 1e9, -1);
        const key = `${sid}:${sc.userId}`;
        const at = invites.get(key);
        invites.delete(key);
        const s = squads.get(sid);
        if (!at || Date.now() - at > 65000 || !s) return sqErr(sc, 'convite_expirou');
        if (sc.sq) return sqErr(sc, 'em_squad');
        if (sc.st !== 'lobby') return sqErr(sc, 'ocupado');
        if (s.members.length >= SQ_MAX) return sqErr(sc, 'cheio');
        s.members.push(sc); sc.sq = s;
        csPendingForSquad(s, 'cancelado');
        sqSys(s, `${sc.nick} entrou no squad.`, sc);
        sqBroadcast(s);
        break;
      }
      case 'sq_decline': {
        const sid = int(m.sid, 0, 1e9, -1);
        invites.delete(`${sid}:${sc.userId}`);
        const s = squads.get(sid);
        if (s) send(s.owner.ws, { t: 'sq_msg', m: `${sc.nick} recusou o convite.` });
        break;
      }
      case 'sq_leave': sqLeave(sc, false); break;
      case 'sq_kick': {
        const s = sc.sq; if (!s) return;
        if (s.owner !== sc) return sqErr(sc, 'so_dono');
        const tg = s.members.find((x) => x.pid === String(m.pid));
        if (tg && tg !== sc) sqLeave(tg, true);
        break;
      }
      case 'sq_mode': {
        const s = sc.sq; if (!s) return;
        if (s.owner !== sc) return sqErr(sc, 'so_dono');
        if (m.mode !== 'cs' && m.mode !== 'custom') return;
        s.mode = m.mode;
        sqBroadcast(s);
        break;
      }
      case 'sq_custom': {
        const s = sc.sq; if (!s) return;
        if (s.owner !== sc) return sqErr(sc, 'so_dono');
        if (s.mode !== 'custom') return sqErr(sc, 'modo');
        if (s.members.some((x) => x.st !== 'lobby')) return sqErr(sc, 'ocupado');
        let code; do { code = roomCode(); } while (privRooms.has(code));
        const room = new Room({ code, host: sc.userId });
        rooms.add(room);
        privRooms.set(code, { room, allowed: new Set(s.members.map((x) => x.userId)), host: sc.userId });
        setTimeout(() => { const pr = privRooms.get(code); if (pr && pr.room.players.size === 0) { privRooms.delete(code); rooms.delete(pr.room); } }, 120000);
        s.members.forEach((x) => send(x.ws, { t: 'cr_go', code, host: x === sc }));
        break;
      }
      case 'sq_cs_start': {
        const s = sc.sq; if (!s) return;
        if (s.owner !== sc) return sqErr(sc, 'so_dono');
        if (s.mode !== 'cs') return sqErr(sc, 'modo');
        if (s.members.length < 2) return sqErr(sc, 'modo');
        if (s.members.some((x) => x.st !== 'lobby')) return sqErr(sc, 'ocupado');
        if (s.cs) return;
        const qid = rid(8);
        const pend = { qid, squad: s, need: new Set(s.members.map((x) => x.userId)), joined: new Map(), timer: null };
        pend.timer = setTimeout(() => { if (csPending.get(qid) === pend) csPendingFail(pend, 'timeout', null); }, O.csPendingMs);
        csPending.set(qid, pend); s.cs = pend;
        s.members.forEach((x) => send(x.ws, { t: 'cs_go', qid }));
        break;
      }
      case 'sq_chat': {
        const s = sc.sq; const text = cleanMsg(m.m);
        if (!s || s.members.length < 2 || !text) return;
        if (Date.now() - sc.lastChat < 500) return sqErr(sc, 'rapido');
        sc.lastChat = Date.now();
        s.members.forEach((x) => send(x.ws, chatOut(sc, 'sq', text)));
        break;
      }
      case 'g_chat': {
        const text = cleanMsg(m.m); if (!text) return;
        if (Date.now() - sc.lastChat < 1500) return sqErr(sc, 'rapido');
        sc.lastChat = Date.now();
        const out = chatOut(sc, 'g', text);
        gHist.push({ pid: out.pid, nick: out.nick, gtag: out.gtag, ver: out.ver, m: out.m }); while (gHist.length > 50) gHist.shift();
        socialByUser.forEach((x) => send(x.ws, out));
        break;
      }
      case 'gd_chat': {
        const text = cleanMsg(m.m); if (!text || !sc.gid) return;
        if (Date.now() - sc.lastChat < 800) return sqErr(sc, 'rapido');
        sc.lastChat = Date.now();
        const out = chatOut(sc, 'gd', text);
        socialByUser.forEach((x) => { if (x.gid === sc.gid) send(x.ws, out); });
        break;
      }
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
    res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('Fire Max server online v3');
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
          else if (m.t === 'auth') { ws.ctx = { kind: 'pending' }; sAuth(ws, m).catch(() => { send(ws, { t: 'auth_err', why: 'erro' }); ws.close(); }); }
          else if (m.t === 'cs_join') { ws.ctx = { kind: 'cspend', userId: null, grp: null, pend: null, cancelled: false }; csJoinWs(ws, m).catch(() => { send(ws, { t: 'cs_fail', why: 'login' }); ws.close(); }); }
          else if (m.t === 'q1') onQ1Join(ws);
          return;
        }
        const k = ws.ctx.kind;
        if (k === 'br' || k === 'cs') onGame(ws, m);
        else if (k === 'social') onSocial(ws, m).catch((e) => console.error('erro social', m.t, e.message));
        else if (k === 'cspend') { if (m.t === 'cs_cancel') csDrop(ws, 'cancelado'); }
        else if (k === 'q1') {
          if (m.t === 'm' && ws.ctx.opp) send(ws.ctx.opp, { t: 'm', p: m.p });
          else if (m.t === 'q1c') q1Leave(ws);
        }
      } catch (e) { console.error('erro msg', m.t, e.message); }
    });

    ws.on('close', () => {
      clearTimeout(joinTimer); clearInterval(rate);
      const c = ws.ctx;
      if (!c) return;
      if (c.kind === 'br' || c.kind === 'cs') {
        const { room, p, userId } = c;
        if (userConn.get(userId) === ws) userConn.delete(userId);
        if (c.kind === 'br' && room.phase === 'play' && p.alive) room.eliminate(p);
        room.remove(p);
      } else if (c.kind === 'cspend') {
        if (c.userId && userConn.get(c.userId) === ws) userConn.delete(c.userId);
        csDrop(ws, 'cancelado');
      } else if (c.kind === 'social') socialDrop(c.sc);
      else if (c.kind === 'q1') q1Leave(ws);
    });
    ws.on('error', () => {});
  });

  const beat = setInterval(() => {
    wss.clients.forEach((ws) => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; try { ws.ping(); } catch (e) { /* ok */ } });
    const now = Date.now();
    for (const [k, t] of invites) if (now - t > 70000) invites.delete(k);
    try { csTryMatch(); } catch (e) { console.error('erro csTryMatch', e && e.message); }
  }, 5000);
  wss.on('close', () => clearInterval(beat));

  return { server, wss, rooms, close: () => { clearInterval(beat); wss.clients.forEach((c) => c.terminate()); rooms.forEach((r) => { clearTimeout(r.cdTimer); clearInterval(r.zoneTimer); }); csMatches.forEach((x) => x.clearTimers()); server.close(); } };
}

module.exports = { createServer, realDeps, WP };

if (require.main === module) {
  const need = ['SUPABASE_URL', 'SUPABASE_ANON_KEY', 'FM_SERVER_SECRET'].filter((k) => !process.env[k]);
  if (need.length) { console.error('Faltam variaveis de ambiente: ' + need.join(', ')); process.exit(1); }
  const PORT = process.env.PORT || 10000;
  const app = createServer(realDeps(process.env));

  // Um erro solto (ex.: dentro de um timer) so e registrado; nao derruba o servidor com todo mundo jogando.
  process.on('uncaughtException', (e) => console.error('uncaughtException:', e && e.stack ? e.stack : e));
  process.on('unhandledRejection', (e) => console.error('unhandledRejection:', e && e.stack ? e.stack : e));

  // A Render manda SIGTERM a cada deploy/reinicio. Em vez de cortar as conexoes de repente,
  // para de aceitar gente nova, fecha os sockets com codigo 1012 (servico reiniciando) e sai em poucos segundos.
  let desligando = false;
  const desligar = (sig) => {
    if (desligando) return;
    desligando = true;
    console.log(`${sig}: encerrando com calma...`);
    try { app.server.close(); } catch (e) { /* ja fechado */ }
    app.wss.clients.forEach((ws) => { try { ws.close(1012, 'servidor reiniciando'); } catch (e) { /* ok */ } });
    setTimeout(() => {
      try { app.close(); } catch (e) { /* ok */ }
      process.exit(0);
    }, 4000);
  };
  process.on('SIGTERM', () => desligar('SIGTERM'));
  process.on('SIGINT', () => desligar('SIGINT'));

  app.server.listen(PORT, () => console.log(`Fire Max server v3 ouvindo na porta ${PORT}`));
}
