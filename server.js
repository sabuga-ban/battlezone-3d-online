// Fire Max - servidor online de partidas (Battle Royale, 1v1, Contra Squad)
// Node.js + ws. Autoritativo no servidor: dano, zona, loot, vitória e recompensa.
'use strict';
const http = require('http');
const { WebSocketServer } = require('ws');
const { randomUUID } = require('crypto');

const PORT = process.env.PORT || 10000;
const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY;
const SERVER_SECRET = process.env.FM_SERVER_SECRET;

if (!SUPABASE_URL || !SUPABASE_ANON_KEY || !SERVER_SECRET) {
  console.error('Faltam variáveis de ambiente: SUPABASE_URL, SUPABASE_ANON_KEY, FM_SERVER_SECRET');
  process.exit(1);
}

async function rpc(name, args) {
  const r = await fetch(`${SUPABASE_URL}/rest/v1/rpc/${name}`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      apikey: SUPABASE_ANON_KEY,
      Authorization: `Bearer ${SUPABASE_ANON_KEY}`,
    },
    body: JSON.stringify(args),
  });
  if (!r.ok) throw new Error(`rpc ${name} falhou: ${r.status} ${await r.text()}`);
  return r.json();
}

// ---- Config de modos ----
const MODES = {
  br:    { minPlayers: 1, maxPlayers: 20, fillWithBots: true,  zone: true  },
  '1v1': { minPlayers: 2, maxPlayers: 2,  fillWithBots: true,  zone: false },
  cs:    { minPlayers: 2, maxPlayers: 10, fillWithBots: true,  zone: false }, // Contra Squad
};

const TICK_MS = 50; // 20hz
const HP_MAX = 100;
const WEAPON_DPS = { default: 28 };

class Room {
  constructor(mode) {
    this.id = randomUUID();
    this.mode = mode;
    this.players = new Map(); // ws -> playerState
    this.startedAt = Date.now();
    this.zoneRadius = mode === 'br' ? 1000 : null;
    this.ended = false;
    this.tickTimer = setInterval(() => this.tick(), TICK_MS);
    this.zoneTimer = this.zoneRadius ? setInterval(() => this.shrinkZone(), 8000) : null;
  }

  addPlayer(ws, info) {
    const state = {
      ws, userId: info.userId, nick: info.nick || 'Jogador',
      x: (Math.random() - 0.5) * 100, y: 0, z: (Math.random() - 0.5) * 100,
      hp: HP_MAX, kills: 0, damageDealt: 0, headshots: 0, alive: true,
      isBot: !!info.isBot, lastInput: Date.now(), session: null,
    };
    this.players.set(ws, state);
    return state;
  }

  fillWithBots() {
    const cfg = MODES[this.mode];
    const humanCount = [...this.players.values()].filter(p => !p.isBot).length;
    const target = cfg.minPlayers;
    while (this.players.size < target) {
      const bot = { send() {}, isBotSocket: true };
      this.addPlayer(bot, { userId: `bot-${randomUUID()}`, nick: `Bot${this.players.size + 1}`, isBot: true });
    }
  }

  shrinkZone() {
    if (this.ended) return;
    this.zoneRadius = Math.max(20, this.zoneRadius * 0.82);
    this.broadcast({ t: 'zone', r: this.zoneRadius });
  }

  // Dano só é aplicado aqui, nunca confiando em "já morri" vindo do cliente.
  applyDamage(attacker, target, rawAmount, headshot) {
    if (!attacker.alive || !target.alive) return;
    const dist = Math.hypot(attacker.x - target.x, attacker.y - target.y, attacker.z - target.z);
    if (dist > 120) return; // fora de alcance plausível: ignora (anti-cheat básico)
    const amount = Math.min(Math.max(rawAmount, 1), 60) * (headshot ? 1.8 : 1); // cap servidor
    target.hp = Math.max(0, target.hp - amount);
    attacker.damageDealt += amount;
    if (headshot) attacker.headshots++;
    this.broadcast({ t: 'hit', from: attacker.userId, to: target.userId, hp: target.hp });
    if (target.hp <= 0 && target.alive) {
      target.alive = false;
      attacker.kills++;
      this.broadcast({ t: 'death', who: target.userId, by: attacker.userId });
      this.checkEnd();
    }
  }

  checkEnd() {
    const alive = [...this.players.values()].filter(p => p.alive);
    if (alive.length <= 1 && this.players.size > 1) this.endMatch(alive[0] || null);
  }

  tick() {
    if (this.ended) return;
    if (this.zoneRadius != null) {
      for (const p of this.players.values()) {
        if (!p.alive) continue;
        const d = Math.hypot(p.x, p.z);
        if (d > this.zoneRadius) this.applyDamage({ userId: 'zona', alive: true, x: p.x, y: p.y, z: p.z, damageDealt: 0, headshots: 0, kills: 0 }, p, 2, false);
      }
    }
    // Hora limite de segurança: 25min
    if (Date.now() - this.startedAt > 25 * 60 * 1000) this.endMatch(null);
  }

  async endMatch(winner) {
    if (this.ended) return;
    this.ended = true;
    clearInterval(this.tickTimer);
    if (this.zoneTimer) clearInterval(this.zoneTimer);
    const total = this.players.size;
    let placement = total;
    const ranked = [...this.players.values()].sort((a, b) => (b.alive ? 1 : 0) - (a.alive ? 1 : 0));
    for (const [state] of [...this.players.values()].map((s, i) => [s, i])) {
      if (state.isBot || !state.session) continue;
      const won = winner && winner.userId === state.userId;
      const place = state.alive ? 1 : ranked.indexOf(state) + 1;
      try {
        await rpc('fm_server_result', {
          p_secret: SERVER_SECRET, p_user: state.userId, p_session: state.session,
          p_mode: this.mode, p_placement: place, p_won: !!won,
          p_kills: state.kills, p_damage: Math.round(state.damageDealt),
          p_headshots: state.headshots, p_total: total,
        });
      } catch (e) { console.error('fm_server_result falhou', e.message); }
    }
    this.broadcast({ t: 'end', winner: winner ? winner.userId : null });
  }

  broadcast(msg) {
    const data = JSON.stringify(msg);
    for (const p of this.players.values()) {
      if (p.ws && p.ws.readyState === 1) p.ws.send(data);
    }
  }
}

const rooms = new Map(); // mode -> array of open rooms
function findOrCreateRoom(mode) {
  const cfg = MODES[mode];
  if (!cfg) throw new Error('modo inválido');
  let list = rooms.get(mode) || [];
  let room = list.find(r => !r.ended && r.players.size < cfg.maxPlayers);
  if (!room) {
    room = new Room(mode);
    list.push(room);
    rooms.set(mode, list);
    if (cfg.fillWithBots) setTimeout(() => room.fillWithBots(), 8000); // espera jogadores reais antes de completar com bots
  }
  return room;
}

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  res.writeHead(200); res.end('Fire Max server online');
});

// ping periódico pra manter o plano free acordado (Render free dorme sem tráfego HTTP)
setInterval(() => { http.get(`http://127.0.0.1:${PORT}/healthz`).on('error', () => {}); }, 4 * 60 * 1000);

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let room = null, me = null;

  ws.on('message', async (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }

    if (msg.t === 'join') {
      try {
        // Valida o usuário/sessão no Supabase antes de deixar entrar na sala.
        const sessionId = await rpc('fm_server_session', { p_secret: SERVER_SECRET, p_user: msg.userId, p_mode: msg.mode });
        room = findOrCreateRoom(msg.mode);
        me = room.addPlayer(ws, { userId: msg.userId, nick: msg.nick, isBot: false });
        me.session = sessionId;
        ws.send(JSON.stringify({ t: 'joined', roomId: room.id, you: msg.userId }));
      } catch (e) {
        ws.send(JSON.stringify({ t: 'error', msg: 'não autorizado' }));
        ws.close();
      }
      return;
    }
    if (!room || !me) return;

    if (msg.t === 'pos') {
      // sincroniza posição (sem confiar em velocidade absurda)
      const dt = (Date.now() - me.lastInput) / 1000 || 0.05;
      const dist = Math.hypot((msg.x ?? me.x) - me.x, (msg.z ?? me.z) - me.z);
      const maxDist = 20 * dt; // limite de velocidade plausível
      if (dist <= maxDist + 2) { me.x = msg.x; me.y = msg.y; me.z = msg.z; }
      me.lastInput = Date.now();
      room.broadcast({ t: 'pos', id: me.userId, x: me.x, y: me.y, z: me.z });
    } else if (msg.t === 'shot') {
      const target = [...room.players.values()].find(p => p.userId === msg.targetId);
      if (target) room.applyDamage(me, target, WEAPON_DPS.default, !!msg.headshot);
    }
  });

  ws.on('close', () => {
    if (room && me) {
      me.alive = false;
      room.players.delete(ws);
      room.broadcast({ t: 'leave', id: me.userId });
      room.checkEnd();
    }
  });
});

server.listen(PORT, () => console.log(`Fire Max server ouvindo na porta ${PORT}`));
