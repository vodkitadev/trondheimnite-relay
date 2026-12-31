// Trondheimnite relay: 4-character room codes, forwards game packets between
// the host and clients over WebSocket. No dependencies: node relay.js.
const http = require("http");
const crypto = require("crypto");

const PORT = process.env.PORT || 8080;
const ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const MAX_PLAYERS = 48;
const LOBBY_SIZE = 16; // quick match fills a lobby to this, then opens the next
const OPEN_VERSIONS = new Set(["1.0.6"]); // only 1.3.1 can play with others
const rooms = new Map(); // code -> {host, peers: Map(id -> sock), next}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("trondheimnite relay ok, rooms: " + rooms.size + "\n");
});

server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key) return socket.destroy();
  const accept = crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n");
  socket.setNoDelay(true);
  const c = { socket, buf: Buffer.alloc(0), room: null, id: 0, frag: [], fragOp: 0, seen: Date.now() };
  clients.add(c);
  socket.on("data", (d) => {
    c.seen = Date.now();
    c.buf = Buffer.concat([c.buf, d]);
    try { parse(c); } catch (e) { socket.destroy(); }
  });
  socket.on("close", () => { clients.delete(c); leave(c); });
  socket.on("error", () => socket.destroy());
  // A closed or killed game only half-closes: don't wait for a ping to notice.
  socket.on("end", () => socket.destroy());
});

function frame(op, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | op, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}
const sendText = (c, obj) => c.socket.writable && c.socket.write(frame(1, Buffer.from(JSON.stringify(obj))));
const sendBin = (c, buf) => c.socket.writable && c.socket.write(frame(2, buf));

function parse(c) {
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > 200000) return c.socket.destroy();
    const need = off + (masked ? 4 : 0) + len;
    if (b.length < need) return;
    let payload = Buffer.from(b.subarray(off + (masked ? 4 : 0), need));
    if (masked) { const m = b.subarray(off, off + 4); for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3]; }
    c.buf = b.subarray(need);
    if (op === 8) { leave(c); c.socket.end(frame(8, Buffer.alloc(0))); return; }
    if (op === 9) { c.socket.write(frame(10, payload)); continue; }
    if (op === 10) continue;
    let fullOp = op, full = payload;
    if (op === 0) { c.frag.push(payload); if (!fin) continue; full = Buffer.concat(c.frag); fullOp = c.fragOp; c.frag = []; }
    else if (!fin) { c.fragOp = op; c.frag = [payload]; continue; }
    if (fullOp === 1) onText(c, full.toString());
    else if (fullOp === 2) onBin(c, full);
  }
}

function newCode() {
  for (;;) {
    let s = "";
    for (let i = 0; i < 4; i++) s += ALPHABET[crypto.randomInt(ALPHABET.length)];
    if (!rooms.has(s)) return s;
  }
}

// Seats taken in a lobby: single players, plus every party's full size.
function seats(room) {
  let n = room.solos;
  for (const p of room.parties.values()) n += p.size;
  return n;
}
function seat(room, c) {
  if (!c.party) { room.solos++; return; }
  const p = room.parties.get(c.party) || { size: c.partySize, here: 0 };
  p.here++;
  room.parties.set(c.party, p);
}
function unseat(room, c) {
  if (!c.party) { room.solos--; return; }
  const p = room.parties.get(c.party);
  if (p && --p.here <= 0) room.parties.delete(c.party);
}

function onText(c, text) {
  let m; try { m = JSON.parse(text); } catch { return; }
  if (m.op === "ping") return;
  // Party members keep their tag while they're in a match; friends back in the
  // lobby ask who that still is, so "IN MATCH" goes away when someone quits.
  if (m.op === "still") {
    const tag = String(m.tag || "").slice(0, 12);
    if (!tag) return;
    const names = [];
    for (const o of clients) if (o !== c && o.room && o.tag === tag) names.push(o.who);
    return sendText(c, { ev: "still", names: names.slice(0, LOBBY_SIZE) });
  }
  if (!c.room && m.tag) { c.tag = String(m.tag).slice(0, 12); c.who = String(m.who || "").slice(0, 32); }
  // Old versions (the web build stays on 1.3.0) can't play with others. Their
  // game starts a solo match against bots when quick match fails, unless the
  // message says "closed", so that one reply leaves the word out.
  if ((m.op === "host" || m.op === "join" || m.op === "quick" || m.op === "party") && !OPEN_VERSIONS.has(String(m.v || ""))) {
    const msg = m.op === "quick" ? "Online play is off for this version. Playing with bots."
      : "Online play is closed for this version. Get the Windows download to play with others.";
    return sendText(c, { ev: "error", msg });
  }
  // Quick match: an open public room with space, or else a new one. Friends
  // share a party token: the first one in saves seats for all of them.
  if (m.op === "quick" && !c.room) {
    const v = String(m.v), mode = String(m.mode || "br").slice(0, 16);
    const party = String(m.party || "").slice(0, 12);
    const size = party ? Math.min(Math.max(parseInt(m.size, 10) || 1, 1), LOBBY_SIZE) : 1;
    let best = null;
    for (const r of rooms.values()) {
      if (!r.open || r.v !== v || r.mode !== mode) continue;
      if (party && r.parties.has(party)) { best = r; break; }
      if (seats(r) + size <= LOBBY_SIZE && (!best || seats(r) > seats(best))) best = r;
    }
    if (party) { c.party = party; c.partySize = size; }
    if (best) m = { op: "join", code: best.code };
    else m = { op: "host", open: true, v, mode };
  }
  // Friends regrouping after a match: join the old code, or open it again.
  if (m.op === "party" && !c.room) {
    const code = String(m.code || "").toUpperCase().trim();
    if (!/^[A-Z2-9]{4}$/.test(code)) return sendText(c, { ev: "error", msg: "No room with that code." });
    if (rooms.has(code)) m = { op: "join", code };
    else if (!m.lead) return sendText(c, { ev: "wait" }); // the leader isn't back yet
    else m = { op: "host", want: code, v: m.v, open: m.open === true, mode: m.mode };
  }
  // The host's match has started: nobody new gets sent here.
  if (m.op === "lock" && c.room && c.room.host === c) { c.room.open = false; return; }
  if (m.op === "host" && !c.room) {
    const code = m.want || newCode();
    const room = { code, host: c, peers: new Map(), next: 2, open: m.open === true, v: String(m.v || ""), mode: String(m.mode || "br"), solos: 0, parties: new Map() };
    seat(room, c);
    rooms.set(code, room);
    c.room = room; c.id = 1;
    sendText(c, { ev: "hosted", code });
  } else if (m.op === "join" && !c.room) {
    const room = rooms.get(String(m.code || "").toUpperCase().trim());
    if (!room) return sendText(c, { ev: "error", msg: "No room with that code." });
    if (room.peers.size + 1 >= MAX_PLAYERS) return sendText(c, { ev: "error", msg: "Room is full." });
    c.room = room; c.id = room.next++;
    room.peers.set(c.id, c);
    seat(room, c);
    sendText(c, { ev: "joined", id: c.id });
    sendText(room.host, { ev: "peer", id: c.id });
  }
}

function onBin(c, buf) {
  const room = c.room;
  if (!room || buf.length < 6) return;
  const mode = buf[0], chan = buf[1], target = buf.readInt32LE(2), payload = buf.subarray(6);
  const out = Buffer.alloc(6 + payload.length);
  out[0] = mode; out[1] = chan; out.writeInt32LE(c.id, 2); payload.copy(out, 6);
  const everyone = [room.host, ...room.peers.values()];
  for (const p of everyone) {
    if (p === c) continue;
    if (target > 0 && p.id !== target) continue;
    if (target < 0 && p.id === -target) continue;
    sendBin(p, out);
  }
}

function leave(c) {
  const room = c.room;
  if (!room) return;
  c.room = null;
  if (room.host === c) {
    for (const p of room.peers.values()) { sendText(p, { ev: "hostgone" }); p.room = null; p.socket.end(); }
    rooms.delete(room.code);
  } else if (room.peers.delete(c.id)) {
    unseat(room, c);
    sendText(room.host, { ev: "gone", id: c.id });
  }
}

// A machine that vanished without closing (network gone, lid shut) would keep
// its room waiting for many minutes. Ping everyone and drop the silent ones, so
// the others can move to a new host.
const clients = new Set();
const SILENT_MS = Number(process.env.SILENT_MS) || 30000;
setInterval(() => {
  const now = Date.now();
  for (const c of clients) {
    if (now - c.seen > SILENT_MS) c.socket.destroy();
    else if (c.socket.writable) c.socket.write(frame(9, Buffer.alloc(0)));
  }
}, 5000).unref();

server.listen(PORT, () => console.log("relay listening on " + PORT));
