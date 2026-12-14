// Zara Gardens: two-player server
// Serves index.html, handles the two accounts, keeps the shared farm state,
// runs the day clock and relays each player's position to the other player.
//
//   npm install
//   node server.js           (then open http://localhost:3000)
//
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT) || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
const USERS_FILE = path.join(DATA_DIR, "users.json");
const WORLD_FILE = path.join(DATA_DIR, "world.json");
const DAY_SECONDS = Number(process.env.DAY_SECONDS) || 300;
const MAX_USERS = 2;
const CONFLICT_WINDOW_MS = 800;

fs.mkdirSync(DATA_DIR, { recursive: true });

function readJson(file, fallback) {
  try { return JSON.parse(fs.readFileSync(file, "utf8")); } catch { return fallback; }
}

const users = readJson(USERS_FILE, { list: [] });
const world = readJson(WORLD_FILE, {
  hasWorld: false,
  values: {},
  counters: {},
  typed: {},
  clock: { day: 1, dayRemaining: DAY_SECONDS, isNight: false }
});
let worldDirty = false;

function saveUsers() { fs.writeFileSync(USERS_FILE, JSON.stringify(users, null, 2)); }
function saveWorld() {
  if (!worldDirty) return;
  worldDirty = false;
  fs.writeFile(WORLD_FILE, JSON.stringify(world), () => {});
}
setInterval(saveWorld, 5000);

function hashPassword(password, salt) {
  return crypto.scryptSync(password, salt, 32).toString("hex");
}

// ---------------------------------------------------------------- http
const server = http.createServer((request, response) => {
  const url = (request.url || "/").split("?")[0];
  if (url === "/" || url === "/index.html") {
    fs.readFile(path.join(__dirname, "index.html"), (error, data) => {
      if (error) { response.writeHead(500); response.end("index.html not found next to server.js"); return; }
      response.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
      response.end(data);
    });
  } else if (url === "/health") {
    response.writeHead(200, { "Content-Type": "application/json" });
    response.end(JSON.stringify({ ok: true, users: users.list.length }));
  } else {
    response.writeHead(404);
    response.end("Not found");
  }
});

// ---------------------------------------------------------------- state helpers
function setPath(root, pathParts, value, remove = false) {
  let node = root;
  for (let index = 0; index < pathParts.length - 1; index++) {
    const key = pathParts[index];
    if (node[key] === undefined || node[key] === null || typeof node[key] !== "object") {
      node[key] = typeof pathParts[index + 1] === "number" ? [] : {};
    }
    node = node[key];
  }
  const last = pathParts[pathParts.length - 1];
  if (remove) { if (Array.isArray(node)) node.splice(last, 1); else delete node[last]; }
  else node[last] = value;
}

function applyOpToWorld(op) {
  if (!op || typeof op.k !== "string") return;
  if (typeof op.c === "number") {
    world.counters[op.k] = (world.counters[op.k] || 0) + op.c;
  } else if (op.ta) {
    const array = world.typed[op.k] || (world.typed[op.k] = []);
    for (let index = 0; index < op.ta.i.length; index++) array[op.ta.i[index]] = op.ta.v[index];
  } else if (!op.p || op.p.length === 0) {
    if (op.del) delete world.values[op.k]; else world.values[op.k] = op.v;
  } else {
    if (world.values[op.k] === undefined) world.values[op.k] = typeof op.p[0] === "number" ? [] : {};
    setPath(world.values[op.k], op.p, op.v, Boolean(op.del));
  }
  worldDirty = true;
}

// ---------------------------------------------------------------- clients
const clients = new Set();   // authenticated sockets: { socket, user }
const lastWrite = new Map(); // "key|path" -> { who, time }

function send(socket, message) {
  if (socket.readyState === 1) socket.send(JSON.stringify(message));
}
function broadcast(message, except = null) {
  for (const client of clients) if (client.socket !== except) send(client.socket, message);
}
function partnerOf(client) {
  for (const other of clients) if (other !== client) return other;
  return null;
}
function partnerInfo(user) {
  const other = users.list.find((entry) => entry.name !== user.name);
  if (!other) return { name: null, role: null, online: false, outfit: null };
  const online = [...clients].some((client) => client.user.name === other.name);
  return { name: other.name, role: other.role, online, outfit: other.outfit };
}
function updateHostAndPartners() {
  const online = [...clients];
  const hostName = users.list.map((user) => user.name).find((name) => online.some((client) => client.user.name === name));
  for (const client of online) {
    send(client.socket, { t: "host", isHost: client.user.name === hostName });
    send(client.socket, { t: "partner", ...partnerInfo(client.user) });
  }
}

function worldSnapshot() {
  return { values: world.values, counters: world.counters, typed: world.typed };
}

// ---------------------------------------------------------------- websocket
const wss = new WebSocketServer({ server, path: "/ws" });

wss.on("connection", (socket) => {
  let client = null;

  socket.on("message", (raw) => {
    let message;
    try { message = JSON.parse(raw.toString()); } catch { return; }

    if (!client) {
      if (message.t !== "auth") return;
      const name = String(message.name || "").trim().slice(0, 24);
      const password = String(message.password || "");
      if (!name || password.length < 4) { send(socket, { t: "authFail", error: "Enter a name and a password of at least 4 characters." }); return; }
      let user = users.list.find((entry) => entry.name.toLowerCase() === name.toLowerCase());
      if (message.register) {
        if (user) { send(socket, { t: "authFail", error: "That name is already taken." }); return; }
        if (users.list.length >= MAX_USERS) { send(socket, { t: "authFail", error: "This farm already has two players. Log in instead." }); return; }
        const taken = users.list.map((entry) => entry.role);
        const role = message.role === "man" ? "man" : "woman";
        if (taken.includes(role)) { send(socket, { t: "authFail", error: `The ${role} is already taken. Pick the other character.` }); return; }
        const salt = crypto.randomBytes(16).toString("hex");
        user = { name, salt, hash: hashPassword(password, salt), role, outfit: role === "man" ? { top: 1, pants: 1 } : { top: 0, pants: 0 } };
        users.list.push(user);
        saveUsers();
      } else {
        if (!user || hashPassword(password, user.salt) !== user.hash) { send(socket, { t: "authFail", error: "Wrong name or password." }); return; }
      }
      for (const existing of clients) {
        if (existing.user.name === user.name) { send(existing.socket, { t: "kicked" }); existing.socket.close(); clients.delete(existing); }
      }
      client = { socket, user };
      clients.add(client);
      send(socket, {
        t: "welcome", name: user.name, role: user.role, outfit: user.outfit,
        hasWorld: world.hasWorld, world: world.hasWorld ? worldSnapshot() : null,
        clock: world.clock, partner: partnerInfo(user)
      });
      updateHostAndPartners();
      return;
    }

    switch (message.t) {
      case "init": {
        if (world.hasWorld) return;
        world.values = message.values || {};
        world.counters = message.counters || {};
        world.typed = message.typed || {};
        world.hasWorld = true;
        worldDirty = true;
        break;
      }
      case "ops": {
        if (!world.hasWorld || !Array.isArray(message.ops)) return;
        const now = Date.now();
        const canon = [];
        for (const op of message.ops) {
          applyOpToWorld(op);
          if (typeof op.c !== "number" && !op.ta) {
            const id = `${op.k}|${(op.p || []).join(".")}`;
            const previous = lastWrite.get(id);
            if (previous && previous.who !== client.user.name && now - previous.time < CONFLICT_WINDOW_MS) canon.push(op);
            lastWrite.set(id, { who: client.user.name, time: now });
          }
        }
        broadcast({ t: "ops", ops: message.ops }, socket);
        if (canon.length) broadcast({ t: "canon", ops: canon });
        if (lastWrite.size > 4000) lastWrite.clear();
        break;
      }
      case "presence": {
        const other = partnerOf(client);
        if (other) send(other.socket, { t: "presence", role: client.user.role, name: client.user.name, ...message.data });
        break;
      }
      case "outfit": {
        const top = Number(message.top) | 0;
        const pants = Number(message.pants) | 0;
        client.user.outfit = { top, pants };
        saveUsers();
        break;
      }
      case "newDay": {
        if (Number(message.day) === world.clock.day + 1) {
          world.clock = { day: world.clock.day + 1, dayRemaining: DAY_SECONDS, isNight: false };
          worldDirty = true;
          broadcast({ t: "clock", ...world.clock });
        }
        break;
      }
      case "chat": {
        const text = String(message.text || "").slice(0, 140);
        if (text) broadcast({ t: "chat", from: client.user.name, role: client.user.role, text });
        break;
      }
      default:
    }
  });

  socket.on("close", () => {
    if (client) {
      clients.delete(client);
      const other = partnerOf(client);
      if (other) send(other.socket, { t: "presenceGone" });
      updateHostAndPartners();
    }
  });
  socket.on("error", () => {});
});

// the day clock only runs while someone is playing
setInterval(() => {
  if (clients.size === 0) return;
  if (!world.clock.isNight) {
    world.clock.dayRemaining = Math.max(0, world.clock.dayRemaining - 1);
    if (world.clock.dayRemaining <= 0) world.clock.isNight = true;
    worldDirty = true;
  }
  broadcast({ t: "clock", ...world.clock });
}, 1000);

process.on("SIGINT", () => { saveWorld(); process.exit(0); });
process.on("SIGTERM", () => { saveWorld(); process.exit(0); });

server.listen(PORT, () => {
  console.log(`Zara Gardens server running on http://localhost:${PORT}`);
  console.log(`Accounts: ${users.list.length}/${MAX_USERS}. World data in ${DATA_DIR}`);
});
