// Basit sinyal sunucusu: sesler tarayıcılar arasında doğrudan (WebRTC) akar,
// sunucu sadece "kim odada" ve bağlantı kurma mesajlarını iletir.
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");
const { version } = require("./package.json");

const PORT = process.env.PORT || 3000;
const MAX_USERS = 10;
const INDEX = path.join(__dirname, "public", "index.html");

const server = http.createServer((req, res) => {
  // Uyku önleyici (UptimeRobot vb.) bu adrese istek atabilir
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    return res.end("ok");
  }
  fs.readFile(INDEX, (err, data) => {
    if (err) {
      res.writeHead(500);
      return res.end("index.html bulunamadi");
    }
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    // Sürüm numarası package.json'dan gelir, sayfanın köşesinde görünür
    res.end(data.toString().replace("__VERSION__", "v" + version));
  });
});

const wss = new WebSocketServer({ server });
const clients = new Map(); // id -> { ws, name, muted, deafened }
let nextId = 1;

const send = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));
const broadcast = (msg, exceptId) => {
  for (const [id, c] of clients) if (id !== exceptId) send(c.ws, msg);
};

wss.on("connection", (ws) => {
  let myId = null;
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));

  ws.on("message", (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (m.type === "ping") return send(ws, { type: "pong" }); // istemci "bağlantı canlı mı" diye sorar

    if (m.type === "join" && myId === null) {
      if (clients.size >= MAX_USERS) return send(ws, { type: "full" });
      const name = String(m.name || "").trim().slice(0, 20) || "Misafir";
      myId = String(nextId++);
      const peers = [...clients].map(([id, c]) => ({
        id, name: c.name, muted: c.muted, deafened: c.deafened, sharing: c.sharing,
      }));
      clients.set(myId, { ws, name, muted: false, deafened: false, sharing: false });
      send(ws, { type: "welcome", id: myId, peers });
      broadcast({ type: "peer-joined", id: myId, name }, myId);
    } else if (myId === null) {
      return;
    } else if (m.type === "signal") {
      const target = clients.get(String(m.to));
      if (target) send(target.ws, { type: "signal", from: myId, data: m.data });
    } else if (m.type === "state") {
      const c = clients.get(myId);
      c.muted = !!m.muted;
      c.deafened = !!m.deafened;
      c.sharing = !!m.sharing;
      broadcast({ type: "state", id: myId, muted: c.muted, deafened: c.deafened, sharing: c.sharing }, myId);
    }
  });

  ws.on("close", () => {
    if (myId !== null) {
      clients.delete(myId);
      broadcast({ type: "peer-left", id: myId });
    }
  });
});

// Bağlantısı kopan (hayalet) kullanıcıları temizle, ücretsiz hostlarda uyumayı da önler.
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, () => console.log(`Calisiyor: http://localhost:${PORT}`));
