const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = process.env.PORT || 3000;
const MAX_MESSAGES = 100;
const MAX_TEXT = 500;
const MAX_PSEUDO = 20;

// Historique uniquement en mémoire : tout disparaît au redémarrage du serveur.
const messages = [];

const server = http.createServer((req, res) => {
  if (req.url === "/" || req.url === "/index.html") {
    fs.readFile(path.join(__dirname, "index.html"), (err, data) => {
      if (err) {
        res.writeHead(500);
        return res.end("Erreur serveur");
      }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(data);
    });
  } else if (req.url === "/health") {
    res.writeHead(200);
    res.end("ok");
  } else {
    res.writeHead(404);
    res.end("Introuvable");
  }
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });

function count() {
  let n = 0;
  for (const c of wss.clients) if (c.readyState === WebSocket.OPEN) n++;
  return n;
}

function broadcast(obj) {
  const data = JSON.stringify(obj);
  for (const c of wss.clients) {
    if (c.readyState === WebSocket.OPEN) c.send(data);
  }
}

function clean(str, max) {
  return String(str || "")
    .replace(/[\u0000-\u001f\u007f]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, max);
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.lastMsg = 0;
  ws.on("pong", () => (ws.isAlive = true));

  ws.send(JSON.stringify({ type: "history", messages }));
  broadcast({ type: "count", count: count() });

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!data || data.type !== "msg") return;

    const now = Date.now();
    if (now - ws.lastMsg < 500) return; // anti-spam
    ws.lastMsg = now;

    const pseudo = clean(data.pseudo, MAX_PSEUDO) || "Anonyme";
    const text = clean(data.text, MAX_TEXT);
    if (!text) return;

    const msg = { pseudo, text, time: now };
    messages.push(msg);
    while (messages.length > MAX_MESSAGES) messages.shift();
    broadcast({ type: "msg", message: msg });
  });

  ws.on("close", () => broadcast({ type: "count", count: count() }));
});

// Ping régulier pour garder les connexions vivantes (proxy Render) et nettoyer les mortes
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
  broadcast({ type: "count", count: count() });
}, 30000);

server.listen(PORT, () => console.log("Chat lancé sur le port " + PORT));
