const express = require("express");
const { v4: uuidv4 } = require("uuid");
const WebSocket = require("ws");
const http = require("http");
const cors = require("cors");

const app = express();
app.use(cors());

const server = http.createServer(app);

const channels = {};
// { uuid: { clients:Set<WebSocket>, history:[], alias, waiterActive:boolean, graceTimer:Timeout|null } }

const GRACE_MS = parseInt(process.env.WAITER_GRACE_MS || "120000", 10); // 2 min por defecto

// Crear mesa
app.get("/new", (req, res) => {
  const alias = req.query.alias;
  if (!alias) return res.status(400).json({ error: "Alias requerido" });

  const exists = Object.values(channels).some(
    (ch) => ch.alias?.toLowerCase() === alias.toLowerCase()
  );
  if (exists) return res.status(400).json({ error: "Alias ya en uso" });

  const uuid = uuidv4();
  channels[uuid] = { clients: new Set(), history: [], alias, waiterActive: false, graceTimer: null };
  console.log(`🆕 Mesa creada: ${alias} (${uuid})`);
  res.json({ uuid, alias });
});

const wss = new WebSocket.Server({ server });

function broadcast(uuid, message) {
  if (!channels[uuid]) return;
  for (const client of channels[uuid].clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify(message));
    }
  }
}

wss.on("connection", (ws, req) => {
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });

  const [path, queryString] = req.url.replace(/^\/+/, "").split("?");
  const uuid = path;
  const params = new URLSearchParams(queryString);
  const role = params.get("role") || "client";

  if (!channels[uuid]) {
    ws.close(4000, "Mesa no existe o fue cerrada");
    return;
  }

  channels[uuid].clients.add(ws);

  if (role === "waiter") {
    channels[uuid].waiterActive = true;
    if (channels[uuid].graceTimer) {
      clearTimeout(channels[uuid].graceTimer);
      channels[uuid].graceTimer = null;
    }
    console.log(`👨‍🍳 Waiter conectado en ${uuid} (${channels[uuid].alias})`);
  } else {
    console.log(`👤 Cliente conectado en ${uuid} (${channels[uuid].alias})`);
  }

  // Enviar historial al entrar
  ws.send(JSON.stringify({ type: "history", data: channels[uuid].history }));

  ws.on("message", (raw) => {
    try {
      const data = JSON.parse(raw);

      if (data.type === "message") {
        const enriched = {
          id: uuidv4(),
          action: data.data.action,           // "service" | "bill" | "cancel"
          timestamp: new Date().toISOString(),
          status: "pending",
        };
        channels[uuid].history.push(enriched);
        broadcast(uuid, { type: "message", data: enriched });

      } else if (data.type === "confirmation") {
        const target = channels[uuid].history.find((m) => m.id === data.id);
        if (target) {
          target.status = "confirmed";
          broadcast(uuid, { type: "confirmation", data: { id: target.id, status: "confirmed", action: target.action } });
        }

      } else if (data.type === "cancellation") {
        const target = channels[uuid].history.find((m) => m.id === data.id);
        if (target) {
          target.status = "cancelled";
          target.reason = data.origin === "client" ? "canceled by client" : "cancelled by waiter";
        }
        broadcast(uuid, { type: "cancellation", data: { id: data.id, status: "cancelled", reason: target?.reason, action: target?.action } });

      } else if (data.type === "closeTable") {
        console.log(`🔒 Cerrando mesa ${uuid} (por waiter)`);
        if (channels[uuid]) {
          for (const client of channels[uuid].clients) {
            client.close(1000, "Mesa cerrada por camarero");
          }
          delete channels[uuid];
        }
      }
    } catch (e) {
      console.error("Error procesando mensaje:", e);
    }
  });

  ws.on("close", (code, reason) => {
    if (!channels[uuid]) return;
    channels[uuid].clients.delete(ws);

    if (role === "waiter") {
      // NO cerrar inmediatamente: iniciamos periodo de gracia
      channels[uuid].waiterActive = false;
      console.log(`❌ Waiter desconectado de ${uuid}. Esperando reconexión ${GRACE_MS}ms...`);
      if (!channels[uuid].graceTimer) {
        channels[uuid].graceTimer = setTimeout(() => {
          if (!channels[uuid]) return;
          // Si aún no hay waiter, cerramos mesa y clientes
          if (!channels[uuid].waiterActive) {
            console.log(`⏱️ Grace period agotado. Cerrando mesa ${uuid}`);
            for (const client of channels[uuid].clients) {
              client.close(1000, "Mesa cerrada por falta de camarero");
            }
            delete channels[uuid];
          } else {
            channels[uuid].graceTimer = null;
          }
        }, GRACE_MS);
      }
    } else {
      console.log(`👋 Cliente desconectado de ${uuid}`);
    }
  });
});

// Heartbeat para mantener WS activos detrás de proxies
const HEARTBEAT_MS = parseInt(process.env.HEARTBEAT_MS || "30000", 10);
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, HEARTBEAT_MS);

wss.on("close", () => clearInterval(interval));

server.listen(8080, "0.0.0.0", () => {
  console.log("🚀 Servidor escuchando en puerto 8080");
});
