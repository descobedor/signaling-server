const express = require("express");
const { v4: uuidv4 } = require("uuid");
const WebSocket = require("ws");
const http = require("http");
const cors = require("cors");

const app = express();
app.use(cors());

const server = http.createServer(app);

const channels = {}; 
// Estructura: { uuid: { clients: Set<WebSocket>, history: [], alias: string, waiterActive: boolean } }

// Crear mesa nueva
app.get("/new", (req, res) => {
  const alias = req.query.alias;
  if (!alias) return res.status(400).json({ error: "Alias requerido" });

  const exists = Object.values(channels).some(
    (ch) => ch.alias?.toLowerCase() === alias.toLowerCase()
  );
  if (exists) return res.status(400).json({ error: "Alias ya en uso" });

  const uuid = uuidv4();
  channels[uuid] = { clients: new Set(), history: [], alias, waiterActive: false };
  console.log(`🆕 Mesa creada: ${alias} (${uuid})`);
  res.json({ uuid, alias });
});

const wss = new WebSocket.Server({ server });

wss.on("connection", (ws, req) => {
  const [path, queryString] = req.url.replace(/^\/+/, "").split("?");
  const uuid = path;
  const params = new URLSearchParams(queryString);

  if (!channels[uuid]) {
    ws.close(4000, "Mesa no existe o fue cerrada");
    return;
  }

  const role = params.get("role") || "client";
  if (role === "waiter") {
    channels[uuid].waiterActive = true;
    console.log(`👨‍🍳 Camarero conectado en mesa ${uuid} (${channels[uuid].alias})`);
  } else {
    console.log(`👤 Cliente conectado en mesa ${uuid} (${channels[uuid].alias})`);
  }

  channels[uuid].clients.add(ws);

  // 🔹 Enviar historial completo al cliente que acaba de entrar
  ws.send(JSON.stringify({ type: "history", data: channels[uuid].history }));

  ws.on("message", (msg) => {
    try {
      const data = JSON.parse(msg);

      if (data.type === "message") {
        const enriched = {
          id: uuidv4(),
          action: data.data.action,
          timestamp: new Date().toISOString(),
          status: "pending",
        };
        channels[uuid].history.push(enriched);
        broadcast(uuid, { type: "message", data: enriched });

      } else if (data.type === "confirmation") {
        const target = channels[uuid].history.find((m) => m.id === data.id);
        if (target) {
          target.status = "confirmed";
          broadcast(uuid, {
            type: "confirmation",
            data: { id: target.id, status: "confirmed", action: target.action },
          });
        }

      } else if (data.type === "cancellation") {
        const target = channels[uuid].history.find((m) => m.id === data.id);
        if (target) {
          target.status = "cancelled";
          target.reason = data.origin === "client" ? "canceled by client" : "cancelled by waiter";
        }
        broadcast(uuid, {
          type: "cancellation",
          data: {
            id: data.id,
            status: "cancelled",
            reason: target?.reason,
            action: target?.action,
          },
        });

      } else if (data.type === "closeTable") {
        console.log(`🔒 Cerrando mesa ${uuid}`);
        if (channels[uuid]) {
          for (const client of channels[uuid].clients) {
            client.close(1000, "Mesa cerrada por camarero");
          }
          delete channels[uuid];
        }
      }
    } catch (err) {
      console.error("Error procesando mensaje:", err);
    }
  });

  ws.on("close", (code, reason) => {
    if (!channels[uuid]) return;
    channels[uuid].clients.delete(ws);

    if (role === "waiter") {
      channels[uuid].waiterActive = false;
      console.log(`❌ Camarero desconectado de mesa ${uuid}`);
      // 🔹 cerrar mesa automáticamente si el camarero se va
      for (const client of channels[uuid].clients) {
        client.close(1000, "Mesa cerrada por falta de camarero");
      }
      delete channels[uuid];
    } else {
      console.log(`👋 Cliente desconectado de mesa ${uuid}`);
    }
  });
});

function broadcast(uuid, message) {
  if (!channels[uuid]) return;
  for (const client of channels[uuid].clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify(message));
    }
  }
}

server.listen(8080, "0.0.0.0", () => {
  console.log("🚀 Servidor escuchando en puerto 8080");
});
