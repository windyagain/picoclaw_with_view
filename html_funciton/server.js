import express from "express";
import fetch from "node-fetch";
import path from "path";
import { fileURLToPath } from "url";
import { createServer } from "http";
import { WebSocketServer } from "ws";

const app = express();

const PORT = process.env.PORT || 3000;
// 預設連到本機安裝的 PicoClaw HTTP API
// 可用環境變數 PICOCLAW_BASE_URL 覆蓋，例如 Docker 內用 host.docker.internal
const PICOCLAW_BASE_URL =
  process.env.PICOCLAW_BASE_URL || "http://127.0.0.1:18790";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

// 呼叫 PicoClaw，回傳 { answer } 或丟錯
async function callPicoClaw(text, session_id) {
  const url = `${PICOCLAW_BASE_URL.replace(/\/$/, "")}/api/message`;
  const payload = { text, session_id };
  console.log(">> PicoClaw:", url, payload);

  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });

  if (!res.ok) {
    const body = await res.text();
    console.error("!! PicoClaw HTTP error", res.status, body);
    throw new Error(`PicoClaw ${res.status}: ${body}`);
  }

  const data = await res.json();
  const answer = data.answer || data.message || "";
  console.log("<< PicoClaw OK", { session_id: data.session_id });
  return answer;
}

// 保留 HTTP 介面，方便 curl 或相容
app.post("/api/chat", async (req, res) => {
  try {
    console.log("======== /api/chat (HTTP) ========");
    console.log("Incoming request body:", req.body);

    const { text, session_id } = req.body || {};

    if (!text) {
      res.status(400).json({ error: "text is required" });
      return;
    }

    const answer = await callPicoClaw(text, session_id);
    res.json({ answer });
  } catch (err) {
    console.error("!! /api/chat server error:", err);
    res.status(502).json({ error: "server error", detail: String(err.message) });
  }
});

// 同一 port 起 HTTP + WebSocket
const server = createServer(app);
const wss = new WebSocketServer({ server });

wss.on("connection", (ws, req) => {
  const addr = req.socket.remoteAddress;
  console.log("WS connected:", addr);

  ws.on("message", async (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type !== "chat" || !msg.text) {
        ws.send(JSON.stringify({ type: "error", message: "need type:'chat' and text" }));
        return;
      }
      const { text, session_id } = msg;
      console.log("======== WS chat ========", { text, session_id });

      const answer = await callPicoClaw(text, session_id || "");
      ws.send(JSON.stringify({ type: "chat", answer }));
    } catch (err) {
      console.error("!! WS handler error:", err);
      ws.send(JSON.stringify({ type: "error", message: err.message }));
    }
  });

  ws.on("close", () => console.log("WS closed:", addr));
});

server.listen(PORT, () => {
  console.log(`PicoClaw WebUI http://localhost:${PORT} (HTTP + WebSocket)`);
});

