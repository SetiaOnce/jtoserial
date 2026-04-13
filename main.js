const { app, BrowserWindow } = require("electron");
const { SerialPort } = require("serialport");
const { ReadlineParser } = require("@serialport/parser-readline");
const http = require("http");
const WebSocket = require("ws");
const os = require("os");

const config = require("./config.json");

let overlayWindow;
let serialPort;

// ======================
// GLOBAL DATA
// ======================
let beratWeightScale = 0;
let beratData = 0;

let overlayData = {
  plat_nomor: "",
  jbi: 0,
  berat: 0,
  berat_lebih: 0,
  persentase: 0,
  tilang: "",
};

// metadata untuk “last write wins”
let overlayRev = 0;
let overlayMeta = {
  updatedAt: null,
  updatedBy: null,
};

// ======================
// HELPERS
// ======================
function getLanIPs() {
  const nets = os.networkInterfaces();
  const results = [];

  for (const name of Object.keys(nets)) {
    for (const net of nets[name] || []) {
      if (net.family === "IPv4" && !net.internal) results.push(net.address);
    }
  }
  return results;
}

function safeJsonParse(buf) {
  try {
    return { ok: true, data: JSON.parse(buf) };
  } catch {
    return { ok: false, data: null };
  }
}

function wsSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function nowISO() {
  return new Date().toISOString();
}

// ======================
// BERAT PARSER
// ======================
function parseBerat(data) {
  if (!data) return 0;

  const parser = config.regexParser ? new RegExp(config.regexParser, "g") : /\d+/g;
  const match = data.match(parser);
  if (!match) return 0;

  const num = parseInt(match[1] || match[0], 10);
  return Number.isNaN(num) ? 0 : num;
}

// ======================
// SERIAL PORT HANDLING
// ======================
function initSerial() {
  serialPort = new SerialPort({
    path: config.portName,
    baudRate: config.baudRate,
    dataBits: config.dataBits,
    parity: config.parity,
    stopBits: config.stopBits,
    autoOpen: false,
  });

  const safeClose = (reason) => {
    try {
      if (serialPort && serialPort.isOpen) {
        serialPort.close(() => {
          console.error("==========================================================");
          console.error(" SERIAL CONNECTION CLOSED →", reason);
          console.error("==========================================================");
        });
      } else {
        console.error("==========================================================");
        console.error(" SERIAL NOT OPEN →", reason);
        console.error("==========================================================");
      }
    } catch (e) {
      console.error("[SERIAL SAFE CLOSE ERROR]", e.message);
    }
  };

  serialPort.open((err) => {
    if (err) {
      let msg = "";
      if (err.message.includes("ENOENT")) msg = `PORT ${config.portName} TIDAK DITEMUKAN!`;
      else if (err.message.includes("EACCES"))
        msg = `AKSES KE ${config.portName} DITOLAK. PORT DIPAKAI APLIKASI LAIN.`;
      else msg = `GAGAL MEMBUKA PORT ${config.portName}: ${err.message}`;

      safeClose(msg);
      return;
    }

    console.log("SERIAL PORT BERHASIL DIBUKA:", config.portName);
  });

  const parser = serialPort.pipe(new ReadlineParser({ delimiter: "\r\n" }));

  parser.on("data", (data) => {
    try {
      beratWeightScale = data;

      const beratParsed = parseBerat(data);
      if (beratParsed != null) {
        beratData = beratParsed;

        if (overlayWindow) overlayWindow.webContents.send("update-berat", beratData);

        broadcastBerat({ berat_timbangs: beratData });
      }
    } catch (err) {
      console.error("[PARSER ERROR]", err.message, "DATA:", data);
    }
  });

  serialPort.on("error", (err) => {
    console.error("==========================================================");
    console.error("[SERIAL ERROR] →", err.message);

    if (
      err.message.includes("IO error") ||
      err.message.includes("Disconnected") ||
      err.message.includes("returned no data")
    ) {
      safeClose("DEVICE TERPUTUS / KABEL COPOT");
    }

    console.error("==========================================================");
  });
}

// ======================
// WEBSOCKET SERVER (MULTI-ENDPOINT)
// ======================
const server = http.createServer();

const wssBerat = new WebSocket.Server({ noServer: true });
const wssInput = new WebSocket.Server({ noServer: true });

server.on("error", (err) => {
  console.error("[WS SERVER ERROR]", err.message);
});

// ======================
// HEARTBEAT
// ======================
function heartbeat() {
  this.isAlive = true;
}

function setupHeartbeat(wss, label) {
  wss.on("connection", (ws) => {
    ws.isAlive = true;
    ws.on("pong", heartbeat);

    ws.on("error", (e) => {
      console.warn(`[${label}] WS ERROR:`, e.message);
    });
  });

  const interval = setInterval(() => {
    wss.clients.forEach((ws) => {
      if (ws.isAlive === false) return ws.terminate();
      ws.isAlive = false;
      ws.ping();
    });
  }, 15000);

  wss.on("close", () => clearInterval(interval));
}

setupHeartbeat(wssBerat, "WS BERAT");
setupHeartbeat(wssInput, "WS INPUT");

// ======================
// WS BERAT
// ======================
wssBerat.on("connection", (ws, request) => {
  console.log("[WS BERAT] Client connected:", request.socket.remoteAddress);
  wsSend(ws, { berat_timbangs: beratData });
  ws.on("close", () => console.log("[WS BERAT] Client disconnected"));
});

// ======================
// WS INPUT (MULTI WRITER, LAST WRITE WINS)
// - Tidak ada lock
// - Setiap message = 1 overlayData utuh
// - Server broadcast overlay terbaru ke semua client + overlay window
// ======================
const clientsInput = new Set();
let inputClientSeq = 0;

function makeClientId(request) {
  inputClientSeq += 1;
  const remote = request?.socket?.remoteAddress || "unknown";
  return `${remote}#${inputClientSeq}`;
}

function broadcastOverlay(payload) {
  clientsInput.forEach((client) => wsSend(client, payload));
}

function buildOverlayPayload(extra = {}) {
  return {
    status: "ok",
    type: "overlay",
    rev: overlayRev,
    meta: overlayMeta,
    data: overlayData,
    ...extra,
  };
}

function normalizeOverlayInput(data) {
  // memastikan satu paket input lengkap (atomic)
  return {
    plat_nomor: data.plat_nomor ?? "",
    jbi: data.jbi ?? 0,
    berat: data.berat ?? 0,
    berat_lebih: data.berat_lebih ?? 0,
    persentase: data.persentase ?? 0,
    tilang: data.tilang ?? "",
  };
}

wssInput.on("connection", (ws, request) => {
  clientsInput.add(ws);

  const clientId = makeClientId(request);
  const remote = request.socket.remoteAddress;

  console.log(`[CONNECTED INPUT] ${remote} as ${clientId}`);

  // kirim state awal overlay terbaru
  wsSend(ws, {
    type: "hello",
    clientId,
    rev: overlayRev,
    meta: overlayMeta,
    data: overlayData,
  });

  ws.on("message", (message) => {
    const parsed = safeJsonParse(message);
    if (!parsed.ok) {
      return wsSend(ws, { status: "error", type: "error", message: "FORMAT JSON SALAH" });
    }

    const data = parsed.data || {};

    // optional: allow client request latest state
    const action = (data.action || "").toString().toLowerCase();
    if (action === "get") {
      return wsSend(ws, buildOverlayPayload({ message: "latest" }));
    }

    // === LAST WRITE WINS ===
    // setiap pesan dianggap update utuh, jadi tidak ada “timpa sebagian”
    overlayData = normalizeOverlayInput(data);
    overlayRev += 1;
    overlayMeta = {
      updatedAt: nowISO(),
      updatedBy: clientId,
      remote,
    };

    const reply = buildOverlayPayload({ message: "Data berhasil diterima" });

    // broadcast ke semua client input
    broadcastOverlay(reply);

    // update overlay window electron
    if (overlayWindow) overlayWindow.webContents.send("update-overlay", overlayData);
  });

  ws.on("close", () => {
    clientsInput.delete(ws);
    console.log(`[DISCONNECTED INPUT] ${clientId}`);
  });
});

// ======================
// HTTP UPGRADE HANDLER
// ======================
server.on("upgrade", (request, socket, head) => {
  const path = request.url;

  if (path === "/input") {
    wssInput.handleUpgrade(request, socket, head, (ws) =>
      wssInput.emit("connection", ws, request)
    );
    return;
  }

  if (path === "/" || path === "" || path === "/berat") {
    wssBerat.handleUpgrade(request, socket, head, (ws) => wssBerat.emit("connection", ws, request));
    return;
  }

  console.warn("[WS] PATH TIDAK DIKENAL:", path);
  socket.destroy();
});

// ======================
// LISTEN LAN
// ======================
function startWsServer() {
  const host = config.wsHost || "0.0.0.0";
  const port = config.wsPort;

  server.listen(port, host, () => {
    const ips = getLanIPs();
    console.log(`[WS SERVER] Listening at ws://${host}:${port}`);
    if (ips.length) {
      console.log("[WS SERVER] Akses dari PC lain pakai salah satu IP ini:");
      ips.forEach((ip) => console.log(`  - ws://${ip}:${port}/berat`));
      ips.forEach((ip) => console.log(`  - ws://${ip}:${port}/input`));
    } else {
      console.log("[WS SERVER] Tidak menemukan LAN IP (cek network interface).");
    }
  });
}

// ======================
// BROADCAST
// ======================
function broadcastBerat(data) {
  wssBerat.clients.forEach((c) => wsSend(c, data));
}

// ======================
// OVERLAY WINDOW
// ======================
function createOverlay() {
  overlayWindow = new BrowserWindow({
    width: 160,
    height: 32,
    x: 0,
    y: 0,
    frame: false,
    transparent: true,
    alwaysOnTop: true,
    skipTaskbar: true,
    resizable: false,
    webPreferences: {
      nodeIntegration: true,
      contextIsolation: false,
    },
  });

  overlayWindow.loadFile("overlay.html");
}

// ======================
// PRINT LOOP
// ======================
function printLoop() {
  setInterval(() => {
    console.clear();
    const beratStr = beratData.toString().padEnd(6, " ");
    console.log(`Weight Scale: ${beratWeightScale} → ${beratStr}`);
  }, 200);
}

// ======================
// STARTUP
// ======================
app.whenReady().then(() => {
  startWsServer();
  initSerial();
  createOverlay();
  printLoop();
});

// ======================
// CLEANUP
// ======================
app.on("window-all-closed", () => {
  try {
    if (serialPort && serialPort.isOpen) serialPort.close();
  } catch {}

  try {
    wssBerat.close();
    wssInput.close();
    server.close();
  } catch {}

  app.quit();
});
