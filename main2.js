const { app, BrowserWindow } = require('electron');
const { SerialPort } = require('serialport');
const { ReadlineParser } = require('@serialport/parser-readline');
const http = require('http');
const WebSocket = require('ws');

const config = require("./config.json");
const mysql = require("mysql2/promise");

let db;

// ======================
// MYSQL CONNECTION
// ======================
async function createConnection() {
  try {
    console.log("[MYSQL] MENCOBA MENGHUBUNGKAN KE DATABASE...");

  db = await mysql.createConnection({
    host: config.mysql_host,
    user: config.mysql_user,
    password: config.mysql_password,
    database: config.mysql_database,
    port: config.mysql_port
  });

    console.log("[MYSQL] KONEKSI BERHASIL!");
  } catch (err) {
    console.error("==============================================");
    console.error("[MYSQL ERROR] GAGAL TERHUBUNG!");
    console.error("PESAN:", err.message);

    if (err.code === 'ER_BAD_DB_ERROR')
      console.error("PENYEBAB: DATABASE TIDAK ADA.");

    if (err.code === 'ER_ACCESS_DENIED_ERROR')
      console.error("PENYEBAB: USER/PASSWORD SALAH.");

    console.error("==============================================");
  }
}

async function ensureConnection() {
  if (!db) {
    await createConnection();
    return;
  }

  try {
    await db.query("SELECT 1");
  } catch (err) {
    console.warn("[MYSQL] Koneksi putus → mencoba reconnect...");
    await createConnection();
  }
}

let overlayWindow;
let serialPort;

// ======================
// GLOBAL DATA
// ======================
let beratWeightScale = 0;
let beratData = 0;
let dimensiData = { p: 0, l: 0, t: 0 };

const clientsInput = new Set();

let overlayData = {
  plat_nomor: "",
  jbi: 0,
  berat: 0,
  berat_lebih: 0,
  persentase: 0,
  tilang: "",
};

// ======================
// BERAT PARSER
// ======================
function parseBerat(data) {
  if (!data) return 0;

  const parser = config.regexParser
    ? new RegExp(config.regexParser, "g")
    : /\d+/g;

  const match = data.match(parser);
  if (!match) return 0;

  const num = parseInt(match[1] || match[0]);
  return isNaN(num) ? 0 : num;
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
    autoOpen: false
  });

  const safeClose = (reason) => {
    if (serialPort.isOpen) {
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
  };

  serialPort.open((err) => {
    if (err) {
      let msg = "";

      if (err.message.includes("ENOENT"))
        msg = `PORT ${config.portName} TIDAK DITEMUKAN!`;

      else if (err.message.includes("EACCES"))
        msg = `AKSES KE ${config.portName} DITOLAK. PORT DIPAKAI APLIKASI LAIN.`;

      else
        msg = `GAGAL MEMBUKA PORT ${config.portName}: ${err.message}`;

      safeClose(msg);
      return;
    }

    console.log("SERIAL PORT BERHASIL DIBUKA:", config.portName);
  });

  const parser = serialPort.pipe(new ReadlineParser({ delimiter: '\r\n' }));

  parser.on('data', (data) => {
    try {
      beratWeightScale = data;
      const beratParsed = parseBerat(data);

      if (beratParsed != null) {
        beratData = beratParsed;

        if (overlayWindow)
          overlayWindow.webContents.send('update-berat', beratData);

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
// DIMENSI
// ======================
async function getDimensiFromDB() {
  const id = config.timbangan_id;

  try {
    await ensureConnection();

    const [rows] = await db.query(
      "SELECT panjang, lebar, tinggi FROM sensor_dimensi WHERE timbangan_id = ?",
      [id]
    );

    if (!rows.length) return null;

    return {
      p: rows[0].panjang,
      l: rows[0].lebar,
      t: rows[0].tinggi,
    };

  } catch (err) {
    console.error("[MYSQL ERROR] getDimensi:", err.message);
    return null;
  }
}

let dimensiInterval = null;
async function initDimensi() {
  if (dimensiInterval) return; // ⛔ cegah interval dobel

  dimensiInterval = setInterval(async () => {
    const dimensi = await getDimensiFromDB();

    if (!dimensi) return;

    dimensiData = dimensi;
    broadcastDimensi(dimensiData);

    if (overlayWindow)
      overlayWindow.webContents.send('update-dimensi', dimensiData);
  }, 2000);
}

// ======================
// WEBSOCKET SERVER (MULTI-ENDPOINT)
// ======================
const server = http.createServer();
const wssBerat = new WebSocket.Server({ noServer: true });
const wssDimensi = new WebSocket.Server({ noServer: true });
const wssInput = new WebSocket.Server({ noServer: true });

server.on("error", (err) => {
  console.error("[WS SERVER ERROR]", err.message);
});

// ======================
// WS BERAT
// ======================
wssBerat.on('connection', (ws) => {
  console.log('[WS BERAT] Client connected');
  ws.send(JSON.stringify({ berat_timbangs: beratData }));

  ws.on('close', () => console.log('[WS BERAT] Client disconnected'));
});

// ======================
// WS DIMENSI
// ======================
wssDimensi.on('connection', (ws) => {
  console.log('[WS DIMENSI] Client connected');
  ws.send(JSON.stringify(dimensiData));

  ws.on('close', () => console.log('[WS DIMENSI] Client disconnected'));
});

// ======================
// WS INPUT
// ======================
wssInput.on('connection', (ws, request) => {
  clientsInput.add(ws);
  console.log(`[CONNECTED INPUT] ${request.socket.remoteAddress}`);

  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message);

      overlayData = {
        plat_nomor: data.plat_nomor ?? "",
        jbi: data.jbi ?? 0,
        berat: data.berat ?? 0,
        berat_lebih: data.berat_lebih ?? 0,
        persentase: data.persentase ?? 0,
        tilang: data.tilang ?? ""
      };

      const reply = JSON.stringify({
        status: "ok",
        message: "Data berhasil diterima",
        data
      });

      clientsInput.forEach(client => {
        if (client.readyState === WebSocket.OPEN) client.send(reply);
      });

      if (overlayWindow)
        overlayWindow.webContents.send('update-overlay', overlayData);

    } catch (err) {
      ws.send(JSON.stringify({
        status: "error",
        message: "FORMAT JSON SALAH"
      }));
    }
  });

  ws.on('close', () => {
    clientsInput.delete(ws);
    console.log("[DISCONNECTED INPUT]");
  });
});

// ======================
// HTTP UPGRADE HANDLER
// ======================
server.on('upgrade', (request, socket, head) => {
  const path = request.url;

  if (path === '/dimensi') {
    wssDimensi.handleUpgrade(request, socket, head, ws =>
      wssDimensi.emit('connection', ws, request)
    );

  } else if (path === '/input') {
    wssInput.handleUpgrade(request, socket, head, ws =>
      wssInput.emit('connection', ws, request)
    );

  } else if (path === '/' || path === '' || path === '/berat') {
    wssBerat.handleUpgrade(request, socket, head, ws =>
      wssBerat.emit('connection', ws, request)
    );

  } else {
    console.warn("[WS] PATH TIDAK DIKENAL:", path);
    socket.destroy();
  }
});

// ======================
// LISTEN LAN
// ======================
server.listen(config.wsPort, "0.0.0.0", () => {
  console.log('[WS SERVER] Listening at ws://0.0.0.0:' + config.wsPort);
});

// ======================
// BROADCAST
// ======================
function broadcastBerat(data) {
  wssBerat.clients.forEach(c => {
    if (c.readyState === WebSocket.OPEN)
      c.send(JSON.stringify(data));
  });
}

function broadcastDimensi(data) {
  wssDimensi.clients.forEach(c => {
    if (c.readyState === WebSocket.OPEN)
      c.send(JSON.stringify(data));
  });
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
      contextIsolation: false
    }
  });

  overlayWindow.loadFile('overlay.html');
}

// ======================
// PRINT LOOP
// ======================
function printLoop() {
  setInterval(() => {
    console.clear();

    const beratStr = beratData.toString().padEnd(6, ' ');

    if (config.isDimensi) {
      console.log(`BERAT: ${beratStr} | P:${dimensiData.p} L:${dimensiData.l} T:${dimensiData.t}`);
    } else {
      console.log(`Weight Scale: ${beratWeightScale} → ${beratStr}`);
    }

  }, 200);
}

// ======================
// STARTUP
// ======================
app.whenReady().then(async () => {
  if (config.isDimensi) {
    await createConnection();
    initDimensi();
  }

  initSerial();
  createOverlay();
  printLoop();
});

// ======================
// CLEANUP
// ======================
app.on('window-all-closed', () => {
  if (serialPort && serialPort.isOpen) serialPort.close();

  wssBerat.close();
  wssDimensi.close();
  wssInput.close();
  server.close();

  app.quit();
});
