// Render free web service relay v2: phone WS <-> VM agent pool WS.
// v2 fixes (2026-12-27): buffer client frames while waiting for an agent
// (v1 dropped the trojan header if pairing waited), cancel waiters whose
// client already left (v1 leaked the agent conn), skip dead agents in
// offerAgent, ping/pong-terminate stale idle agents, and pairing ack:
// agent must ack within 4s or relay closes it and retries the next agent
// (client frames are buffered, so retry is safe). Max 3 attempts / 15s.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const SECRET = process.env.RELAY_SECRET || '';
if (!SECRET) { console.error('RELAY_SECRET missing'); process.exit(1); }

const idleAgents = [];
const waiters = [];

function tryTake() {
  while (idleAgents.length) {
    const a = idleAgents.shift();
    if (a.readyState === 1 && a.isAlive !== false) return a;
    try { a.terminate(); } catch {}
  }
  return null;
}

function takeAgent(timeoutMs) {
  return new Promise((resolve) => {
    const a = tryTake();
    if (a) return resolve(a);
    const w = { resolve, timer: null, cancelled: false };
    w.timer = setTimeout(() => {
      const i = waiters.indexOf(w);
      if (i >= 0) waiters.splice(i, 1);
      resolve(w.cancelled ? null : tryTake());
    }, timeoutMs);
    w.cancel = () => {
      w.cancelled = true;
      clearTimeout(w.timer);
      const i = waiters.indexOf(w);
      if (i >= 0) waiters.splice(i, 1);
      resolve(null);
    };
    waiters.push(w);
    takeAgent.lastWaiter = w;
  });
}

function offerAgent(ws) {
  if (ws.readyState !== 1) return;
  while (waiters.length) {
    const w = waiters.shift();
    if (w.cancelled) continue;
    clearTimeout(w.timer);
    w.resolve(ws);
    return;
  }
  idleAgents.push(ws);
}

const server = http.createServer(async (req, res) => {
  if (req.url === '/healthz') { res.writeHead(200); return res.end('ok\n'); }
  const agent = await takeAgent(15000);
  if (!agent) { res.writeHead(503); return res.end('no agent\n'); }
  const chunks = [];
  let done = false;
  const finish = () => {
    if (done) return; done = true;
    const raw = Buffer.concat(chunks);
    const idx = raw.indexOf('\r\n\r\n');
    if (idx < 0) { res.writeHead(502); return res.end('bad upstream\n'); }
    const head = raw.slice(0, idx).toString('latin1');
    const status = parseInt((head.split(' ')[1] || '502'), 10);
    res.writeHead(status, { 'Content-Type': 'text/plain' });
    res.end(raw.slice(idx + 4));
  };
  agent.on('message', (d) => chunks.push(Buffer.from(d)));
  agent.on('close', finish);
  agent.on('error', finish);
  setTimeout(() => { try { agent.close(); } catch {} finish(); }, 15000);
  agent.send(JSON.stringify({ path: req.url, http: true }));
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  wss.handleUpgrade(req, socket, head, (ws) => {
    if (url.pathname === '/agent') {
      if (url.searchParams.get('key') !== SECRET) { ws.close(4403); return; }
      ws.isAgent = true;
      ws.isAlive = true;
      ws.on('pong', () => { ws.isAlive = true; });
      offerAgent(ws);
      return;
    }
    // Client connection. Buffer frames from the first instant.
    const buffered = [];
    let live = null; // paired agent once acked
    let clientGone = false;
    ws.on('message', (d) => {
      if (live && live.readyState === 1) live.send(d);
      else if (buffered.length < 256) buffered.push(d);
    });
    ws.on('close', () => {
      clientGone = true;
      if (live) { try { live.close(); } catch {} }
    });
    ws.on('error', () => { clientGone = true; });

    (async () => {
      const deadline = Date.now() + 15000;
      for (let attempt = 0; attempt < 3 && !clientGone; attempt++) {
        const waitMs = Math.max(0, deadline - Date.now());
        if (!waitMs) break;
        const agent = await takeAgent(waitMs);
        if (!agent) break;
        if (clientGone) { try { agent.close(); } catch {} return; }
        const ok = await new Promise((resolve) => {
          let settled = false;
          const settle = (v) => { if (!settled) { settled = true; resolve(v); } };
          const timer = setTimeout(() => settle(false), 4000);
          agent.once('message', (d) => {
            clearTimeout(timer);
            // First frame should be ack JSON; anything else = payload, keep it.
            let isAck = false;
            try { isAck = JSON.parse(d.toString()).ack === 1; } catch {}
            if (!isAck && ws.readyState === 1) ws.send(d);
            settle(true);
          });
          agent.once('close', () => { clearTimeout(timer); settle(false); });
          agent.once('error', () => { clearTimeout(timer); settle(false); });
          try {
            agent.send(JSON.stringify({ path: req.url, ack: 1 }));
          } catch { clearTimeout(timer); settle(false); }
        });
        if (!ok) { try { agent.terminate(); } catch {} continue; }
        if (clientGone) { try { agent.close(); } catch {} return; }
        live = agent;
        for (const d of buffered.splice(0)) {
          if (agent.readyState === 1) agent.send(d);
        }
        agent.on('message', (d) => { if (ws.readyState === 1) ws.send(d); });
        const closeBoth = () => {
          try { ws.close(); } catch {}
          try { agent.close(); } catch {}
        };
        ws.on('close', closeBoth); ws.on('error', closeBoth);
        agent.on('close', closeBoth); agent.on('error', closeBoth);
        return;
      }
      if (!clientGone) { try { ws.close(4503, 'no agent'); } catch {} }
    })();
  });
});

// Keepalive: ping idle agents, terminate ones that missed a pong.
setInterval(() => {
  for (let i = idleAgents.length - 1; i >= 0; i--) {
    const a = idleAgents[i];
    if (a.readyState !== 1 || a.isAlive === false) {
      idleAgents.splice(i, 1);
      try { a.terminate(); } catch {}
      continue;
    }
    a.isAlive = false;
    try { a.ping(); } catch { idleAgents.splice(i, 1); }
  }
}, 20000);

server.listen(PORT, () => console.log('relay listening', PORT));
