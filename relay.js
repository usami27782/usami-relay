// Render free web service relay: phone WS <-> VM agent pool WS.
// Agent connections idle in pool; each client WS pairs with one agent conn.
// First frame to agent: JSON {path, http?}. Then binary payload splicing.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const SECRET = process.env.RELAY_SECRET || '';
if (!SECRET) { console.error('RELAY_SECRET missing'); process.exit(1); }

const idleAgents = [];
const waiters = [];

function takeAgent(timeoutMs) {
  return new Promise((resolve) => {
    const tryTake = () => {
      while (idleAgents.length) {
        const a = idleAgents.shift();
        if (a.readyState === 1) return a;
      }
      return null;
    };
    const a = tryTake();
    if (a) return resolve(a);
    const w = { resolve, timer: null };
    w.timer = setTimeout(() => {
      const i = waiters.indexOf(w);
      if (i >= 0) waiters.splice(i, 1);
      resolve(tryTake());
    }, timeoutMs);
    waiters.push(w);
  });
}

function offerAgent(ws) {
  while (waiters.length) {
    const w = waiters.shift();
    clearTimeout(w.timer);
    w.resolve(ws);
    return;
  }
  idleAgents.push(ws);
}

const server = http.createServer(async (req, res) => {
  if (req.url === '/healthz') { res.writeHead(200); return res.end('ok\n'); }
  // Plain HTTP (hello test): forward via agent pool.
  const agent = await takeAgent(20000);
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
  setTimeout(() => { try { agent.close(); } catch {} finish(); }, 20000);
  agent.send(JSON.stringify({ path: req.url, http: true }));
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  wss.handleUpgrade(req, socket, head, (ws) => {
    if (url.pathname === '/agent') {
      if (url.searchParams.get('key') !== SECRET) { ws.close(4403); return; }
      ws.isAgent = true;
      offerAgent(ws);
      return;
    }
    // Client connection: pair with an agent.
    (async () => {
      const agent = await takeAgent(20000);
      if (!agent) { ws.close(4503, 'no agent'); return; }
      agent.send(JSON.stringify({ path: req.url }));
      const buffered = [];
      let paired = true;
      ws.on('message', (d) => { if (agent.readyState === 1) agent.send(d); });
      agent.on('message', (d) => { if (ws.readyState === 1) ws.send(d); });
      const closeBoth = () => {
        if (!paired) return; paired = false;
        try { ws.close(); } catch {}
        try { agent.close(); } catch {}
      };
      ws.on('close', closeBoth); ws.on('error', closeBoth);
      agent.on('close', closeBoth); agent.on('error', closeBoth);
    })();
  });
});

// Keepalive: ping idle agents; drop dead ones.
setInterval(() => {
  for (let i = idleAgents.length - 1; i >= 0; i--) {
    const a = idleAgents[i];
    if (a.readyState !== 1) { idleAgents.splice(i, 1); continue; }
    try { a.ping(); } catch { idleAgents.splice(i, 1); }
  }
}, 25000);

server.listen(PORT, () => console.log('relay listening', PORT));
