// web/server.mjs
// Dashboard server for quorum. Runs one 5-node cluster in-process, steps the
// virtual clock on a real 100ms interval (40ms virtual per tick), and exposes:
//   GET  /api/state    -> cluster snapshot JSON
//   POST /api/control  -> {action} fault-injection and writes
//   GET  /             -> the dashboard page
// No dependencies beyond the Node standard library.

import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Cluster } from '../src/cluster.mjs';
import { mulberry32 } from '../src/net.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 4174);

let cluster = new Cluster({ n: 5, seed: 4242 });
const rng = mulberry32(777);
let writeCount = 0;
let ambientCount = 0;

function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) });
  res.end(body);
}

function randomWrite() {
  writeCount += 1;
  const key = `key-${writeCount}`;
  const value = String(Math.floor(rng() * 1000));
  const res = cluster.clientWrite(key, value, { timeoutMs: 3000 });
  return { key, value, ...res };
}

function control(action) {
  switch (action) {
    case 'partition-leader': {
      const l = cluster.currentLeaderId();
      if (l === null) return { ok: false, error: 'no leader to partition' };
      const rest = cluster.ids.filter((id) => id !== l);
      cluster.partition([l], rest);
      return { ok: true, leader: l };
    }
    case 'heal':
      cluster.heal();
      return { ok: true };
    case 'crash-leader': {
      const l = cluster.currentLeaderId();
      if (l === null) return { ok: false, error: 'no leader to crash' };
      cluster.crash(l);
      return { ok: true, leader: l };
    }
    case 'write-random':
      return { ok: true, write: randomWrite() };
    case 'reset':
      cluster = new Cluster({ n: 5, seed: 4242 });
      writeCount = 0;
      return { ok: true };
    default:
      return { ok: false, error: `unknown action: ${action}` };
  }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  if (req.method === 'GET' && url.pathname === '/api/state') {
    return json(res, 200, cluster.state());
  }
  if (req.method === 'POST' && url.pathname === '/api/control') {
    let body = '';
    req.on('data', (chunk) => { body += chunk; });
    req.on('end', () => {
      try {
        const { action } = JSON.parse(body || '{}');
        return json(res, 200, control(action));
      } catch (e) {
        return json(res, 400, { ok: false, error: 'bad JSON' });
      }
    });
    return;
  }
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    const file = path.join(__dirname, 'index.html');
    fs.readFile(file, (err, data) => {
      if (err) {
        res.writeHead(500);
        res.end('missing index.html');
        return;
      }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404);
  res.end('not found');
});

// Step the virtual clock on a real interval. A little ambient traffic keeps
// the dashboard alive; fault injection is yours to play with.
setInterval(() => {
  cluster.step(40);
  ambientCount += 1;
  if (ambientCount % 50 === 0 && !cluster.state().partitioned && cluster.currentLeaderId() !== null) {
    randomWrite();
  }
}, 100);

server.listen(PORT, () => {
  console.log(`quorum dashboard: http://localhost:${PORT}`);
});
