/**

- NexControl — Signaling Server
- ================================
- Node.js WebSocket server that connects your dashboard
- to all your remote devices. Handles WebRTC signaling,
- device registry, and input event forwarding.
- 
- SETUP:
- npm install ws
- node server.js
- 
- DEPLOY FREE:
- Railway:  railway up
- Render:   connect GitHub repo → deploy
- Fly.io:   fly deploy
  */

const WebSocket = require(‘ws’);
const http = require(‘http’);
const https = require(‘https’);

const PORT = process.env.PORT || 8080;
const SECRET = process.env.NEXCONTROL_SECRET || ‘change-this-secret’; // Optional auth

// ── HTTP server (for health checks + hosting client.html) ──
const server = http.createServer((req, res) => {
if (req.url === ‘/health’ || req.url === ‘/’) {
res.writeHead(200, { ‘Content-Type’: ‘application/json’ });
res.end(JSON.stringify({
status: ‘ok’,
devices: Object.keys(clients).length,
dashboards: Object.keys(dashboards).length,
uptime: Math.floor(process.uptime()) + ‘s’
}));
} else {
res.writeHead(404);
res.end(‘Not found’);
}
});

// ── WebSocket server ──
const wss = new WebSocket.Server({ server });

// Registry
const clients = {};    // deviceId → { ws, name, type, id }
const dashboards = {}; // dashId → { ws, id }

console.log(`\n🚀 NexControl Signal Server starting on port ${PORT}\n`);

wss.on(‘connection’, (ws, req) => {
const ip = req.socket.remoteAddress;
console.log(`[+] New connection from ${ip}`);

let sessionId = null;
let sessionRole = null;

ws.on(‘message’, (raw) => {
let msg;
try { msg = JSON.parse(raw); } catch { return; }

```
console.log(`[→] ${msg.type} from ${msg.id || 'unknown'}`);

switch (msg.type) {

  // ── Registration ──
  case 'register': {
    sessionId = msg.id;
    sessionRole = msg.role;

    if (msg.role === 'client') {
      clients[msg.id] = { ws, id: msg.id, name: msg.name, type: msg.deviceType };
      console.log(`  ✓ Device registered: ${msg.name} (${msg.id})`);

      // Notify all dashboards that a new device is online
      broadcastToDashboards({
        type: 'device-online',
        device: { id: msg.id, name: msg.name, type: msg.deviceType }
      });

    } else if (msg.role === 'dashboard') {
      dashboards[msg.id] = { ws, id: msg.id };
      console.log(`  ✓ Dashboard registered: ${msg.id}`);

      // Send current device list to new dashboard
      const deviceList = Object.values(clients).map(c => ({
        id: c.id, name: c.name, type: c.type
      }));
      send(ws, { type: 'device-list', devices: deviceList });
    }
    break;
  }

  // ── Device is online (after screen share started) ──
  case 'device-online': {
    if (msg.device) {
      broadcastToDashboards({
        type: 'device-online',
        device: msg.device
      });
    }
    break;
  }

  // ── Device going offline ──
  case 'device-offline': {
    broadcastToDashboards({
      type: 'device-offline',
      deviceId: msg.deviceId || sessionId
    });
    break;
  }

  // ── WebRTC Offer (dashboard → device) ──
  case 'offer': {
    const target = clients[msg.to];
    if (target) {
      send(target.ws, {
        type: 'offer',
        offer: msg.offer,
        from: sessionId
      });
      console.log(`  ↔ Offer forwarded: ${sessionId} → ${msg.to}`);
    } else {
      console.log(`  ✗ Target device not found: ${msg.to}`);
    }
    break;
  }

  // ── WebRTC Answer (device → dashboard) ──
  case 'answer': {
    const dash = dashboards[msg.to];
    if (dash) {
      send(dash.ws, { type: 'answer', answer: msg.answer, from: sessionId });
      console.log(`  ↔ Answer forwarded: ${sessionId} → ${msg.to}`);
    }
    break;
  }

  // ── ICE Candidates (both directions) ──
  case 'ice-candidate': {
    const target = clients[msg.to] || dashboards[msg.to];
    if (target) {
      send(target.ws, {
        type: 'ice-candidate',
        candidate: msg.candidate,
        from: sessionId
      });
    }
    break;
  }

  // ── Input events (dashboard → device) ──
  case 'input': {
    const device = clients[msg.to];
    if (device) {
      send(device.ws, {
        type: 'input',
        action: msg.action,
        x: msg.x,
        y: msg.y,
        key: msg.key
      });
    }
    break;
  }

  // ── Ping / Pong for latency ──
  case 'ping': {
    const target = clients[msg.to] || dashboards[msg.to];
    if (target) send(target.ws, { type: 'pong', from: sessionId });
    break;
  }

  case 'pong': {
    const target = dashboards[msg.to] || dashboards[Object.keys(dashboards)[0]];
    if (target) send(target.ws, { type: 'pong', from: sessionId });
    break;
  }
}
```

});

ws.on(‘close’, () => {
console.log(`[-] Disconnected: ${sessionId || 'unknown'} (${sessionRole})`);

```
if (sessionRole === 'client' && sessionId) {
  delete clients[sessionId];
  broadcastToDashboards({ type: 'device-offline', deviceId: sessionId });
} else if (sessionRole === 'dashboard' && sessionId) {
  delete dashboards[sessionId];
}
```

});

ws.on(‘error’, (err) => {
console.error(`[!] WS error for ${sessionId}: ${err.message}`);
});
});

// ── Helpers ──
function send(ws, data) {
if (ws.readyState === WebSocket.OPEN) {
ws.send(JSON.stringify(data));
}
}

function broadcastToDashboards(data) {
Object.values(dashboards).forEach(d => send(d.ws, data));
}

// ── Keep-alive ping ──
setInterval(() => {
wss.clients.forEach(ws => {
if (ws.isAlive === false) { ws.terminate(); return; }
ws.isAlive = false;
ws.ping();
});
}, 30000);

wss.on(‘connection’, (ws) => {
ws.isAlive = true;
ws.on(‘pong’, () => { ws.isAlive = true; });
});

server.listen(PORT, () => {
console.log(`✅ Signal server running on port ${PORT}`);
console.log(`   Health check: http://localhost:${PORT}/health`);
console.log(`\n   Connect dashboard & clients to: ws://localhost:${PORT}`);
console.log(`   (Use wss:// when deployed with SSL)\n`);
});

// ── Graceful shutdown ──
process.on(‘SIGTERM’, () => {
console.log(’\nShutting down…’);
wss.close(() => server.close(() => process.exit(0)));
});
