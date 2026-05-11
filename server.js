const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ status: 'ok', uptime: Math.floor(process.uptime()) + 's' }));
});

const wss = new WebSocket.Server({ server });

const clients = {};
const dashboards = {};

console.log('NexControl Signal Server starting...');

wss.on('connection', (ws) => {
  let sessionId = null;
  let sessionRole = null;

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {
      case 'register':
        sessionId = msg.id;
        sessionRole = msg.role;
        if (msg.role === 'client') {
          clients[msg.id] = { ws, id: msg.id, name: msg.name, type: msg.deviceType };
          broadcastToDashboards({ type: 'device-online', device: { id: msg.id, name: msg.name, type: msg.deviceType } });
        } else if (msg.role === 'dashboard') {
          dashboards[msg.id] = { ws, id: msg.id };
          const deviceList = Object.values(clients).map(c => ({ id: c.id, name: c.name, type: c.type }));
          send(ws, { type: 'device-list', devices: deviceList });
        }
        break;

      case 'device-online':
        if (msg.device) broadcastToDashboards({ type: 'device-online', device: msg.device });
        break;

      case 'device-offline':
        broadcastToDashboards({ type: 'device-offline', deviceId: msg.deviceId || sessionId });
        break;

      case 'offer':
        if (clients[msg.to]) send(clients[msg.to].ws, { type: 'offer', offer: msg.offer, from: sessionId });
        break;

      case 'answer':
        if (dashboards[msg.to]) send(dashboards[msg.to].ws, { type: 'answer', answer: msg.answer, from: sessionId });
        break;

      case 'ice-candidate':
        const target = clients[msg.to] || dashboards[msg.to];
        if (target) send(target.ws, { type: 'ice-candidate', candidate: msg.candidate, from: sessionId });
        break;

      case 'input':
        if (clients[msg.to]) send(clients[msg.to].ws, { type: 'input', action: msg.action, x: msg.x, y: msg.y, key: msg.key });
        break;

      case 'ping':
        const t = clients[msg.to] || dashboards[msg.to];
        if (t) send(t.ws, { type: 'pong', from: sessionId });
        break;

      case 'pong':
        const d = dashboards[msg.to] || dashboards[Object.keys(dashboards)[0]];
        if (d) send(d.ws, { type: 'pong', from: sessionId });
        break;
    }
  });

  ws.on('close', () => {
    if (sessionRole === 'client' && sessionId) {
      delete clients[sessionId];
      broadcastToDashboards({ type: 'device-offline', deviceId: sessionId });
    } else if (sessionRole === 'dashboard' && sessionId) {
      delete dashboards[sessionId];
    }
  });

  ws.on('error', (err) => console.error('WS error:', err.message));
});

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}

function broadcastToDashboards(data) {
  Object.values(dashboards).forEach(d => send(d.ws, data));
}

setInterval(() => {
  wss.clients.forEach(ws => {
    if (ws.isAlive === false) { ws.terminate(); return; }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

server.listen(PORT, '0.0.0.0', () => {
  console.log('NexControl server running on port ' + PORT);
});
