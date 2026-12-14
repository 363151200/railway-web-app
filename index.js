const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || '').toLowerCase();
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');
// Public hostnames of the two services, filled in after first deploy.
const US_HOST = process.env.US_HOST || 'US_HOST_PLACEHOLDER';
const SG_HOST = process.env.SG_HOST || 'SG_HOST_PLACEHOLDER';

function vlessLink(host, remark) {
  const q = new URLSearchParams({
    encryption: 'none',
    security: 'tls',
    type: 'ws',
    host: host,
    path: '/ws',
    sni: host,
  });
  return `vless://${UUID}@${host}:443?${q.toString()}#${encodeURIComponent(remark)}`;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (url.pathname === '/sub') {
    const links = [
      vlessLink(US_HOST, '美国加利福尼亚机房'),
      vlessLink(SG_HOST, '新加坡机房'),
    ].join('\n');
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(Buffer.from(links, 'utf8').toString('base64'));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== '/ws') {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    handleConnection(ws, req);
  });
});

function handleConnection(ws, req) {
  let remote = null;
  let headerParsed = false;
  let pending = Buffer.alloc(0);

  // VLESS early data may arrive base64url-encoded in sec-websocket-protocol.
  const early = req.headers['sec-websocket-protocol'];
  if (early) {
    try {
      pending = Buffer.from(early, 'base64url');
    } catch (e) { /* ignore */ }
  }

  function fail() {
    try { ws.close(); } catch (e) { /* ignore */ }
    if (remote) remote.destroy();
  }

  function processBuffer() {
    if (headerParsed) return true;
    // version(1) uuid(16) addonLen(1) addons cmd(1) port(2) addrType(1) addr
    if (pending.length < 1 + 16 + 1) return false;
    const version = pending[0];
    const uuid = pending.subarray(1, 17);
    if (!uuid.equals(UUID_BYTES)) { fail(); return false; }
    const addonLen = pending[17];
    let offset = 18 + addonLen;
    if (pending.length < offset + 1 + 2 + 1) return false;
    const cmd = pending[offset]; offset += 1;
    if (cmd !== 1) { fail(); return false; } // TCP only
    const port = pending.readUInt16BE(offset); offset += 2;
    const addrType = pending[offset]; offset += 1;
    let host;
    if (addrType === 1) { // IPv4
      if (pending.length < offset + 4) return false;
      host = Array.from(pending.subarray(offset, offset + 4)).join('.');
      offset += 4;
    } else if (addrType === 2) { // domain
      if (pending.length < offset + 1) return false;
      const len = pending[offset]; offset += 1;
      if (pending.length < offset + len) return false;
      host = pending.subarray(offset, offset + len).toString('utf8');
      offset += len;
    } else if (addrType === 3) { // IPv6
      if (pending.length < offset + 16) return false;
      const parts = [];
      for (let i = 0; i < 16; i += 2) {
        parts.push(pending.readUInt16BE(offset + i).toString(16));
      }
      host = parts.join(':');
      offset += 16;
    } else {
      fail(); return false;
    }
    headerParsed = true;
    const payload = pending.subarray(offset);
    pending = Buffer.alloc(0);

    remote = net.connect(port, host, () => {
      ws.send(Buffer.from([version, 0]));
      if (payload.length) remote.write(payload);
    });
    remote.on('data', (chunk) => {
      if (ws.readyState === ws.OPEN) ws.send(chunk);
    });
    remote.on('error', fail);
    remote.on('close', () => { try { ws.close(); } catch (e) { /* ignore */ } });
    return true;
  }

  if (pending.length) processBuffer();

  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!headerParsed) {
      pending = Buffer.concat([pending, buf]);
      processBuffer();
    } else if (remote && remote.writable) {
      remote.write(buf);
    }
  });
  ws.on('close', () => { if (remote) remote.destroy(); });
  ws.on('error', fail);
}

server.listen(PORT, () => {
  console.log(`listening on ${PORT}`);
});
