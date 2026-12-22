const http = require('http');
const net = require('net');
const dgram = require('dgram');
const { WebSocketServer } = require('ws');

const PORT = 8080;
const UUID = process.env.UUID || '2bb5ab7c-0f6d-4546-8ac6-ff94b54d7723';
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

function cleanDomain(value) {
  return String(value || '').trim().replace(/^https?:\/\//, '').replace(/\/.*$/, '');
}
function vlessLink(domain, name) {
  const d = cleanDomain(domain);
  return 'vless://' + UUID + '@' + d + ':443?encryption=none&security=tls&type=ws&host=' + d + '&path=%2Fws#' + encodeURIComponent(name);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (url.pathname === '/sub') {
    const host = cleanDomain(req.headers.host);
    const usDomain = cleanDomain(process.env.DOMAIN_US || process.env.US_DOMAIN) || host;
    const sgDomain = cleanDomain(process.env.DOMAIN_SG || process.env.SG_DOMAIN) || host;
    const text = [vlessLink(usDomain, '美国'), vlessLink(sgDomain, '新加坡')].join('\n');
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(Buffer.from(text, 'utf8').toString('base64'));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('not found');
});

function parseHeader(buf) {
  if (buf.length < 18) return null;
  const version = buf[0];
  if (!buf.subarray(1, 17).equals(UUID_BYTES)) throw new Error('bad uuid');
  const addonsLength = buf[17];
  let offset = 18 + addonsLength;
  if (buf.length < offset + 4) return null;
  const command = buf[offset]; offset += 1;
  const port = buf.readUInt16BE(offset); offset += 2;
  const addressType = buf[offset]; offset += 1;
  let address;
  if (addressType === 1) {
    if (buf.length < offset + 4) return null;
    address = Array.from(buf.subarray(offset, offset + 4)).join('.'); offset += 4;
  } else if (addressType === 2) {
    if (buf.length < offset + 1) return null;
    const len = buf[offset]; offset += 1;
    if (buf.length < offset + len) return null;
    address = buf.subarray(offset, offset + len).toString('utf8'); offset += len;
  } else if (addressType === 3) {
    if (buf.length < offset + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(offset + i).toString(16));
    address = parts.join(':'); offset += 16;
  } else {
    throw new Error('bad address type');
  }
  return { version, command, port, address, payload: buf.subarray(offset) };
}

const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== '/ws') { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  let buffer = Buffer.alloc(0);
  let remote = null;
  let udp = null;
  let udpTarget = null;
  let ready = false;
  const queue = [];

  function sendToRemote(data) {
    if (!ready) { queue.push(data); return; }
    if (remote) remote.write(data);
    else if (udp) {
      let buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
      while (buf.length >= 2) {
        const len = buf.readUInt16BE(0);
        if (buf.length < 2 + len) break;
        udp.send(buf.subarray(2, 2 + len), udpTarget.port, udpTarget.address);
        buf = buf.subarray(2 + len);
      }
    }
  }

  ws.on('message', (data) => {
    try {
      if (remote || udp || ready) { sendToRemote(data); return; }
      buffer = Buffer.concat([buffer, Buffer.isBuffer(data) ? data : Buffer.from(data)]);
      const header = parseHeader(buffer);
      if (!header) return;
      buffer = Buffer.alloc(0);
      if (ws.readyState === ws.OPEN) ws.send(Buffer.from([header.version, 0]));
      if (header.command === 1) {
        remote = net.connect(header.port, header.address, () => {
          ready = true;
          if (header.payload.length) remote.write(header.payload);
          while (queue.length) remote.write(queue.shift());
        });
        remote.on('data', (chunk) => { if (ws.readyState === ws.OPEN) ws.send(chunk); });
        remote.on('error', () => ws.close());
        remote.on('close', () => ws.close());
      } else if (header.command === 2) {
        udpTarget = { port: header.port, address: header.address };
        udp = dgram.createSocket(net.isIPv6(header.address) ? 'udp6' : 'udp4');
        udp.on('message', (msg) => {
          if (ws.readyState !== ws.OPEN) return;
          const len = Buffer.alloc(2); len.writeUInt16BE(msg.length);
          ws.send(Buffer.concat([len, msg]));
        });
        udp.on('error', () => ws.close());
        ready = true;
        if (header.payload.length) sendToRemote(header.payload);
        while (queue.length) sendToRemote(queue.shift());
      } else {
        ws.close();
      }
    } catch (e) {
      ws.close();
    }
  });
  ws.on('close', () => { if (remote) remote.destroy(); if (udp) udp.close(); });
  ws.on('error', () => { if (remote) remote.destroy(); if (udp) udp.close(); });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('listening on ' + PORT);
});
