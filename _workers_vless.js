import { connect } from 'cloudflare:sockets';

const CONFIG = {
  identity: '3875922d-0dde-4b75-a13d-60e38408f4bc', // 访问标识
  nodeIp: '158.101.157.6',    // 后端节点 IP
  nodePort: 55084,             // 后端节点端口
  accessCode: '1'              // 连接暗号
};


const ENCODER = new TextEncoder();
const DECODER = new TextDecoder();

// UUID 转换为 16 字节 buffer
const IDENTITY_BYTES = new Uint8Array(16);
CONFIG.identity.replace(/-/g, '').match(/.{2}/g).forEach((byte, i) => {
  IDENTITY_BYTES[i] = parseInt(byte, 16);
});

export default {
  async fetch(request, env, ctx) {
    const upgradeHeader = request.headers.get('Upgrade');
    if (!upgradeHeader || upgradeHeader !== 'websocket') {
      return new Response('Worker Active', { status: 200 });
    }

    const webSocketPair = new WebSocketPair();
    const [client, server] = Object.values(webSocketPair);

    server.accept();
    new Promise(async () => {
      try {
        await handleConnection(server);
      } catch (e) {
        // console.log(e);
      }
    });

    return new Response(null, {
      status: 101,
      webSocket: client,
    });
  },
};

async function handleConnection(ws) {
  let socket = null;
  let writer = null;
  let reader = null;
  let isUDP = false; // Flag to track UDP mode

  const onData = async (event) => {
    const data = event.data;

    // 1. Handshake Phase
    if (!socket) {
      if (typeof data === 'string' && (data.startsWith('CONNECT') || data.startsWith('UDP'))) {
        try {
          isUDP = data.startsWith('UDP');
          const cmdStr = data.split('|')[0];
          const targetStr = cmdStr.replace(/^(CONNECT|UDP):/, '');

          const lastColon = targetStr.lastIndexOf(':');
          const host = targetStr.substring(0, lastColon);
          const port = parseInt(targetStr.substring(lastColon + 1));
          const firstPayload = data.substring(data.indexOf('|') + 1);

          // Connect to Backend (Always TCP)
          socket = connect({ hostname: CONFIG.nodeIp, port: CONFIG.nodePort });
          writer = socket.writable.getWriter();
          reader = socket.readable.getReader();

          // Send VLESS Header
          // Cmd: 1 for TCP, 2 for UDP
          await writer.write(generateHeader(host, port, isUDP ? 2 : 1));

          // Send First Payload
          if (firstPayload) {
            if (!isUDP) {
              await writer.write(ENCODER.encode(firstPayload));
            } else {
              // Should not happen in standard Main.go logic (handshake is empty)
              // But if it does, ignore for UDP or implementing framing if needed
            }
          }

          ws.send('CONNECTED');

          // Start Downstream (Backend -> Client)
          streamDown(reader, ws, isUDP);
          return;
        } catch (err) {
          ws.close();
          return;
        }
      }
      return;
    }

    // 2. Data Transfer
    if (writer) {
      if (!isUDP) {
        // TCP: Raw Forward
        if (typeof data === 'string') {
          await writer.write(ENCODER.encode(data));
        } else {
          await writer.write(new Uint8Array(data));
        }
      } else {
        // UDP: Add 2-byte Length Header
        let payload;
        if (typeof data === 'string') {
          payload = ENCODER.encode(data);
        } else {
          payload = new Uint8Array(data);
        }
        const len = payload.length;
        const framed = new Uint8Array(2 + len);
        framed[0] = (len >> 8) & 0xff;
        framed[1] = len & 0xff;
        framed.set(payload, 2);
        await writer.write(framed);
      }
    }
  };

  ws.addEventListener('message', onData);
  ws.addEventListener('close', () => cleanup(ws, socket));
  ws.addEventListener('error', () => cleanup(ws, socket));
}

// 处理下行数据 (后端 -> Client)
async function streamDown(reader, ws, isUDP) {
  let buffer = new Uint8Array(0);
  let headerParsed = false;

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (!value) continue;

      // Append new data
      const newBuffer = new Uint8Array(buffer.length + value.length);
      newBuffer.set(buffer);
      newBuffer.set(value, buffer.length);
      buffer = newBuffer;

      // 1. Process VLESS Response Header
      if (!headerParsed) {
        if (buffer.length >= 2) {
          const addOnsLen = buffer[1];
          const headerLen = 2 + addOnsLen;
          if (buffer.length >= headerLen) {
            buffer = buffer.slice(headerLen);
            headerParsed = true;
          } else {
            continue; // Wait for more data
          }
        } else {
          continue; // Wait for more data
        }
      }

      // 2. Process Data
      if (headerParsed) {
        if (!isUDP) {
          // TCP: Forward all
          if (buffer.length > 0) {
            ws.send(buffer);
            buffer = new Uint8Array(0);
          }
        } else {
          // UDP: Parse [Len][Packet]
          while (buffer.length >= 2) {
            const len = (buffer[0] << 8) | buffer[1];
            if (buffer.length >= 2 + len) {
              const packet = buffer.slice(2, 2 + len);
              ws.send(packet);
              buffer = buffer.slice(2 + len);
            } else {
              break; // Wait for full packet
            }
          }
        }
      }
    }
  } catch (e) {
  } finally {
    ws.close();
  }
}


function generateHeader(host, port, command = 1) {
  let type = 0x02; // 默认 Domain
  let addr;

  if (/^(\d{1,3}\.){3}\d{1,3}$/.test(host)) {
    type = 0x01; // IPv4
    addr = new Uint8Array(host.split('.').map(Number));
  } else {
    type = 0x02; // Domain
    const encodedHost = ENCODER.encode(host);
    addr = new Uint8Array(1 + encodedHost.length);
    addr[0] = encodedHost.length;
    addr.set(encodedHost, 1);
  }

  const packet = new Uint8Array(1 + 16 + 1 + 1 + 2 + 1 + addr.length);
  let offset = 0;

  packet[offset++] = 0; // Ver
  packet.set(IDENTITY_BYTES, offset); offset += 16;
  packet[offset++] = 0; // Ext
  packet[offset++] = command; // Cmd: 1=TCP, 2=UDP
  new DataView(packet.buffer).setUint16(offset, port, false); offset += 2;
  packet[offset++] = type;
  packet.set(addr, offset);

  return packet;
}

function cleanup(ws, socket) {
  try { socket?.close(); } catch { }
  try { ws.close(); } catch { }
}
