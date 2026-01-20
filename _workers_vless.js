import { connect } from 'cloudflare:sockets';

const CONFIG = {
  identity: '1cb3316b-bddd-42dc-b60d-ecbd24ba216b', // 你的 VLESS UUID
  nodeIp: '132.145.125.171',    // 后端节点 IP
  nodePort: 44771,             // 后端节点端口
  accessCode: '1'              // 连接暗号 (必须与客户端 -token 参数一致)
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

    // === 安全检查 ===
    // 检查 WebSocket 协议头中的暗号
    const protocol = request.headers.get('Sec-WebSocket-Protocol');
    if (protocol !== CONFIG.accessCode) {
      return new Response('Unauthorized', { status: 401 });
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
      // 必须返回协议头，否则客户端会报错
      headers: {
        'Sec-WebSocket-Protocol': protocol,
      }
    });
  },
};

async function handleConnection(ws) {
  let socket = null;
  let writer = null;
  let reader = null;

  const onData = async (event) => {
    const data = event.data;

    // 1. 握手阶段
    if (!socket) {
      if (typeof data === 'string' && data.startsWith('CONNECT')) {
        try {
          const cmdStr = data.split('|')[0];
          const targetStr = cmdStr.replace('CONNECT:', '');
          
          const lastColon = targetStr.lastIndexOf(':');
          const host = targetStr.substring(0, lastColon);
          const port = parseInt(targetStr.substring(lastColon + 1));
          
          // 获取可能的首个 payload
          const firstPayload = data.substring(data.indexOf('|') + 1);

          // 连接后端 VPS (TCP Only)
          socket = connect({ hostname: CONFIG.nodeIp, port: CONFIG.nodePort });
          writer = socket.writable.getWriter();
          reader = socket.readable.getReader();

          // 发送 VLESS 头部 (Cmd = 1, TCP)
          await writer.write(generateHeader(host, port, 1));

          // 如果握手包里夹带了数据，直接发走
          if (firstPayload) {
            await writer.write(ENCODER.encode(firstPayload));
          }

          // 告诉客户端连接成功
          ws.send('CONNECTED');

          // 启动下行流 (后端 -> 客户端)
          streamDown(reader, ws);
          return;
        } catch (err) {
          ws.close();
          return;
        }
      }
      return;
    }

    // 2. 数据传输阶段 (纯 TCP 透传)
    if (writer) {
      if (typeof data === 'string') {
        await writer.write(ENCODER.encode(data));
      } else {
        await writer.write(new Uint8Array(data));
      }
    }
  };

  ws.addEventListener('message', onData);
  ws.addEventListener('close', () => cleanup(ws, socket));
  ws.addEventListener('error', () => cleanup(ws, socket));
}

// 极速版下行处理 (零拷贝优化)
async function streamDown(reader, ws) {
  let buffer = new Uint8Array(0);
  let headerParsed = false;

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (!value) continue;

      // === 极速通道：头部解析完后，直接透传 ===
      if (headerParsed) {
        ws.send(value);
        continue;
      }
      // ======================================

      // 仅在解析头部前进行拼接
      const newBuffer = new Uint8Array(buffer.length + value.length);
      newBuffer.set(buffer);
      newBuffer.set(value, buffer.length);
      buffer = newBuffer;

      // 解析 VLESS 响应头 (去除头部)
      if (buffer.length >= 2) {
        const addOnsLen = buffer[1];
        const headerLen = 2 + addOnsLen;
        if (buffer.length >= headerLen) {
          const payload = buffer.slice(headerLen);
          headerParsed = true;
          if (payload.length > 0) {
            ws.send(payload);
          }
          buffer = null; // 释放内存
        }
      }
    }
  } catch (e) {
  } finally {
    cleanup(ws, null);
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
  packet[offset++] = command; // Cmd: 1=TCP
  new DataView(packet.buffer).setUint16(offset, port, false); offset += 2;
  packet[offset++] = type;
  packet.set(addr, offset);

  return packet;
}

function cleanup(ws, socket) {
  try { socket?.close(); } catch { }
  try { ws.close(); } catch { }
}
