import { connect } from 'cloudflare:sockets';

const CONFIG = {
  identity: '3875922d-0dde-4b75-a13d-60e38408f4bc', // 访问标识
  nodeIp: '158.101.157.6',    // 后端节点 IP
  nodePort: 55084,             // 后端节点端口
  accessCode: '1'              // 连接暗号
};

const ENCODER = new TextEncoder();

// 预计算标识字节，降低运行时开销
const IDENTITY_BYTES = (() => {
  const clean = CONFIG.identity.replace(/-/g, '');
  const bytes = new Uint8Array(16);
  for (let i = 0; i < 16; i++) bytes[i] = parseInt(clean.substr(i * 2, 2), 16);
  return bytes;
})();

export default {
  async fetch(request) {
    const upgradeHeader = request.headers.get('Upgrade');
    if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
      return new Response('System Active', { status: 200 });
    }

    const subProtocol = request.headers.get('Sec-WebSocket-Protocol');
    if (CONFIG.accessCode && subProtocol !== CONFIG.accessCode) {
      return new Response(null, { status: 401 });
    }

    const [client, server] = Object.values(new WebSocketPair());
    server.accept();

    // 异步启动任务，不阻塞主线程
    handleDataStream(server).catch(err => console.debug('Stream end'));

    const responseHeaders = new Headers();
    responseHeaders.set('Upgrade', 'websocket');
    if (subProtocol) responseHeaders.set('Sec-WebSocket-Protocol', subProtocol);

    return new Response(null, { status: 101, webSocket: client, headers: responseHeaders });
  }
};

async function handleDataStream(ws) {
  let socket = null;
  let writer = null;
  let isActive = false;

  ws.addEventListener('message', async (event) => {
    try {
      const data = event.data;

      // ⚡️ 高速路径：已激活状态下的二进制流透传 (针对音视频流量优化)
      if (isActive && data instanceof ArrayBuffer) {
        await writer.write(data);
        return;
      }

      // 慢速路径：初始化握手
      if (!isActive && typeof data === 'string' && data.startsWith('CONNECT')) {
        const p1 = data.indexOf(':');
        const p2 = data.indexOf('|');

        // 解析指令包 (CONNECT:host:port|payload)
        const targetInfo = p2 === -1 ? data.substring(8) : data.substring(8, p2);
        const firstPayload = p2 === -1 ? null : data.substring(p2 + 1);

        const colonIdx = targetInfo.lastIndexOf(':');
        const host = targetInfo.substring(0, colonIdx);
        const port = parseInt(targetInfo.substring(colonIdx + 1));

        // 拨号后端节点
        socket = connect({
          hostname: CONFIG.nodeIp,
          port: CONFIG.nodePort,
          noDelay: true
        });

        await socket.opened;
        writer = socket.writable.getWriter();
        const reader = socket.readable.getReader();
        isActive = true;

        // 1. 注入封装协议头
        await writer.write(generateHeader(host, port));

        // 2. 注入首包数据
        if (firstPayload) {
          await writer.write(ENCODER.encode(firstPayload));
        }

        // 3. 握手反馈
        ws.send('CONNECTED');

        // 4. 激活下行管道
        streamDown(reader, ws);
        return;
      }

      // 处理其它指令或文本
      if (isActive && typeof data === 'string') {
        const content = data.startsWith('DATA:') ? data.substring(5) : data;
        await writer.write(ENCODER.encode(content));
      }
    } catch (e) {
      cleanup(ws, socket);
    }
  });

  ws.addEventListener('close', () => cleanup(ws, socket));
  ws.addEventListener('error', () => cleanup(ws, socket));
}

/**
 * 零拷贝下行转发 (优化版：支持分包重组)
 */
async function streamDown(reader, ws) {
  let headerBuffer = new Uint8Array(0);
  let headerHandled = false;

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (!value) continue;

      if (headerHandled) {
        ws.send(value);
        continue;
      }

      // 累积头部数据，防止 TCP 分包导致头部被截断或误判
      const newBuffer = new Uint8Array(headerBuffer.length + value.length);
      newBuffer.set(headerBuffer);
      newBuffer.set(value, headerBuffer.length);
      headerBuffer = newBuffer;

      // VLESS 响应头结构: [Ver(1)] [AddOnsLen(1)] [AddOns(N)] ...
      // 最小长度 2 (Ver + Len)
      if (headerBuffer.length >= 2) {
        const addOnsLen = headerBuffer[1];
        const totalHeaderLen = 2 + addOnsLen;

        if (headerBuffer.length >= totalHeaderLen) {
          const payload = headerBuffer.subarray(totalHeaderLen);
          headerHandled = true;
          headerBuffer = null; // 释放内存

          if (payload.length > 0) {
            ws.send(payload);
          }
        }
        // 如果长度不够，继续循环等待下一个包
      }
    }
  } catch (e) {
    ws.close();
  }
}

/**
 * 封装协议头部生成器
 */
function generateHeader(host, port) {
  let type = 0x02;
  let addr;

  if (/^(\d{1,3}\.){3}\d{1,3}$/.test(host)) {
    type = 0x01;
    addr = new Uint8Array(host.split('.').map(Number));
  } else {
    type = 0x02;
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
  packet[offset++] = 1; // Cmd
  new DataView(packet.buffer).setUint16(offset, port, false); offset += 2;
  packet[offset++] = type;
  packet.set(addr, offset);

  return packet;
}

function cleanup(ws, socket) {
  try { socket?.close(); } catch { }
  try { ws.close(); } catch { }
}
