const WS_READY_STATE_OPEN = 1;
const WS_READY_STATE_CLOSING = 2;

// Fallback 列表 (直连失败时使用)
// 支持格式: 
// - '1.2.3.4'       (使用目标端口)
// - '1.2.3.4:8443'  (强制连接到 8443)
const CF_FALLBACK_IPS = [
    '115.94.122.118:50001',
    'sg.881288.xyz:443',
    'tw.881288.xyz:8443',
    'jp.881288.xyz:443',
    '193.122.114.82',
    'sjc.o00o.ooo'
];

const encoder = new TextEncoder();
import { connect } from 'cloudflare:sockets';

export default {
  async fetch(request, env, ctx) {
    try {
      const token = ''; // 可在此设置密码
      const upgradeHeader = request.headers.get('Upgrade');
      
      if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
        return new URL(request.url).pathname === '/' 
          ? new Response('WebSocket Proxy Server (No SOCKS5)', { status: 200 })
          : new Response('Expected WebSocket', { status: 426 });
      }

      if (token && request.headers.get('Sec-WebSocket-Protocol') !== token) {
        return new Response('Unauthorized', { status: 401 });
      }

      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      
      handleSession(server).catch(() => safeCloseWebSocket(server));

      const responseInit = {
        status: 101,
        webSocket: client
      };
      
      if (token) {
        responseInit.headers = { 'Sec-WebSocket-Protocol': token };
      }

      return new Response(null, responseInit);
      
    } catch (err) {
      return new Response(err.toString(), { status: 500 });
    }
  },
};

async function handleSession(webSocket) {
  let remoteSocket, remoteWriter, remoteReader;
  let isClosed = false;

  const cleanup = () => {
    if (isClosed) return;
    isClosed = true;
    try { remoteWriter?.releaseLock(); } catch {}
    try { remoteReader?.releaseLock(); } catch {}
    try { remoteSocket?.close(); } catch {}
    remoteWriter = remoteReader = remoteSocket = null;
    safeCloseWebSocket(webSocket);
  };

  const pumpRemoteToWebSocket = async () => {
    try {
      while (!isClosed && remoteReader) {
        const { done, value } = await remoteReader.read();
        if (done) break;
        if (webSocket.readyState !== WS_READY_STATE_OPEN) break;
        if (value?.byteLength > 0) webSocket.send(value);
      }
    } catch {}
    if (!isClosed) {
      try { webSocket.send('CLOSE'); } catch {}
      cleanup();
    }
  };

  // 地址解析，支持 IPv4/IPv6/域名 及端口
  const parseAddress = (addr) => {
    let host, port;
    try {
        if (addr[0] === '[') {
            // IPv6
            const end = addr.indexOf(']');
            host = addr.substring(1, end);
            if (addr[end + 1] === ':') {
                port = parseInt(addr.substring(end + 2), 10);
            }
        } else {
            // IPv4 or Domain
            const sep = addr.lastIndexOf(':');
            if (sep !== -1) {
                host = addr.substring(0, sep);
                port = parseInt(addr.substring(sep + 1), 10);
            } else {
                host = addr;
            }
        }
    } catch (e) {}
    return { host, port };
  };

  const isCFError = (err) => {
    const msg = err?.message?.toLowerCase() || '';
    return msg.includes('proxy request') || 
           msg.includes('cannot connect') || 
           msg.includes('cloudflare');
  };

  const connectToRemote = async (targetAddr, firstFrameData) => {
    // 解析客户端请求的目标地址
    const parsedTarget = parseAddress(targetAddr);
    const targetHost = parsedTarget.host;
    const targetPort = parsedTarget.port;

    // 尝试直连 (null) 或 Fallback IPs
    const attempts = [null, ...CF_FALLBACK_IPS];

    for (let i = 0; i < attempts.length; i++) {
      try {
        let connectHost = targetHost;
        let connectPort = targetPort;

        // 如果是 Fallback IP
        if (attempts[i]) {
            const fallbackParsed = parseAddress(attempts[i]);
            if (fallbackParsed.host) {
                connectHost = fallbackParsed.host;
                // 逻辑：如果 Fallback 没写端口，用目标端口；如果写了端口，用 Fallback 端口
                if (fallbackParsed.port) {
                    connectPort = fallbackParsed.port;
                }
            }
        }

        remoteSocket = connect({
          hostname: connectHost,
          port: connectPort
        });

        if (remoteSocket.opened) await remoteSocket.opened;

        remoteWriter = remoteSocket.writable.getWriter();
        remoteReader = remoteSocket.readable.getReader();

        if (firstFrameData) {
          await remoteWriter.write(encoder.encode(firstFrameData));
        }

        webSocket.send('CONNECTED');
        pumpRemoteToWebSocket();
        return;

      } catch (err) {
        try { remoteWriter?.releaseLock(); } catch {}
        try { remoteReader?.releaseLock(); } catch {}
        try { remoteSocket?.close(); } catch {}
        remoteWriter = remoteReader = remoteSocket = null;

        // 如果是最后一次尝试，或者错误不是 Cloudflare 连接限制错误，则抛出
        if (!isCFError(err) || i === attempts.length - 1) {
          throw err;
        }
      }
    }
  };

  webSocket.addEventListener('message', async (event) => {
    if (isClosed) return;
    try {
      const data = event.data;
      if (typeof data === 'string') {
        if (data.startsWith('CONNECT:')) {
          const sep = data.indexOf('|', 8);
          await connectToRemote(
            data.substring(8, sep),
            data.substring(sep + 1)
          );
        }
        else if (data.startsWith('DATA:')) {
          if (remoteWriter) {
            await remoteWriter.write(encoder.encode(data.substring(5)));
          }
        }
        else if (data === 'CLOSE') cleanup();
      }
      else if (data instanceof ArrayBuffer && remoteWriter) {
        await remoteWriter.write(new Uint8Array(data));
      }
    } catch (err) {
      try { webSocket.send('ERROR:' + err.message); } catch {}
      cleanup();
    }
  });

  webSocket.addEventListener('close', cleanup);
  webSocket.addEventListener('error', cleanup);
}

function safeCloseWebSocket(ws) {
  try {
    if (ws.readyState === WS_READY_STATE_OPEN || 
        ws.readyState === WS_READY_STATE_CLOSING) {
      ws.close(1000, 'Server closed');
    }
  } catch {}
}
