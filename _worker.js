const WS_READY_STATE_OPEN = 1;
const WS_READY_STATE_CLOSING = 2;

// 1. SOCKS5 配置 (优先使用)
// 格式: 'IP:端口' 或 '账号:密码@IP:端口'
const SOCKS5_PROXY = 'vcUR22zCY4:lTkFTo6sqW@158.101.157.6:39876'; 

// 2. Fallback 列表 (SOCKS5 未启用或失败时使用)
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
          ? new Response('WebSocket Proxy Server', { status: 200 })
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

  // 增强版地址解析，支持带端口和不带端口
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

  // SOCKS5 握手函数
  const socks5Connect = async (proxyStr, targetHost, targetPort) => {
    let proxyHost, proxyPort, user, pass;
    try {
      let addressPart = proxyStr;
      if (proxyStr.includes('@')) {
        const [auth, addr] = proxyStr.split('@');
        [user, pass] = auth.split(':');
        addressPart = addr;
      }
      const parsed = parseAddress(addressPart);
      proxyHost = parsed.host;
      proxyPort = parsed.port;
      if (!proxyHost || !proxyPort) throw new Error('Invalid SOCKS5 address');
    } catch (e) {
      throw new Error('SOCKS5 config error: ' + e.message);
    }

    const socket = connect({ hostname: proxyHost, port: proxyPort });
    await socket.opened;
    
    const writer = socket.writable.getWriter();
    const reader = socket.readable.getReader();

    const methods = [0x00];
    if (user && pass) methods.push(0x02);
    
    await writer.write(new Uint8Array([0x05, methods.length, ...methods]));
    const { value: methodRes } = await reader.read();
    if (!methodRes || methodRes[0] !== 0x05) throw new Error('SOCKS5 handshake failed');
    
    const selectedMethod = methodRes[1];

    if (selectedMethod === 0x02) {
      const userBytes = encoder.encode(user);
      const passBytes = encoder.encode(pass);
      const authBuf = new Uint8Array(3 + userBytes.length + passBytes.length);
      authBuf[0] = 0x01;
      authBuf[1] = userBytes.length;
      authBuf.set(userBytes, 2);
      authBuf[2 + userBytes.length] = passBytes.length;
      authBuf.set(passBytes, 3 + userBytes.length);
      await writer.write(authBuf);
      const { value: authRes } = await reader.read();
      if (!authRes || authRes[1] !== 0x00) throw new Error('SOCKS5 auth failed');
    } else if (selectedMethod !== 0x00) {
      throw new Error('SOCKS5 unsupported auth');
    }

    const hostBytes = encoder.encode(targetHost);
    const reqBuf = new Uint8Array(5 + hostBytes.length + 2);
    reqBuf[0] = 0x05; reqBuf[1] = 0x01; reqBuf[2] = 0x00; reqBuf[3] = 0x03;
    reqBuf[4] = hostBytes.length;
    reqBuf.set(hostBytes, 5);
    const view = new DataView(reqBuf.buffer);
    view.setUint16(5 + hostBytes.length, targetPort, false);

    await writer.write(reqBuf);
    const { value: connRes } = await reader.read();
    if (!connRes || connRes[1] !== 0x00) throw new Error('SOCKS5 connect failed');

    return { socket, writer, reader };
  };

  const connectToRemote = async (targetAddr, firstFrameData) => {
    // 解析客户端请求的目标地址（Websocket 传来的）
    const parsedTarget = parseAddress(targetAddr);
    const targetHost = parsedTarget.host;
    const targetPort = parsedTarget.port; // 这里一定会有端口，因为 CONNECT 指令格式如此

    // 1. 优先尝试 SOCKS5
    if (SOCKS5_PROXY) {
      try {
        const { socket, writer, reader } = await socks5Connect(SOCKS5_PROXY, targetHost, targetPort);
        remoteSocket = socket;
        remoteWriter = writer;
        remoteReader = reader;
        if (firstFrameData) await remoteWriter.write(encoder.encode(firstFrameData));
        webSocket.send('CONNECTED');
        pumpRemoteToWebSocket();
        return;
      } catch (err) {
        cleanup();
        throw new Error(`SOCKS5 Error: ${err.message}`);
      }
    }

    // 2. 尝试直连或 Fallback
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
                // 关键逻辑：如果 Fallback 只有 IP (没端口)，用目标端口
                // 如果 Fallback 有端口 (如 115...:50001)，用 Fallback 的端口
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
