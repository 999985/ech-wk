const WS_READY_STATE_OPEN = 1;
const WS_READY_STATE_CLOSING = 2;
// 在这里配置你的 SOCKS5，格式：'IP:端口' 或 '账号:密码@IP:端口'
// 如果留空，则使用原有的直连/Fallback逻辑
const SOCKS5_PROXY = 'vcUR22zCY4:lTkFTo6sqW@158.101.157.6:39876'; 

const CF_FALLBACK_IPS = ['115.94.122.118:50001','sg.881288.xyz:443','tw.881288.xyz:8443','jp.881288.xyz:443','193.122.114.82','sjc.o00o.ooo'];

// 复用 TextEncoder，避免重复创建
const encoder = new TextEncoder();

import { connect } from 'cloudflare:sockets';

export default {
  async fetch(request, env, ctx) {
    try {
      const token = '';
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

      // 修复 spread 类型错误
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

  const parseAddress = (addr) => {
    if (addr[0] === '[') {
      const end = addr.indexOf(']');
      return {
        host: addr.substring(1, end),
        port: parseInt(addr.substring(end + 2), 10)
      };
    }
    const sep = addr.lastIndexOf(':');
    return {
      host: addr.substring(0, sep),
      port: parseInt(addr.substring(sep + 1), 10)
    };
  };

  const isCFError = (err) => {
    const msg = err?.message?.toLowerCase() || '';
    return msg.includes('proxy request') || 
           msg.includes('cannot connect') || 
           msg.includes('cloudflare');
  };

  // SOCKS5 握手逻辑
  const socks5Connect = async (proxyStr, targetHost, targetPort) => {
    // 解析 SOCKS5 配置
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
    } catch (e) {
      throw new Error('Invalid SOCKS5 address format');
    }

    // 1. 连接到 SOCKS5 服务器
    const socket = connect({ hostname: proxyHost, port: proxyPort });
    await socket.opened;
    
    const writer = socket.writable.getWriter();
    const reader = socket.readable.getReader();

    // 2. 协商版本和认证方式
    // 发送: [VER, NMETHODS, METHODS...]
    // 0x00: No Auth, 0x02: User/Pass
    const methods = [0x00];
    if (user && pass) methods.push(0x02);
    
    await writer.write(new Uint8Array([0x05, methods.length, ...methods]));
    
    let { value: methodRes } = await reader.read();
    if (!methodRes || methodRes[0] !== 0x05) throw new Error('SOCKS5 handshake failed');
    
    const selectedMethod = methodRes[1];

    // 3. 如果需要，进行认证
    if (selectedMethod === 0x02) {
      const userBytes = encoder.encode(user);
      const passBytes = encoder.encode(pass);
      // 发送: [VER(0x01), ULEN, USER..., PLEN, PASS...]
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
      throw new Error('SOCKS5 unsupported authentication method');
    }

    // 4. 发送连接请求 (CONNECT)
    // 格式: [VER, CMD, RSV, ATYP, DST.ADDR, DST.PORT]
    // ATYP: 0x03 (Domain Name) 是最安全的，让 SOCKS5 服务器去解析 DNS
    const hostBytes = encoder.encode(targetHost);
    const reqBuf = new Uint8Array(5 + hostBytes.length + 2);
    reqBuf[0] = 0x05; // VER
    reqBuf[1] = 0x01; // CMD: CONNECT
    reqBuf[2] = 0x00; // RSV
    reqBuf[3] = 0x03; // ATYP: Domain
    reqBuf[4] = hostBytes.length; // Domain Len
    reqBuf.set(hostBytes, 5); // Domain
    // Port (Big Endian)
    const view = new DataView(reqBuf.buffer);
    view.setUint16(5 + hostBytes.length, targetPort, false);

    await writer.write(reqBuf);

    // 5. 读取响应
    const { value: connRes } = await reader.read();
    if (!connRes || connRes[1] !== 0x00) {
      throw new Error(`SOCKS5 connect failed: ${connRes ? connRes[1] : 'No response'}`);
    }

    // 握手完成，返回 writer/reader
    return { socket, writer, reader };
  };

  const connectToRemote = async (targetAddr, firstFrameData) => {
    const { host, port } = parseAddress(targetAddr);

    // === SOCKS5 优先逻辑 ===
    if (SOCKS5_PROXY) {
      try {
        const { socket, writer, reader } = await socks5Connect(SOCKS5_PROXY, host, port);
        remoteSocket = socket;
        remoteWriter = writer;
        remoteReader = reader;

        // 发送首帧数据
        if (firstFrameData) {
          await remoteWriter.write(encoder.encode(firstFrameData));
        }

        webSocket.send('CONNECTED');
        pumpRemoteToWebSocket();
        return;
      } catch (err) {
        // 如果 SOCKS5 失败，直接抛错或在这里决定是否回退到直连（根据你的需求，这里直接报错停止）
        // 如果你想 SOCKS5 失败后继续尝试直连，可以把下面的 else 逻辑提取出来
        cleanup();
        throw new Error(`SOCKS5 Error: ${err.message}`);
      }
    }

    // === 原有 Fallback 逻辑 ===
    const attempts = [null, ...CF_FALLBACK_IPS];

    for (let i = 0; i < attempts.length; i++) {
      try {
        remoteSocket = connect({
          hostname: attempts[i] || host,
          port
        });

        if (remoteSocket.opened) await remoteSocket.opened;

        remoteWriter = remoteSocket.writable.getWriter();
        remoteReader = remoteSocket.readable.getReader();

        // 发送首帧数据
        if (firstFrameData) {
          await remoteWriter.write(encoder.encode(firstFrameData));
        }

        webSocket.send('CONNECTED');
        pumpRemoteToWebSocket();
        return;

      } catch (err) {
        // 清理失败的连接
        try { remoteWriter?.releaseLock(); } catch {}
        try { remoteReader?.releaseLock(); } catch {}
        try { remoteSocket?.close(); } catch {}
        remoteWriter = remoteReader = remoteSocket = null;

        // 如果不是 CF 错误或已是最后尝试，抛出错误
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
        else if (data === 'CLOSE') {
          cleanup();
        }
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
