import { connect } from 'cloudflare:sockets';

// ==========================================
// 1. VLESS 配置
// ==========================================
const VLESS_CONFIG = {
    uuid: '9cabe317-3460-454a-a129-707742fef52a',
    remoteHost: '158.101.157.6',
    remotePort: 2083
};

// ==========================================
// 2. Fallback 列表 (当 VLESS 失败时使用)
// ==========================================
const CF_FALLBACK_IPS = [
    '115.94.122.118:50001',
    'sg.881288.xyz:443',
    'tw.881288.xyz:8443',
    'jp.881288.xyz:443',
    '193.122.114.82',
    'sjc.o00o.ooo'
];

const WS_READY_STATE_OPEN = 1;
const WS_READY_STATE_CLOSING = 2;
const encoder = new TextEncoder();

export default {
  async fetch(request, env, ctx) {
    try {
      const upgradeHeader = request.headers.get('Upgrade');
      if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
        return new URL(request.url).pathname === '/' 
          ? new Response('WebSocket Proxy Server (VLESS Optimized)', { status: 200 })
          : new Response('Expected WebSocket', { status: 426 });
      }

      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      
      handleSession(server).catch((err) => {
        console.error('Session Error:', err);
        safeCloseWebSocket(server);
      });

      return new Response(null, {
        status: 101,
        webSocket: client,
      });
    } catch (err) {
      return new Response(err.toString(), { status: 500 });
    }
  },
};

// UUID 转字节数组
function uuidStr2Bytes(uuidStr) {
    const uuid = uuidStr.replace(/-/g, '');
    const bytes = new Uint8Array(16);
    for (let i = 0; i < 16; i++) {
        bytes[i] = parseInt(uuid.substr(i * 2, 2), 16);
    }
    return bytes;
}

// 地址解析
function parseAddress(addr) {
    let host, port;
    try {
        if (addr[0] === '[') {
            const end = addr.indexOf(']');
            host = addr.substring(1, end);
            if (addr[end + 1] === ':') {
                port = parseInt(addr.substring(end + 2), 10);
            }
        } else {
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
}

async function handleSession(webSocket) {
  let remoteSocket, remoteWriter, remoteReader;
  let isClosed = false;
  let isVlessConnection = false; // 标记当前是否为 VLESS 连接

  const cleanup = () => {
    if (isClosed) return;
    isClosed = true;
    try { remoteWriter?.releaseLock(); } catch {}
    try { remoteReader?.releaseLock(); } catch {}
    try { remoteSocket?.close(); } catch {}
    remoteWriter = remoteReader = remoteSocket = null;
    safeCloseWebSocket(webSocket);
  };

  // 核心数据泵：从远程 Socket 读取数据发回 WebSocket
  const pumpRemoteToWebSocket = async () => {
    let vlessHeaderStripped = false; // 标记是否已经剥离了 VLESS 响应头

    try {
      while (!isClosed && remoteReader) {
        const { done, value } = await remoteReader.read();
        if (done) break;
        if (webSocket.readyState !== WS_READY_STATE_OPEN) break;
        
        let dataToSend = value;

        // 如果是 VLESS 连接，且还没处理过响应头，需要剥离头部
        if (isVlessConnection && !vlessHeaderStripped && value) {
            if (value.byteLength > 0) {
                // VLESS 响应结构: [Version(1)][AddonsLen(1)][Addons(N)][Data...]
                const version = value[0];
                const addonsLen = value[1];
                const headerLen = 2 + addonsLen;
                
                // 简单的校验
                if (version === 0 && value.byteLength >= headerLen) {
                    // 剥离头部，只发送后面的真实数据
                    dataToSend = value.slice(headerLen);
                    vlessHeaderStripped = true;
                } else {
                    // 如果数据看起来不对劲，可能不是标准 VLESS 响应，直接发送或报错
                    // 这里选择尽可能宽容，直接透传
                    vlessHeaderStripped = true;
                }
            }
        }

        if (dataToSend && dataToSend.byteLength > 0) {
            webSocket.send(dataToSend);
        }
      }
    } catch (e) {
       console.error('Reader Error:', e);
    }
    if (!isClosed) cleanup();
  };

  const isCFError = (err) => {
    const msg = err?.message?.toLowerCase() || '';
    return msg.includes('proxy request') || 
           msg.includes('cannot connect') || 
           msg.includes('cloudflare');
  };

  // VLESS 发送握手请求 (不等待响应，防止死锁)
  const vlessWriteHandshake = async (writer, targetHost, targetPort) => {
      const uuidBytes = uuidStr2Bytes(VLESS_CONFIG.uuid);
      
      let addrType = 0x02; // 默认使用 Domain
      let addrBytes;
      
      const isIPv4 = (ip) => /^(\d{1,3}\.){3}\d{1,3}$/.test(ip);
      
      // 这里的处理策略：统一尽量用 Domain (type 2) 发送，兼容性最好
      // 即使是 IP 字符串，V2Ray 服务端也能解析
      if (isIPv4(targetHost)) {
          addrType = 0x01;
          addrBytes = new Uint8Array(targetHost.split('.').map(Number));
      } else {
          addrType = 0x02;
          const domainBytes = encoder.encode(targetHost);
          addrBytes = new Uint8Array(1 + domainBytes.length);
          addrBytes[0] = domainBytes.length;
          addrBytes.set(domainBytes, 1);
      }

      // [Ver][UUID][AddonsLen][Cmd][Port][AddrType][Addr]
      const totalLen = 1 + 16 + 1 + 1 + 2 + 1 + addrBytes.length;
      const reqBuf = new Uint8Array(totalLen);
      let offset = 0;

      reqBuf[offset++] = 0x00; // Ver
      reqBuf.set(uuidBytes, offset); offset += 16;
      reqBuf[offset++] = 0x00; // AddonsLen
      reqBuf[offset++] = 0x01; // Cmd TCP
      
      const view = new DataView(reqBuf.buffer);
      view.setUint16(offset, targetPort, false); // Port Big Endian
      offset += 2;

      reqBuf[offset++] = addrType;
      reqBuf.set(addrBytes, offset);

      await writer.write(reqBuf);
  };

  const connectToRemote = async (targetAddr, firstFrameData) => {
    const parsed = parseAddress(targetAddr);
    const targetHost = parsed.host;
    const targetPort = parsed.port; 

    // 1. 尝试 VLESS 连接
    try {
        remoteSocket = connect({ 
            hostname: VLESS_CONFIG.remoteHost, 
            port: VLESS_CONFIG.remotePort 
        });
        await remoteSocket.opened;

        remoteWriter = remoteSocket.writable.getWriter();
        remoteReader = remoteSocket.readable.getReader();
        
        // 发送 VLESS 握手头
        await vlessWriteHandshake(remoteWriter, targetHost, targetPort);
        
        // 标记为 VLESS 模式，以便 Reader 剥离响应头
        isVlessConnection = true;

        // 【关键】立即发送客户端的首包数据（如果有）
        // 这样服务端才会收到 Request，从而吐出 Response
        if (firstFrameData) {
            await remoteWriter.write(encoder.encode(firstFrameData));
        }

        webSocket.send('CONNECTED');
        pumpRemoteToWebSocket();
        return;

    } catch (err) {
        console.log(`VLESS Failed: ${err.message}, trying fallback...`);
        // 重置状态
        isClosed = false;
        isVlessConnection = false;
        try { remoteWriter?.releaseLock(); } catch {}
        try { remoteReader?.releaseLock(); } catch {}
        try { remoteSocket?.close(); } catch {}
        remoteWriter = remoteReader = remoteSocket = null;
    }

    // 2. 失败后尝试 Fallback
    const attempts = [...CF_FALLBACK_IPS];
    for (let i = 0; i < attempts.length; i++) {
        try {
            let connectHost = targetHost;
            let connectPort = targetPort;
            
            // Fallback 解析
            const fb = parseAddress(attempts[i]);
            if (fb.host) {
                connectHost = fb.host;
                if (fb.port) connectPort = fb.port;
            }

            remoteSocket = connect({ hostname: connectHost, port: connectPort });
            await remoteSocket.opened;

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

            if (i === attempts.length - 1) throw err;
        }
    }
  };

  // 处理 WebSocket 消息
  webSocket.addEventListener('message', async (event) => {
    if (isClosed) return;
    try {
      const data = event.data;
      if (typeof data === 'string') {
        if (data.startsWith('CONNECT:')) {
            const sep = data.indexOf('|', 8);
            if (sep !== -1) {
                await connectToRemote(data.substring(8, sep), data.substring(sep + 1));
            } else {
                await connectToRemote(data.substring(8), null);
            }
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
    if (ws.readyState === WS_READY_STATE_OPEN || ws.readyState === WS_READY_STATE_CLOSING) {
      ws.close(1000, 'Server closed');
    }
  } catch {}
}
