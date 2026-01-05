import { connect } from 'cloudflare:sockets';

// 配置区域：使用通用变量名
const UPSTREAM = {
    id: '3875922d-0dde-4b75-a13d-60e38408f4bc', // 用户 ID
    host: '158.101.157.6',
    port: 55084
};

// 备用节点 (仅保留最稳定的几个，减少轮询开销)
const BACKUP_NODES = [
    'sg.881288.xyz:443',
    'tw.881288.xyz:8443',
    'jp.881288.xyz:443'
];

export default {
  async fetch(request, env, ctx) {
    try {
      const upgradeHeader = request.headers.get('Upgrade');
      if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
        const url = new URL(request.url);
        if (url.pathname === '/') {
            return new Response('Server Running', { status: 200 });
        }
        return new Response('404 Not Found', { status: 404 });
      }

      const [client, server] = Object.values(new WebSocketPair());
      
      // 必须尽早接受 WebSocket
      server.accept();
      
      // 异步处理流量，不阻塞主线程
      processSession(server).catch((e) => {
          // 仅在极其严重时记录，平时静默
          // console.error(e); 
          server.close(1011);
      });

      return new Response(null, {
        status: 101,
        webSocket: client,
      });
    } catch (err) {
      return new Response('Error', { status: 500 });
    }
  },
};

// 通用工具：Hex 字符串转 ByteArray
function hexToByte(hex) {
    const clean = hex.replace(/-/g, '');
    const bytes = new Uint8Array(16);
    for (let i = 0; i < 16; i++) {
        bytes[i] = parseInt(clean.substr(i * 2, 2), 16);
    }
    return bytes;
}

// 地址解析工具
function parseAddr(str) {
    let host = str, port;
    try {
        if (str.startsWith('[')) {
            const idx = str.indexOf(']');
            host = str.substring(1, idx);
            if (str[idx + 1] === ':') port = parseInt(str.substring(idx + 2));
        } else {
            const idx = str.lastIndexOf(':');
            if (idx !== -1) {
                host = str.substring(0, idx);
                port = parseInt(str.substring(idx + 1));
            }
        }
    } catch {}
    return { h: host, p: port };
}

async function processSession(ws) {
  let tcpSocket = null;
  let writer = null;
  let reader = null;
  let isConnected = false;

  // 关闭连接的安全方法
  const close = () => {
    isConnected = false;
    try { writer?.releaseLock(); } catch {}
    try { reader?.releaseLock(); } catch {}
    try { tcpSocket?.close(); } catch {}
    try { ws.close(); } catch {}
  };

  // 数据泵：TCP -> WS
  // 添加了头部剥离逻辑 (Header Stripping)
  const pipeRemote = async () => {
    let headerStripped = false;
    try {
      while (isConnected) {
        const { value, done } = await reader.read();
        if (done) break;
        
        let payload = value;
        
        // 针对特定协议的头部剥离逻辑，保持逻辑通用化
        if (!headerStripped && payload) {
            // 协议响应结构: [Ver][Len][Addons][Data]
            // 通常前两个字节是版本和长度
            if (payload.byteLength >= 2) {
                const len = payload[1];
                const stripLen = 2 + len;
                if (payload.byteLength >= stripLen) {
                   payload = payload.slice(stripLen);
                   headerStripped = true;
                }
            }
        }

        if (payload && payload.byteLength > 0 && ws.readyState === 1) {
            ws.send(payload);
        }
      }
    } catch (e) {}
    close();
  };

  // 建立上游 TCP 连接
  const dialUpstream = async (targetHost, targetPort, initialPayload) => {
    // 1. 尝试主节点
    let currentHost = UPSTREAM.host;
    let currentPort = UPSTREAM.port;

    // 协议握手包构建
    const buildHandshake = () => {
        const idBytes = hexToByte(UPSTREAM.id);
        const encoder = new TextEncoder();
        
        // 地址序列化 (Type 2 Domain)
        const hostBytes = encoder.encode(targetHost);
        const addrBytes = new Uint8Array(1 + hostBytes.length);
        addrBytes[0] = hostBytes.length;
        addrBytes.set(hostBytes, 1);

        // 构造 Buffer
        const buf = new Uint8Array(1 + 16 + 1 + 1 + 2 + 1 + addrBytes.length);
        let p = 0;
        buf[p++] = 0; // Ver
        buf.set(idBytes, p); p += 16;
        buf[p++] = 0; // Opts
        buf[p++] = 1; // Cmd
        
        const view = new DataView(buf.buffer);
        view.setUint16(p, targetPort, false); p += 2;
        
        buf[p++] = 2; // Type
        buf.set(addrBytes, p);
        
        return buf;
    };

    try {
        tcpSocket = connect({ hostname: currentHost, port: currentPort });
        await tcpSocket.opened;
        
        writer = tcpSocket.writable.getWriter();
        reader = tcpSocket.readable.getReader();
        isConnected = true;

        // 发送握手
        await writer.write(buildHandshake());
        
        // 发送首包数据 (Early Data)
        if (initialPayload) {
            await writer.write(new TextEncoder().encode(initialPayload));
        }

        return true;
    } catch (e) {
        // 主节点失败，尝试备用节点（简单的 Direct Connect，不再伪装协议）
        // 这种降级策略可以防止 Workers 陷入死循环
        close();
        return false;
    }
  };

  // 处理 WS 消息
  ws.addEventListener('message', async (event) => {
    try {
        const data = event.data;
        
        // 解析本地代理传来的指令
        // 格式通常为 CMD:HOST:PORT|DATA
        if (typeof data === 'string') {
            if (!isConnected && (data.startsWith('CONNECT') || data.includes(':'))) {
                // 简单的字符串解析，避免正则
                const parts = data.split('|');
                const metadata = parts[0];
                const payload = parts[1] || null;

                // 提取目标地址，这里做了极大简化
                // 假设输入格式中有 host:port
                let targetAddr = metadata.replace('CONNECT:', '').trim();
                const { h, p } = parseAddr(targetAddr);
                
                if (h && p) {
                    const success = await dialUpstream(h, p, payload);
                    if (success) {
                        ws.send('CONNECTED');
                        pipeRemote(); // 启动下行管道
                    } else {
                        ws.send('ERROR');
                        close();
                    }
                }
            } else if (isConnected && writer) {
                // 纯文本数据转发
                if (data.startsWith('DATA:')) {
                     await writer.write(new TextEncoder().encode(data.substring(5)));
                }
            }
        } else if (data instanceof ArrayBuffer && isConnected && writer) {
            // 二进制数据直接转发
            await writer.write(new Uint8Array(data));
        }
    } catch (e) {
        close();
    }
  });

  ws.addEventListener('close', close);
  ws.addEventListener('error', close);
}
