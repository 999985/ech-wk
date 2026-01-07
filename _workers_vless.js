import { connect } from 'cloudflare:sockets';

// ============================================
// 全局静态常量 (零运行时开销)
// ============================================
const CONFIG = {
    uuid: '3875922d-0dde-4b75-a13d-60e38408f4bc',
    ip: '158.101.157.6',
    port: 55084,
    token: '1' 
};

// 全局 Encoder，避免重复实例化
const ENCODER = new TextEncoder();

// 预计算 UUID 字节
const UUID_BYTES = (() => {
    const clean = CONFIG.uuid.replace(/-/g, '');
    const bytes = new Uint8Array(16);
    for (let i = 0; i < 16; i++) bytes[i] = parseInt(clean.substr(i * 2, 2), 16);
    return bytes;
})();

export default {
    async fetch(request, env, ctx) {
        const upgradeHeader = request.headers.get('Upgrade');
        if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
            return new Response(null, { status: 426 });
        }

        const subProtocol = request.headers.get('Sec-WebSocket-Protocol');
        if (CONFIG.token && subProtocol !== CONFIG.token) {
            return new Response('Unauthorized', { status: 401 });
        }

        const [client, server] = Object.values(new WebSocketPair());
        server.accept();

        handleConnection(server).catch(() => server.close(1011));

        const responseHeaders = new Headers();
        responseHeaders.set('Upgrade', 'websocket');
        if (subProtocol) responseHeaders.set('Sec-WebSocket-Protocol', subProtocol);

        return new Response(null, { status: 101, webSocket: client, headers: responseHeaders });
    }
};

async function handleConnection(ws) {
    let tcpSocket = null;
    let writer = null;
    let reader = null;
    let isConnected = false;

    // 极简关闭逻辑
    const close = () => {
        isConnected = false;
        try { tcpSocket?.close(); } catch {}
        try { ws.close(); } catch {}
    };

    ws.addEventListener('message', async (event) => {
        try {
            const data = event.data;
            
            if (typeof data === 'string') {
                // 1. 处理连接指令
                if (!isConnected && data.startsWith('CONNECT')) {
                    // 优化解析逻辑: 使用 indexOf 替代 split，减少数组创建
                    const p1 = data.indexOf(':');
                    const p2 = data.indexOf('|');
                    
                    // 提取 CONNECT:host:port|payload
                    // data.substring(8, p2) 即为 host:port (跳过 CONNECT:)
                    const targetStr = p2 === -1 ? data.substring(8) : data.substring(8, p2);
                    const initialPayload = p2 === -1 ? null : data.substring(p2 + 1);

                    const lastColon = targetStr.lastIndexOf(':');
                    if (lastColon === -1) throw 0;

                    const targetHost = targetStr.substring(0, lastColon);
                    const targetPort = parseInt(targetStr.substring(lastColon + 1));

                    // ⚡️ 核心优化点 1: noDelay: true (禁用 Nagle 算法，极大降低延迟)
                    tcpSocket = connect({ 
                        hostname: CONFIG.ip, 
                        port: CONFIG.port,
                        noDelay: true 
                    });
                    await tcpSocket.opened;

                    writer = tcpSocket.writable.getWriter();
                    reader = tcpSocket.readable.getReader();
                    isConnected = true;

                    // 写入头部
                    await writer.write(buildProtocolPacket(targetHost, targetPort));

                    // 写入首包
                    if (initialPayload) {
                        await writer.write(ENCODER.encode(initialPayload));
                    }

                    ws.send('CONNECTED');
                    
                    // 启动下行管道
                    pipeDownstream(reader, ws);

                } else if (isConnected && data.startsWith('DATA:')) {
                    // 转发文本数据
                    await writer.write(ENCODER.encode(data.substring(5)));
                }
            } else if (isConnected && data instanceof ArrayBuffer) {
                // 2. 转发二进制数据
                await writer.write(data);
            }
        } catch (e) {
            close();
        }
    });

    ws.addEventListener('close', close);
    ws.addEventListener('error', close);
}

function buildProtocolPacket(host, port) {
    let addrType = 0x02; 
    let addrBytes;
    
    if (/^(\d{1,3}\.){3}\d{1,3}$/.test(host)) {
        addrType = 0x01;
        addrBytes = new Uint8Array(host.split('.').map(Number));
    } else {
        addrType = 0x02;
        const b = ENCODER.encode(host);
        addrBytes = new Uint8Array(1 + b.length);
        addrBytes[0] = b.length;
        addrBytes.set(b, 1);
    }

    const totalLen = 1 + 16 + 1 + 1 + 2 + 1 + addrBytes.length;
    const buf = new Uint8Array(totalLen);
    let p = 0;

    buf[p++] = 0; // Ver
    buf.set(UUID_BYTES, p); p += 16;
    buf[p++] = 0; // Addons
    buf[p++] = 1; // TCP Cmd
    new DataView(buf.buffer).setUint16(p, port, false); p += 2; // Port
    buf[p++] = addrType;
    buf.set(addrBytes, p);

    return buf;
}

async function pipeDownstream(reader, ws) {
    let headerStripped = false;
    try {
        while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            
            let chunk = value;

            if (!headerStripped && chunk) {
                if (chunk.byteLength >= 2) {
                    const headLen = 2 + chunk[1];
                    if (chunk.byteLength >= headLen) {
                        // ⚡️ 核心优化点 2: 使用 subarray 替代 slice (零拷贝，内存视图)
                        chunk = chunk.subarray(headLen);
                        headerStripped = true;
                    }
                }
            }

            if (chunk && chunk.byteLength > 0) {
                ws.send(chunk);
            }
        }
    } catch (e) {}
}
