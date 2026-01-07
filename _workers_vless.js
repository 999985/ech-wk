import { connect } from 'cloudflare:sockets';

// ============================================
// 配置区域
// ============================================
const CONFIG = {
    // 你的服务端 UUID
    uuid: '3875922d-0dde-4b75-a13d-60e38408f4bc',
    // 远程服务器地址
    ip: '158.101.157.6',
    // 远程端口
    port: 55084,
    // 鉴权密码 (留空则不验证)
    token: '1' 
};

export default {
    async fetch(request, env, ctx) {
        const upgradeHeader = request.headers.get('Upgrade');
        if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
            return new Response(null, { status: 426 });
        }

        // ============================
        // 鉴权逻辑 (恢复部分)
        // ============================
        const subProtocol = request.headers.get('Sec-WebSocket-Protocol');
        if (CONFIG.token && subProtocol !== CONFIG.token) {
            return new Response('Unauthorized', { status: 401 });
        }

        const [client, server] = Object.values(new WebSocketPair());
        server.accept();

        // 启动核心业务，出错静默关闭
        handleConnection(server).catch(() => server.close(1011));

        // 握手成功响应
        const responseHeaders = new Headers();
        responseHeaders.set('Upgrade', 'websocket');
        if (subProtocol) {
            responseHeaders.set('Sec-WebSocket-Protocol', subProtocol);
        }

        return new Response(null, { 
            status: 101, 
            webSocket: client,
            headers: responseHeaders
        });
    }
};

// UUID 预处理
const UUID_BYTES = (() => {
    const clean = CONFIG.uuid.replace(/-/g, '');
    const bytes = new Uint8Array(16);
    for (let i = 0; i < 16; i++) bytes[i] = parseInt(clean.substr(i * 2, 2), 16);
    return bytes;
})();

async function handleConnection(ws) {
    let tcpSocket = null;
    let writer = null;
    let reader = null;
    let isConnected = false;

    const close = () => {
        isConnected = false;
        try { tcpSocket?.close(); } catch {}
        try { ws.close(); } catch {}
    };

    ws.addEventListener('message', async (event) => {
        try {
            const data = event.data;
            
            // 1. 处理控制指令 (文本)
            if (typeof data === 'string') {
                if (!isConnected && data.startsWith('CONNECT')) {
                    // 解析: CONNECT:HOST:PORT|DATA
                    const parts = data.split('|');
                    const targetStr = parts[0].replace('CONNECT:', ''); 
                    const initialPayload = parts[1];

                    // 解析 Host/Port
                    const lastColon = targetStr.lastIndexOf(':');
                    if (lastColon === -1) throw new Error();
                    
                    const targetHost = targetStr.substring(0, lastColon);
                    const targetPort = parseInt(targetStr.substring(lastColon + 1));

                    // 连接上游
                    tcpSocket = connect({ hostname: CONFIG.ip, port: CONFIG.port });
                    await tcpSocket.opened;

                    writer = tcpSocket.writable.getWriter();
                    reader = tcpSocket.readable.getReader();
                    isConnected = true;

                    // 构建并写入协议头
                    const header = buildProtocolPacket(targetHost, targetPort);
                    await writer.write(header);

                    // 写入首包数据 (Early Data)
                    if (initialPayload) {
                        await writer.write(new TextEncoder().encode(initialPayload));
                    }

                    ws.send('CONNECTED');
                    
                    // 启动下行管道
                    pipeDownstream(reader, ws);

                } else if (isConnected && data.startsWith('DATA:')) {
                    // 纯文本数据转发
                    await writer.write(new TextEncoder().encode(data.substring(5)));
                }
            } 
            // 2. 处理二进制数据 (ArrayBuffer)
            else if (isConnected && data instanceof ArrayBuffer) {
                await writer.write(new Uint8Array(data));
            }
        } catch (e) {
            close();
        }
    });

    ws.addEventListener('close', close);
    ws.addEventListener('error', close);
}

// 核心协议构建 (保留你要求的 IPv4 检测逻辑)
function buildProtocolPacket(host, port) {
    const encoder = new TextEncoder();
    let addrType = 0x02; // 默认 Domain
    let addrBytes;
    
    // IPv4 检测
    if (/^(\d{1,3}\.){3}\d{1,3}$/.test(host)) {
        addrType = 0x01;
        addrBytes = new Uint8Array(host.split('.').map(Number));
    } else {
        addrType = 0x02;
        const b = encoder.encode(host);
        addrBytes = new Uint8Array(1 + b.length);
        addrBytes[0] = b.length;
        addrBytes.set(b, 1);
    }

    // [Ver][ID][Addons][Cmd][Port][Type][Addr]
    const totalLen = 1 + 16 + 1 + 1 + 2 + 1 + addrBytes.length;
    const buf = new Uint8Array(totalLen);
    let p = 0;

    buf[p++] = 0; // Ver
    buf.set(UUID_BYTES, p); p += 16;
    buf[p++] = 0; // Addons
    buf[p++] = 1; // TCP Cmd
    
    const view = new DataView(buf.buffer);
    view.setUint16(p, port, false); p += 2;

    buf[p++] = addrType;
    buf.set(addrBytes, p);

    return buf;
}

// 下行流处理 (头部剥离)
async function pipeDownstream(reader, ws) {
    let headerStripped = false;
    try {
        while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            
            let chunk = value;

            if (!headerStripped && chunk) {
                // 协议响应: [Ver][AddonsLen][Addons][Data]
                // 剥离头部
                if (chunk.byteLength >= 2) {
                    const addonsLen = chunk[1];
                    const headLen = 2 + addonsLen;
                    if (chunk.byteLength >= headLen) {
                        chunk = chunk.slice(headLen);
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
