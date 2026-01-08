import { connect } from 'cloudflare:sockets';

/**
 * 高性能异步数据中转 - 针对自研 Go 客户端优化
 * 优化重点：状态机快速路径、零拷贝视图、非阻塞写入
 */

// ============================================
// 全局配置 (请确保与后端服务一致)
// ============================================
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
 * 零拷贝下行转发
 */
async function streamDown(reader, ws) {
    let headerHandled = false;
    try {
        while (true) {
            const { value, done } = await reader.read();
            if (done) break;

            let buffer = value;
            // 移除协议返回校验位
            if (!headerHandled && buffer && buffer.byteLength >= 2) {
                const skip = 2 + buffer[1];
                if (buffer.byteLength >= skip) {
                    buffer = buffer.subarray(skip); // 内存视图偏移，无拷贝
                    headerHandled = true;
                }
            }

            if (buffer && buffer.byteLength > 0) {
                ws.send(buffer);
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
    try { socket?.close(); } catch {}
    try { ws.close(); } catch {}
}
