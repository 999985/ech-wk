import { connect } from 'cloudflare:sockets';

const UPSTREAM = {
    uuid: '3875922d-0dde-4b75-a13d-60e38408f4bc',
    ip: '158.101.157.6',
    port: 55084
};

export default {
    async fetch(request, env, ctx) {
        // 1. 简单的 WebSocket 识别
        const upgradeHeader = request.headers.get('Upgrade');
        if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
            return new Response(null, { status: 426 });
        }

        const [client, server] = Object.values(new WebSocketPair());
        server.accept();

        // 2. 启动会话 (异步处理，出错直接静默关闭)
        handleConnection(server).catch(() => server.close(1011));

        return new Response(null, { status: 101, webSocket: client });
    }
};

// UUID 转字节缓存
function getUuidBytes(str) {
    const clean = str.replace(/-/g, '');
    const bytes = new Uint8Array(16);
    for (let i = 0; i < 16; i++) {
        bytes[i] = parseInt(clean.substr(i * 2, 2), 16);
    }
    return bytes;
}

// 核心连接处理
async function handleConnection(ws) {
    let tcpSocket = null;
    let writer = null;
    let reader = null;
    let isConnected = false;

    // 清理函数
    const close = () => {
        isConnected = false;
        try { tcpSocket?.close(); } catch {}
        try { ws.close(); } catch {}
    };

    // 监听客户端消息
    ws.addEventListener('message', async (event) => {
        try {
            const data = event.data;
            
            // 处理握手指令 (文本格式)
            if (typeof data === 'string') {
                if (!isConnected && (data.startsWith('CONNECT'))) {
                    // 解析指令: CONNECT:HOST:PORT|DATA
                    const parts = data.split('|');
                    const targetPart = parts[0].replace('CONNECT:', ''); 
                    const initialData = parts[1]; // 首包数据(Early Data)

                    // 解析目标地址
                    const lastColon = targetPart.lastIndexOf(':');
                    if (lastColon === -1) throw new Error('Format Error');
                    
                    const targetHost = targetPart.substring(0, lastColon);
                    const targetPort = parseInt(targetPart.substring(lastColon + 1));

                    // 1. 建立 TCP 连接 (不使用任何备用节点，失败即断开)
                    tcpSocket = connect({ 
                        hostname: UPSTREAM.ip, 
                        port: UPSTREAM.port 
                    });
                    await tcpSocket.opened;

                    writer = tcpSocket.writable.getWriter();
                    reader = tcpSocket.readable.getReader();
                    isConnected = true;

                    // 2. 发送协议握手头 (核心逻辑)
                    await writer.write(buildProtocolHeader(targetHost, targetPort));

                    // 3. 发送首包数据 (如果有)
                    if (initialData) {
                        await writer.write(new TextEncoder().encode(initialData));
                    }

                    // 4. 告知客户端连接成功
                    ws.send('CONNECTED');

                    // 5. 启动下行数据泵 (TCP -> WS)
                    pipeDownstream(reader, ws);

                } else if (isConnected && data.startsWith('DATA:')) {
                    // 转发后续文本数据
                    await writer.write(new TextEncoder().encode(data.substring(5)));
                }
            } 
            // 处理二进制数据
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

// 构建协议头 (严格按照之前的成功逻辑)
function buildProtocolHeader(host, port) {
    const idBytes = getUuidBytes(UPSTREAM.uuid);
    const encoder = new TextEncoder();
    
    let addrType = 0x02; // 默认 Domain
    let addrBytes;
    
    // 恢复 IPv4 检测，有些服务端对 Type 2 传 IP 不兼容
    if (/^(\d{1,3}\.){3}\d{1,3}$/.test(host)) {
        addrType = 0x01; // IPv4
        addrBytes = new Uint8Array(host.split('.').map(Number));
    } else {
        // 域名
        addrType = 0x02;
        const hostBuf = encoder.encode(host);
        addrBytes = new Uint8Array(1 + hostBuf.length);
        addrBytes[0] = hostBuf.length;
        addrBytes.set(hostBuf, 1);
    }

    // 拼装: [Ver][ID][Addons][Cmd][Port][Type][Addr]
    const totalLen = 1 + 16 + 1 + 1 + 2 + 1 + addrBytes.length;
    const buf = new Uint8Array(totalLen);
    let p = 0;

    buf[p++] = 0x00; // Version
    buf.set(idBytes, p); p += 16;
    buf[p++] = 0x00; // Addons Len
    buf[p++] = 0x01; // Cmd (TCP)
    
    const view = new DataView(buf.buffer);
    view.setUint16(p, port, false); p += 2; // Port Big Endian

    buf[p++] = addrType;
    buf.set(addrBytes, p);

    return buf;
}

// 下行管道：负责剥离响应头并转发数据
async function pipeDownstream(reader, ws) {
    let headerStripped = false;

    try {
        while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            
            let data = value;

            // 头部剥离逻辑 (防止死锁的关键)
            // 响应格式: [Ver][AddonsLen][Addons][Data]
            if (!headerStripped && data) {
                if (data.byteLength >= 2) {
                    const addonsLen = data[1];
                    const headLen = 2 + addonsLen;
                    if (data.byteLength >= headLen) {
                        data = data.slice(headLen);
                        headerStripped = true;
                    }
                }
            }

            if (data && data.byteLength > 0) {
                ws.send(data);
            }
        }
    } catch (e) {
        // 忽略读取错误
    }
}
