import { connect } from 'cloudflare:sockets';

// ==========================================
// 1. 配置区域
// ==========================================
const FIXED_FALLBACK_IPS = []; // 静态兜底IP
const TOKEN = '1'; 
const MAX_FAILURES = 5;

export default {
  async fetch(request, env, ctx) {
    try {
      const url = new URL(request.url);
      const upgradeHeader = request.headers.get('Upgrade');
      const isKvBound = !!(env && env.KV);

      if (upgradeHeader === 'websocket' || upgradeHeader === 'WebSocket') {
        return await Proxy_Handler(request, env, ctx);
      }
      
      if (url.pathname === '/admin' || url.pathname.startsWith('/api/')) {
        // 增加对 /admin 路径的 Token 校验
        if (url.searchParams.get('token') !== TOKEN) {
          return new Response('', { status: 401 });
        }
        return Admin_Handler(request, env, isKvBound);
      }

      return new Response('', { status: 400 });
    } catch (err) {
      return new Response(err.toString(), { status: 500 });
    }
  },

  async scheduled(event, env, ctx) {
    if (!env.KV) return;
    ctx.waitUntil(Cron_Job(env));
  }
};

// ######################################################################
// 区域 A: 代理核心 (优先级：SOCKS5 -> 直连 -> 优选节点 -> 兜底)
// ######################################################################
async function Proxy_Handler(request, env, ctx) {
  const protocolHeader = request.headers.get('Sec-WebSocket-Protocol');
  if (TOKEN && protocolHeader !== TOKEN) return new Response('', { status: 401 });
  
  const webSocketPair = new WebSocketPair();
  const [client, server] = Object.values(webSocketPair);
  server.accept();
  ctx.waitUntil(Proxy_HandleSession(server, env));
  
  return new Response(null, { 
    status: 101, 
    webSocket: client, 
    headers: protocolHeader ? { 'Sec-WebSocket-Protocol': protocolHeader } : {} 
  });
}

async function Proxy_HandleSession(webSocket, env) {
  let remoteSocket = null, writer = null, reader = null, isConnected = false;
  const close = () => { isConnected = false; try { webSocket.close(); if(remoteSocket) remoteSocket.close(); if(writer) writer.releaseLock(); if(reader) reader.releaseLock(); } catch {} };
  
  webSocket.addEventListener('message', async (event) => {
    try {
      const data = event.data;
      if (data instanceof ArrayBuffer) { 
        if (isConnected && writer) writer.write(new Uint8Array(data)).catch(close); 
        return; 
      }
      if (!isConnected && typeof data === 'string' && (data.includes('CONNECT') || data.includes('conn'))) {
        const parts = Utils_ParseTarget(data);
        if (!parts) return close();
        
        // 建立连接
        remoteSocket = await Proxy_RaceConnect(parts.host, parts.port, env);
        if (!remoteSocket) return close();
        
        isConnected = true; 
        writer = remoteSocket.writable.getWriter(); 
        reader = remoteSocket.readable.getReader();
        webSocket.send('CONNECTED');
        Proxy_Pump(reader, webSocket).catch(close);
      }
    } catch (err) { close(); }
  });
  webSocket.addEventListener('close', close); 
}

async function Proxy_RaceConnect(host, port, env) {
  const options = { secureTransport: 'off', allowHalfOpen: false, noDelay: true };

  // ============================================================
  // 优先级 1: SOCKS5 代理 (强制优先)
  // ============================================================
  if (env && env.KV) {
    try {
      const socksConf = await env.KV.get('SOCKS_CONF', { type: 'json' });
      if (socksConf && socksConf.enabled && socksConf.host && socksConf.port) {
        try {
            const s5Socket = await Socks5_Connect(socksConf, host, port);
            if (s5Socket) return s5Socket;
        } catch(s5Err) {}
      }
    } catch (err) {}
  }

  // ============================================================
  // 优先级 2: Worker 直连
  // ============================================================
  try {
    const s = connect({ hostname: host, port: port }, options);
    await s.opened; return s;
  } catch (e) {}

  // ============================================================
  // 优先级 3: 优选节点
  // ============================================================
  if (env && env.KV) {
    const raw = await env.KV.get('FALLBACK_IPS', { type: 'json' });
    if (raw && raw.length) {
      const validNodes = raw.filter(n => n.lat > 0);
      const homeNodes = validNodes.filter(n => n.info?.type === 'home').sort((a, b) => a.lat - b.lat);
      for (const node of homeNodes) {
        try { return await Proxy_ConnectTo(host, port, node.ip, options); } catch (err) {}
      }
      const centerNodes = validNodes.filter(n => n.info?.type !== 'home').sort((a, b) => a.lat - b.lat);
      for (const node of centerNodes) {
        try { return await Proxy_ConnectTo(host, port, node.ip, options); } catch (err) {}
      }
    }
  }

  // ============================================================
  // 优先级 4: 静态兜底 IP
  // ============================================================
  for (const fixedIp of FIXED_FALLBACK_IPS) {
    try { return await Proxy_ConnectTo(host, port, fixedIp, options); } catch (err) {}
  }

  return null;
}

// ============ SOCKS5 协议实现 ============
async function Socks5_Connect(conf, targetHost, targetPort) {
  const socket = connect({ hostname: conf.host, port: parseInt(conf.port) }, { secureTransport: 'off' });
  const timeout = new Promise((_, reject) => setTimeout(() => reject(new Error('Timeout')), 3000));
  await Promise.race([socket.opened, timeout]);
  const writer = socket.writable.getWriter();
  const reader = socket.readable.getReader();
  try {
    await writer.write(new Uint8Array([0x05, 0x02, 0x00, 0x02])); 
    let res = await Promise.race([reader.read(), timeout]);
    if (res.done || res.value.length < 2 || res.value[0] !== 0x05) throw new Error('Handshake Error');
    const authMethod = res.value[1];
    if (authMethod === 0x02) {
      if (!conf.user || !conf.pass) throw new Error('Auth Required');
      const u = new TextEncoder().encode(conf.user);
      const p = new TextEncoder().encode(conf.pass);
      const authPacket = new Uint8Array(3 + u.length + p.length);
      authPacket[0] = 0x01; authPacket[1] = u.length; authPacket.set(u, 2);
      authPacket[2 + u.length] = p.length; authPacket.set(p, 3 + u.length);
      await writer.write(authPacket);
      res = await Promise.race([reader.read(), timeout]);
      if (res.done || res.value[1] !== 0x00) throw new Error('Auth Failed');
    } else if (authMethod !== 0x00) {
      throw new Error('Unsupported Auth Method');
    }
    const d = new TextEncoder().encode(targetHost);
    const req = new Uint8Array(7 + d.length);
    req[0] = 0x05; req[1] = 0x01; req[2] = 0x00; req[3] = 0x03; 
    req[4] = d.length; req.set(d, 5);
    const pVal = parseInt(targetPort);
    req[5 + d.length] = (pVal >> 8) & 0xff;
    req[6 + d.length] = pVal & 0xff;
    await writer.write(req);
    res = await Promise.race([reader.read(), timeout]);
    if (res.done || res.value[1] !== 0x00) throw new Error('Socks5 Connect Failed');
    writer.releaseLock();
    reader.releaseLock();
    return socket;
  } catch (e) {
    try { writer.releaseLock(); reader.releaseLock(); } catch {}
    socket.close();
    throw e;
  }
}

async function Proxy_ConnectTo(ogHost, ogPort, fallbackStr, options) {
  const { host, port } = Utils_ParseAddr(fallbackStr);
  const socket = connect({ hostname: host, port: port || ogPort }, options);
  await socket.opened; return socket;
}

async function Proxy_Pump(reader, webSocket) {
  try { while (true) { const { done, value } = await reader.read(); if (done) break; if (webSocket.readyState === WebSocket.OPEN) webSocket.send(value); else break; } } catch (e) {} finally { try { reader.releaseLock(); } catch {} if (webSocket.readyState === WebSocket.OPEN) webSocket.close(); }
}

// ######################################################################
// 区域 B: Cron Job
// ######################################################################
async function Cron_Job(env) {
  const raw = await env.KV.get('FALLBACK_IPS', { type: 'json' });
  if (!raw) return;
  let nodes = raw.map(item => typeof item === 'string' ? { ip: item, lat: -1, fails: 0, info: {}, ts: 0 } : item);
  const candidates = nodes.sort(() => Math.random() - 0.5).slice(0, 8);
  await Promise.all(candidates.map(async (node) => {
    const res = await Admin_SingleTest(node.ip, false); 
    if (res.success) { node.lat = res.latency; node.fails = 0; node.ts = Date.now(); } 
    else { node.lat = -1; node.fails = (node.fails || 0) + 1; }
    const idx = nodes.findIndex(n => n.ip === node.ip);
    if(idx !== -1) nodes[idx] = node;
  }));
  await env.KV.put('FALLBACK_IPS', JSON.stringify(nodes.filter(n => (n.fails || 0) < MAX_FAILURES)));
}

// ######################################################################
// 区域 C: API
// ######################################################################
async function Admin_Handler(request, env, isKvBound) {
  const url = new URL(request.url);
  if (url.pathname === '/admin') return Admin_Panel(request, env, isKvBound);
  if (url.pathname.startsWith('/api/')) return Admin_Api(request, env, isKvBound);
  return new Response('404', {status: 404});
}

async function Admin_Api(request, env, isKvBound) {
  const url = new URL(request.url), token = url.searchParams.get('token');
  if (token !== TOKEN) return new Response(JSON.stringify({ error: 'Unauthorized' }), { status: 401 });
  const headers = { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' };

  if (url.pathname === '/api/list') {
    const kvData = isKvBound ? (await env.KV.get('FALLBACK_IPS', { type: 'json' })) : null;
    const socksConf = isKvBound ? (await env.KV.get('SOCKS_CONF', { type: 'json' })) : null;
    return new Response(JSON.stringify({ 
      source: isKvBound ? (kvData?'kv':'kv_empty') : 'system', 
      nodes: kvData || [],
      socksStatus: (socksConf && socksConf.enabled) ? 'on' : 'off'
    }), { headers });
  }

  if (url.pathname === '/api/socks-get') {
    if (!isKvBound) return new Response('{}', { headers });
    return new Response(JSON.stringify(await env.KV.get('SOCKS_CONF', { type: 'json' }) || {}), { headers });
  }
  if (url.pathname === '/api/socks-set') {
    if (!isKvBound) return new Response('Err KV', { status: 500 });
    await env.KV.put('SOCKS_CONF', JSON.stringify(await request.json()));
    return new Response('OK', { headers });
  }
  if (url.pathname === '/api/socks-test') {
    const body = await request.json(); 
    const res = await Admin_TestSocksConnection(body);
    return new Response(JSON.stringify(res), { headers });
  }

  if (url.pathname === '/api/test-single') return new Response(JSON.stringify(await Admin_DualTest(url.searchParams.get('ip'))), { headers });
  if (url.pathname === '/api/test-speed') return new Response(JSON.stringify(await Admin_SpeedMeasure(url.searchParams.get('ip'))), { headers });

  if (!isKvBound) return new Response(JSON.stringify({ error: 'KV_MISSING' }), { status: 500 });
  let list = (await env.KV.get('FALLBACK_IPS', { type: 'json' })) || [];
  
  if (request.method === 'POST') {
    const body = await request.json().catch(()=>({}));
    if (url.pathname === '/api/batch-add') {
      const existSet = new Set(list.map(n => n.ip));
      (body.ips || []).forEach(ip => { if (!existSet.has(ip)) list.push({ ip, lat: -1, fails: 0, info: {}, ts: Date.now() }); });
    } else if (url.pathname === '/api/del') {
      list = list.filter(n => n.ip !== body.ip);
    } else if (url.pathname === '/api/batch-del') {
      const delSet = new Set(body.ips || []);
      list = list.filter(n => !delSet.has(n.ip));
    } else if (url.pathname === '/api/update-all') {
      list = body.nodes || [];
    } else if (url.pathname === '/api/reset') {
      await env.KV.delete('FALLBACK_IPS'); return new Response('OK', { headers });
    }
    await env.KV.put('FALLBACK_IPS', JSON.stringify(list));
    return new Response('OK', { headers });
  }
  return new Response('404', { status: 404 });
}

// ==========================================
async function Admin_TestSocksConnection(conf) {
  if (!conf.host || !conf.port) return { success: false, msg: '参数不全' };
  
  let totalTime = 0;
  let successCount = 0;
  let lastErr = null;

  // 循环测速 3 次
  for (let i = 0; i < 3; i++) {
    const start = Date.now();
    let socket;
    try {
      // 尝试连接 google.com:443
      socket = await Socks5_Connect(conf, 'www.google.com', 443);
      const time = Date.now() - start;
      if (socket) {
        socket.close();
        totalTime += time;
        successCount++;
      }
    } catch (e) {
      if (socket) socket.close();
      lastErr = e;
    }
    // 每次间隔 200ms 避免过快
    if(i < 2) await new Promise(r => setTimeout(r, 200)); 
  }

  if (successCount > 0) {
    // 取平均延迟
    return { success: true, latency: Math.round(totalTime / successCount) };
  } else {
    return { success: false, msg: lastErr ? (lastErr.message || '连接超时') : '所有尝试均失败' };
  }
}

async function Admin_DualTest(ipStr) {
  const r1 = await Admin_SingleTest(ipStr, true);
  if (!r1.success) return r1;
  const r2 = await Admin_SingleTest(ipStr, false);
  return { status: 'ok', success: true, latency: Math.round((r1.latency + (r2.success?r2.latency:r1.latency))/2), ...r1 };
}

async function Admin_SingleTest(ipStr, checkGeo = true) {
  const { host, port } = Utils_ParseAddr(ipStr);
  let socket; const start = Date.now();
  try {
    socket = connect({ hostname: host, port: port || 443 }, { secureTransport: 'off' });
    await Promise.race([socket.opened, new Promise((_, r) => setTimeout(() => r(new Error('T')), 2000))]);
    const tcpTime = Date.now() - start;
    socket.close();
    let geo = { country: '', isp: '', type: 'unknown' };
    if(checkGeo) {
      const gres = await fetch(`http://ip-api.com/json/${host}?fields=status,countryCode,isp,hosting`).then(r=>r.json()).catch(()=>({}));
      if(gres.status === 'success') geo = { country: gres.countryCode, isp: gres.isp, type: gres.hosting?'center':'home' };
    }
    return { success: true, latency: tcpTime, ...geo };
  } catch (e) { if(socket) socket.close(); return { success: false, latency: -1 }; }
}

async function Admin_SpeedMeasure(ipStr) {
  const { host, port } = Utils_ParseAddr(ipStr);
  let socket; 
  try {
    socket = connect({ hostname: host, port: port || 443 }, { secureTransport: 'off' });
    await Promise.race([socket.opened, new Promise((_, r) => setTimeout(() => r(new Error('T')), 2000))]);
    const writer = socket.writable.getWriter(), reader = socket.readable.getReader();
    await writer.write(new TextEncoder().encode(`GET /__down?bytes=20000000 HTTP/1.1\r\nHost: speed.cloudflare.com\r\nConnection: close\r\n\r\n`));
    let total = 0, start = Date.now();
    while (Date.now() - start < 2500) {
      const { value, done } = await Promise.race([reader.read(), new Promise(r => setTimeout(() => r({done:true}), 2500))]);
      if (done || !value) break;
      total += value.byteLength;
      if (total > 0 && Date.now() - start > 1000 && total < 10240) break; 
    }
    const duration = (Date.now() - start) / 1000;
    const mbps = duration > 0 ? ((total * 8) / (duration * 1000000)) : 0;
    writer.releaseLock(); reader.releaseLock(); socket.close();
    return (mbps > 0.01) ? { success: true, speed: parseFloat(mbps.toFixed(2)) } : { success: false, speed: 0 };
  } catch (e) { if(socket) socket.close(); return { success: false, speed: 0 }; }
}

// ######################################################################
// 区域 D: 面板
// ######################################################################
// ==========================================
// ==========================================
// 替换原有的 Admin_Panel 函数 (包含增删改查、导入导出、测速、排序)
// ==========================================
async function Admin_Panel(request, env, isKvBound) {
  const html = `
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>节点管理 Pro Max</title>
<style>
:root{
  --p:#3b82f6; --bg:#f8fafc; --card:#ffffff; --txt:#0f172a; --sec:#64748b;
  --red:#ef4444; --green:#10b981; --warn:#f59e0b; --brd:#e2e8f0;
  --sd:0 4px 6px -1px rgb(0 0 0 / 0.1), 0 2px 4px -2px rgb(0 0 0 / 0.1);
}
@media(prefers-color-scheme:dark){
  :root{--p:#60a5fa; --bg:#0f172a; --card:#1e293b; --txt:#f1f5f9; --sec:#94a3b8; --brd:#334155; --sd:none;}
}
*{box-sizing:border-box;outline:none;-webkit-tap-highlight-color:transparent;}
body{font-family:-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;background:var(--bg);color:var(--txt);padding:20px;max-width:1100px;margin:0 auto;padding-bottom:100px;}
.card{background:var(--card);border-radius:16px;padding:20px;margin-bottom:20px;box-shadow:var(--sd);border:1px solid var(--brd);}
h1{margin:0 0 16px;font-size:1.4rem;display:flex;gap:12px;align-items:center;font-weight:800;letter-spacing:-0.5px;}
.badge{font-size:0.75rem;padding:4px 10px;border-radius:20px;background:var(--brd);color:var(--sec);font-weight:600;}
.badge.kv{background:#dcfce7;color:#15803d;} 
.badge.s5{background:#e0f2fe;color:#0369a1;display:none;} 
.badge.s5.on{display:inline-flex;}
.btn{padding:8px 16px;border:none;border-radius:8px;cursor:pointer;color:#fff;font-weight:600;font-size:0.9rem;display:inline-flex;align-items:center;gap:6px;transition:0.2s;}
.btn:hover:not(:disabled){filter:brightness(1.08);transform:translateY(-1px);}
.btn:disabled{opacity:0.5;cursor:not-allowed;}
.p{background:var(--p);} .r{background:var(--red);} .g{background:var(--green);} .w{background:var(--warn);} .s{background:var(--sec);}
.o{background:transparent;border:1px solid var(--brd);color:var(--txt);}
textarea{width:100%;height:100px;padding:12px;border:1px solid var(--brd);border-radius:10px;background:var(--bg);color:var(--txt);margin-bottom:12px;font-family:monospace;}
input[type=text],input[type=password],input[type=number]{width:100%;padding:10px;border:1px solid var(--brd);border-radius:8px;background:var(--bg);color:var(--txt);margin-bottom:12px;}
.stats-bar{display:flex;gap:15px;flex-wrap:wrap;padding:12px;background:var(--bg);border-radius:10px;border:1px solid var(--brd);margin-bottom:16px;}
.stat-item{display:flex;flex-direction:column;}
.stat-lbl{font-size:0.75rem;color:var(--sec);}
.stat-val{font-size:1.1rem;font-weight:800;color:var(--txt);}
.tabs{display:flex;gap:6px;margin-bottom:16px;overflow-x:auto;padding-bottom:2px;}
.tab{padding:6px 14px;border-radius:20px;border:1px solid var(--brd);background:var(--card);color:var(--sec);cursor:pointer;font-size:0.85rem;font-weight:600;white-space:nowrap;transition:0.2s;}
.tab.active{background:var(--p);color:#fff;border-color:var(--p);}
.flag-img{width:20px;height:15px;object-fit:cover;border-radius:2px;display:inline-block;vertical-align:text-bottom;margin-right:4px;}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:14px;}
.item{background:var(--card);border:1px solid var(--brd);border-radius:12px;padding:14px;position:relative;transition:all 0.2s;display:flex;flex-direction:column;gap:8px;}
.item.best{background:linear-gradient(145deg, var(--card), #f0fdf4);} 
@media(prefers-color-scheme:dark){.item.best{background:linear-gradient(145deg, var(--card), #064e3b);}}
@keyframes pulse{0%{box-shadow:0 0 0 0 rgba(245,158,11,0.4);} 70%{box-shadow:0 0 0 8px rgba(245,158,11,0);} 100%{box-shadow:0 0 0 0 rgba(245,158,11,0);}}
.testing-now{border-color:var(--warn) !important; animation:pulse 1.5s infinite;}
.tag{padding:3px 8px;border-radius:6px;font-size:0.8rem;font-weight:600;display:flex;align-items:center;gap:4px;}
.t-lat{color:#fff;} .t-lat.ok{background:var(--green);} .t-lat.mid{background:var(--warn);} .t-lat.bad{background:var(--red);}
.t-cnt{background:var(--bg);border:1px solid var(--brd);color:var(--txt);}
.t-spd{background:rgba(59, 130, 246, 0.1);color:var(--p);border:1px solid rgba(59, 130, 246, 0.2);}
.bar-box{width:100%;background:var(--brd);height:8px;border-radius:4px;margin-top:12px;overflow:hidden;display:none;}
.bar-fill{height:100%; width:0; transition:width 0.2s; background:var(--p);}
.modal{position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(0,0,0,0.5);z-index:99;display:none;justify-content:center;align-items:center;backdrop-filter:blur(3px);}
.modal.show{display:flex;}
.m-box{background:var(--card);width:90%;max-width:600px;border-radius:16px;padding:24px;max-height:85vh;overflow-y:auto;}
.toast{position:fixed;top:30px;left:50%;transform:translateX(-50%);background:rgba(0,0,0,0.85);color:#fff;padding:8px 16px;border-radius:20px;z-index:100;}
.form-grp{margin-bottom:10px;}
.form-lbl{font-size:0.85rem;margin-bottom:4px;color:var(--sec);display:block;}

/* Socks5 列表样式 */
.s5-list { display: flex; flex-direction: column; gap: 8px; margin-top: 15px; }
.s5-item { border: 1px solid var(--brd); border-radius: 8px; padding: 10px; display: flex; justify-content: space-between; align-items: center; background: var(--bg); font-size: 0.85rem; transition:0.2s;}
.s5-item.active { border-color: var(--green); background: rgba(16, 185, 129, 0.05); }
.s5-info { display: flex; flex-direction: column; gap: 2px; flex:1; overflow:hidden;}
.s5-host { font-family: monospace; font-weight: bold; }
.s5-tag { font-size: 0.75rem; color: var(--sec); }
.s5-actions { display: flex; gap: 6px; margin-left:10px; }
.btn-sm { padding: 4px 8px; font-size: 0.75rem; border-radius: 4px; }
.s5-tools { display:flex; gap:8px; margin-bottom:10px; align-items:center; flex-wrap:wrap;}
.spin { animation: spin 1s linear infinite; display:inline-block; }
@keyframes spin { 100% { transform: rotate(360deg); } }
</style>
</head>
<body>
<div id="tBox"></div>
<div class="card">
  <h1>
    🚀 节点管理中心 
    <span id="kvStatus" class="badge">Checking...</span>
    <span id="s5Status" class="badge s5">SOCKS5 启用</span>
  </h1>
  <textarea id="inp" placeholder="粘贴节点 IP:Port..."></textarea>
  <div style="display:flex;gap:10px;flex-wrap:wrap;">
    <button class="btn p" id="addBtn" onclick="addNodes()">➕ 添加节点</button>
    <button class="btn o" onclick="openSocks()">⚙️ SOCKS5 设置 (落地)</button>
    <button class="btn s" onclick="openExp()">💾 导出</button>
    <button class="btn o" style="color:var(--red)" onclick="openReset()">⚠️ 清空</button>
  </div>
</div>

<div class="card">
  <div class="stats-bar">
    <div class="stat-item"><span class="stat-lbl">总节点</span><span class="stat-val" id="stTotal">-</span></div>
    <div class="stat-item"><span class="stat-lbl">有效</span><span class="stat-val" style="color:var(--green)" id="stOk">-</span></div>
    <div class="stat-item"><span class="stat-lbl">家宽</span><span class="stat-val" style="color:var(--p)" id="stHome">-</span></div>
    <div class="stat-item"><span class="stat-lbl">平均延迟</span><span class="stat-val" id="stAvg">-</span></div>
  </div>

  <input class="sch" style="width:100%;padding:10px;border:1px solid var(--brd);border-radius:10px;margin-bottom:15px;background:var(--bg);color:var(--txt);" id="sch" placeholder="🔍 搜索 IP / 国家 / ISP" oninput="onSearch()">

  <div class="tabs">
    <div class="tab active" onclick="setFilter('all', this)">全部</div>
    <div class="tab" onclick="setFilter('home', this)">🏠 家宽</div>
    <div class="tab" onclick="setFilter('center', this)">🏢 机房</div>
    <div class="tab" onclick="setFilter('fail', this)">❌ 失败</div>
  </div>

  <div style="display:flex;gap:10px;margin-bottom:15px;align-items:center;">
    <button class="btn g" id="tBtn" onclick="runTest()">⚡ 全量测速 (含下载)</button>
    <button class="btn r" onclick="cleanBad()">🧹 删无效</button>
    <button class="btn o" style="margin-left:auto" onclick="init()">🔄 刷新</button>
  </div>
  
  <div class="bar-box" id="pBar"><div class="bar-fill" id="pFill"></div></div>
  <div class="grid" id="grid"></div>
  <div class="pager" id="pager" style="display:none;justify-content:center;gap:10px;margin-top:20px;">
    <button class="btn o" id="btnPrev" onclick="chPage(-1)">◀</button>
    <span id="pgTxt" style="line-height:36px;font-family:monospace;font-weight:bold;"></span>
    <button class="btn o" id="btnNext" onclick="chPage(1)">▶</button>
  </div>
</div>

<div id="modal" class="modal"><div class="m-box" id="mContent"></div></div>

<!-- SOCKS 设置弹窗模板 -->
<div id="tplSocks" style="display:none">
  <h3>配置 SOCKS5 出口 (Landing IP)</h3>

  <!-- 编辑模式视图 -->
  <div id="s5EditBox" style="display:none; background:var(--bg); border:1px solid var(--p); padding:15px; border-radius:8px; margin-bottom:15px;">
      <h4 style="margin-top:0; color:var(--p);">✎ 编辑节点信息</h4>
      <div style="display:grid; grid-template-columns: 2fr 1fr; gap:10px; margin-bottom:10px;">
         <div><label class="form-lbl">Host</label><input type="text" id="edHost" placeholder="Host"></div>
         <div><label class="form-lbl">Port</label><input type="number" id="edPort" placeholder="Port"></div>
      </div>
      <div style="display:grid; grid-template-columns: 1fr 1fr; gap:10px; margin-bottom:10px;">
         <div><label class="form-lbl">User (选填)</label><input type="text" id="edUser" placeholder="User"></div>
         <div><label class="form-lbl">Pass (选填)</label><input type="text" id="edPass" placeholder="Pass"></div>
      </div>
      <div style="margin-bottom:15px;">
         <label class="form-lbl">备注 (Tag)</label>
         <input type="text" id="edTag" placeholder="例如：香港家宽 #1">
      </div>
      <div style="display:flex; justify-content:flex-end; gap:10px;">
         <button class="btn o" onclick="cancelSocksEdit()">取消</button>
         <button class="btn p" onclick="saveSocksEdit()">💾 保存修改</button>
      </div>
  </div>
  
  <!-- 主列表视图 -->
  <div id="s5MainView">
      <div style="display:flex;justify-content:space-between;align-items:center;background:var(--bg);padding:10px;border-radius:8px;border:1px solid var(--brd);margin-bottom:15px;">
        <div style="display:flex;flex-direction:column;">
           <span style="font-weight:bold;font-size:0.9rem;">全局开关</span>
           <span style="font-size:0.75rem;color:var(--sec);">启用后所有流量优先走代理</span>
        </div>
        <label style="position:relative;display:inline-block;width:40px;height:22px;">
          <input type="checkbox" id="s5En" style="opacity:0;width:0;height:0" onchange="toggleSocksEn()">
          <span style="position:absolute;cursor:pointer;top:0;left:0;right:0;bottom:0;background-color:#ccc;border-radius:34px;transition:.4s" id="s5Slider"></span>
        </label>
        <style>#s5En:checked + #s5Slider {background-color: var(--green);} #s5En:checked + #s5Slider:before {transform: translateX(18px);} #s5Slider:before {position: absolute; content: ""; height: 16px; width: 16px; left: 3px; bottom: 3px; background-color: white; transition: .4s; border-radius: 50%;}</style>
      </div>

      <div class="form-grp">
         <label class="form-lbl">当前生效配置</label>
         <div style="background:var(--p);color:#fff;padding:10px;border-radius:8px;font-family:monospace;font-size:0.9rem;display:flex;justify-content:space-between;align-items:center;">
            <span id="s5ActiveStr">未配置</span>
            <span id="s5ActiveTag" class="tag" style="background:rgba(255,255,255,0.2);color:#fff;font-weight:normal;display:none;"></span>
         </div>
      </div>

      <hr style="border:0;border-top:1px dashed var(--brd);margin:15px 0;">

      <details>
        <summary style="cursor:pointer;font-weight:600;margin-bottom:10px;color:var(--p);">📥 导入/添加新节点</summary>
        <textarea id="s5Import" style="height:80px;font-size:0.8rem;" placeholder="支持格式：
socks5://user:pass@1.1.1.1:1080#备注
1.1.1.1:1080
1.1.1.1:1080:user:pass
user:pass@1.1.1.1:1080"></textarea>
        <button class="btn o btn-sm" onclick="importSocksNodes()">解析并添加到列表</button>
      </details>

      <div style="margin-top:15px;">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
            <label class="form-lbl" style="margin:0">可用节点列表 (<span id="s5Count">0</span>)</label>
            <div class="s5-tools">
                 <button class="btn g btn-sm" id="btnTestAll" onclick="testAllSocks()">⚡ 测速</button>
                 <button class="btn o btn-sm" onclick="sortSocks()">🔃 排序</button>
                 <button class="btn r btn-sm" onclick="cleanInvalidSocks()">🧹 删无效</button>
                 <button class="btn s btn-sm" onclick="exportSocksNodes()">📤 导出</button>
            </div>
        </div>
        
        <div style="max-height:300px;overflow-y:auto;border:1px solid var(--brd);border-radius:8px;padding:5px;background:var(--bg);">
           <div class="s5-list" id="s5ListArea">
               <!-- JS 渲染列表 -->
           </div>
        </div>
        <div style="text-align:right;margin-top:5px;"><button class="btn s btn-sm" style="padding:2px 6px;font-size:0.7rem;" onclick="clearSocksList()">清空列表</button></div>
      </div>
  </div>

  <div style="margin-top:20px;display:flex;gap:10px;justify-content:flex-end;border-top:1px solid var(--brd);padding-top:15px;">
    <button class="btn s" onclick="closeModal()">关闭</button>
  </div>
</div>

<script>
const T='${TOKEN}', API='/api', CN_MAP = {
    'CN':'中国','HK':'香港','MO':'澳门','TW':'台湾','JP':'日本','KR':'韩国','SG':'新加坡','US':'美国','GB':'英国','FR':'法国','DE':'德国','NL':'荷兰','RU':'俄罗斯','AU':'澳大利亚','CA':'加拿大'
};

let allNodes=[], viewNodes=[], curFilter='all', curPage=1, pageSize=24;
// SOCKS5 相关全局变量
let socksData = { enabled: false, host: '', port: 0, user: '', pass: '', tag: '', list: [] };
let editingSocksIdx = -1; // 当前正在编辑的索引

async function init(){
  const res = await fetch(\`\${API}/list?token=\${T}&t=\${Date.now()}\`).then(r=>r.json());
  const b = document.getElementById('kvStatus');
  b.className = res.source==='kv'?'badge kv':'badge err';
  b.innerText = res.source==='kv'?'KV 正常':(res.source==='system'?'无 KV':'KV 为空');
  
  // 更新 SOCKS 状态指示器
  const s = document.getElementById('s5Status');
  if(res.socksStatus === 'on') s.classList.add('on'); else s.classList.remove('on');
  
  allNodes = res.nodes || [];
  applyFilter();
}

function onSearch() { curPage = 1; applyFilter(); }

function applyFilter(){
  const k = document.getElementById('sch').value.toLowerCase();
  viewNodes = allNodes.filter(n=>{
    const sStr = (n.ip+(n.info?.isp||'')+(n.info?.country||'')).toLowerCase();
    if(k && !sStr.includes(k)) return false;
    if(curFilter==='home') return n.info?.type==='home' && n.lat>0;
    if(curFilter==='center') return n.info?.type==='center' && n.lat>0;
    if(curFilter==='fail') return n.lat<0;
    return true;
  });
  viewNodes.sort((a,b)=> (b.lat>0?1:0)-(a.lat>0?1:0) || (a.info?.type==='home'?0:1)-(b.info?.type==='home'?0:1) || a.lat-b.lat);
  updateStats(); render();
}

function updateStats(){
  const v = allNodes.filter(n=>n.lat>0);
  document.getElementById('stTotal').innerText=allNodes.length;
  document.getElementById('stOk').innerText=v.length;
  document.getElementById('stHome').innerText=v.filter(n=>n.info?.type==='home').length;
  document.getElementById('stAvg').innerText=v.length?Math.round(v.reduce((a,b)=>a+b.lat,0)/v.length)+'ms':'-';
}

function render(){
  const g = document.getElementById('grid'), p = document.getElementById('pager');
  const totalPg = Math.ceil(viewNodes.length/pageSize) || 1;
  if(curPage > totalPg) curPage = totalPg; if(curPage < 1) curPage = 1;

  const list = viewNodes.slice((curPage-1)*pageSize, curPage*pageSize);
  p.style.display = viewNodes.length>pageSize?'flex':'none';
  document.getElementById('pgTxt').innerText = \`\${curPage} / \${totalPg}\`;
  document.getElementById('btnPrev').disabled = curPage === 1;
  document.getElementById('btnNext').disabled = curPage === totalPg;

  g.innerHTML = list.map(n=>{
    const id = n.ip.replace(/[^a-z0-9]/gi,'');
    let tags = '';
    if(n.lat>0){
      const c = n.lat>300?'bad':(n.lat>150?'mid':'ok');
      tags += \`<span class="tag t-lat \${c}">\${n.lat}ms</span>\`;
      if(n.info?.country) tags += \`<span class="tag t-cnt"><img src="https://flagcdn.com/w20/\${n.info.country.toLowerCase()}.png" class="flag-img"> \${CN_MAP[n.info.country]||n.info.country}</span>\`;
      if(n.info?.type==='home') tags += \`<span class="tag" style="background:#eff6ff;color:#1d4ed8">🏠 家宽</span>\`;
      if(n.speed) tags += \`<span class="tag t-spd">🚀 \${n.speed}Mbps</span>\`;
    } else { tags = \`<span class="tag t-lat bad">无效</span>\`; }

    return \`<div class="item \${n.info?.type==='home'?'best':''}" id="c-\${id}">
      <div style="display:flex;justify-content:space-between;align-items:center;">
        <span style="font-family:monospace;font-weight:bold;cursor:pointer" onclick="copy('\${n.ip}')">\${n.ip}</span>
        <div style="display:flex;gap:5px;">
           <button class="o" style="border:none;cursor:pointer" onclick="testOne('\${n.ip}')">⚡</button>
           <button class="o" style="border:none;cursor:pointer;color:var(--red)" onclick="del('\${n.ip}')">×</button>
        </div>
      </div>
      <div style="display:flex;gap:6px;flex-wrap:wrap;">\${tags}</div>
      <div style="font-size:0.75rem;color:var(--sec);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">🏢 \${n.info?.isp||'未知运营商'}</div>
    </div>\`;
  }).join('');
}

async function runTest(){
  const btn = document.getElementById('tBtn'), bar = document.getElementById('pBar'), fill = document.getElementById('pFill');
  btn.disabled = true; bar.style.display='block'; fill.style.width='0%';
  const q = [...allNodes]; let done = 0;
  const worker = async () => {
    while(q.length){
      const n = q.shift(), id = n.ip.replace(/[^a-z0-9]/gi,''), card = document.getElementById('c-'+id);
      if(card) card.classList.add('testing-now');
      try {
        const r1 = await fetch(\`\${API}/test-single?token=\${T}&ip=\${n.ip}\`).then(r=>r.json());
        const idx = allNodes.findIndex(x=>x.ip===n.ip);
        if(r1.success){
          const r2 = await fetch(\`\${API}/test-speed?token=\${T}&ip=\${n.ip}\`).then(r=>r.json());
          if(r2.success && r2.speed > 0){
            allNodes[idx] = {...allNodes[idx], lat:r1.latency, speed:r2.speed, info:{country:r1.country, isp:r1.isp, type:r1.type}};
          } else { allNodes[idx].lat = -1; allNodes[idx].speed = 0; }
        } else { allNodes[idx].lat = -1; }
      } catch(e){}
      if(card) card.classList.remove('testing-now');
      done++; fill.style.width = (done/allNodes.length*100)+'%';
      if(done%2===0) render();
    }
  };
  await Promise.all([worker(), worker(), worker()]);
  await sync(); btn.disabled = false; bar.style.display='none'; applyFilter(); toast('测速完成');
}

async function testOne(ip){
  const id = ip.replace(/[^a-z0-9]/gi,''), card = document.getElementById('c-'+id);
  if(card) card.classList.add('testing-now');
  try {
    const r1 = await fetch(\`\${API}/test-single?token=\${T}&ip=\${ip}\`).then(r=>r.json());
    if(r1.success){
      const r2 = await fetch(\`\${API}/test-speed?token=\${T}&ip=\${ip}\`).then(r=>r.json());
      const idx = allNodes.findIndex(x=>x.ip===ip);
      if(r2.success && r2.speed > 0){
        allNodes[idx] = {...allNodes[idx], lat:r1.latency, speed:r2.speed, info:{country:r1.country, isp:r1.isp, type:r1.type}};
      } else { allNodes[idx].lat = -1; }
      sync(); applyFilter();
    }
  } catch(e){}
  if(card) card.classList.remove('testing-now');
}

async function addNodes(){
  const ips = document.getElementById('inp').value.split(/[\\n\\s,]+/).filter(x=>x.includes('.'));
  if(!ips.length) return;
  await fetch(\`\${API}/batch-add?token=\${T}\`,{method:'POST',body:JSON.stringify({ips})});
  document.getElementById('inp').value=''; init();
}

async function del(ip){
  allNodes = allNodes.filter(n=>n.ip!==ip); applyFilter();
  await fetch(\`\${API}/del?token=\${T}\`,{method:'POST',body:JSON.stringify({ip})});
}

function cleanBad(){
  const bads = allNodes.filter(n=>n.lat<=0).map(n=>n.ip);
  if(confirm(\`删除 \${bads.length} 个无效节点?\`)){
    fetch(\`\${API}/batch-del?token=\${T}\`,{method:'POST',body:JSON.stringify({ips:bads})}).then(init);
  }
}

function setFilter(f,el){ curFilter=f; document.querySelectorAll('.tab').forEach(t=>t.classList.remove('active')); el.classList.add('active'); curPage=1; applyFilter(); }
function chPage(d){
  const totalPg = Math.ceil(viewNodes.length/pageSize) || 1;
  let next = curPage + d;
  if(next >= 1 && next <= totalPg) { curPage = next; render(); window.scrollTo({top: 400, behavior: 'smooth'}); }
}
function sync(){ fetch(\`\${API}/update-all?token=\${T}\`,{method:'POST',body:JSON.stringify({nodes:allNodes})}); }
function copy(t){ navigator.clipboard.writeText(t); toast('已复制'); }
function toast(m){ const d=document.createElement('div');d.className='toast';d.innerText=m;document.body.appendChild(d);setTimeout(()=>d.remove(),2000); }

function openExp(){
  const data = allNodes.filter(n=>n.lat>0).map(n=>n.ip).join('\\n');
  showModal('导出节点', \`
    <div style="margin-bottom:10px;font-size:0.85rem;color:var(--sec)">仅导出当前有效（延迟 > 0）的节点</div>
    <textarea id="expArea" style="width:100%;height:200px;font-size:0.8rem;background:var(--bg)">\${data}</textarea>
    <div style="display:flex;gap:10px;justify-content:flex-end;margin-top:10px;">
      <button class="btn g" onclick="copy(document.getElementById('expArea').value)">📋 一键复制全部</button>
      <button class="btn s" onclick="closeModal()">关闭</button>
    </div>
  \`, true);
}
function openReset(){ if(confirm('确定清空数据?')) fetch(\`\${API}/reset?token=\${T}\`,{method:'POST'}).then(init); }

function closeModal(){ document.getElementById('modal').classList.remove('show'); }
function showModal(t, b, isCustomFooter = false){
  const m=document.getElementById('modal');
  let footer = isCustomFooter ? '' : '<br><button class="btn s" onclick="closeModal()">关闭</button>';
  document.getElementById('mContent').innerHTML=\`<h3>\${t}</h3>\${b}\${footer}\`;
  m.classList.add('show');
}

// ==========================================
// SOCKS5 管理相关逻辑 (核心修改区域)
// ==========================================
async function openSocks(){
  const m = document.getElementById('modal');
  m.classList.add('show');
  document.getElementById('mContent').innerHTML = document.getElementById('tplSocks').innerHTML;
  
  try {
    const res = await fetch(\`\${API}/socks-get?token=\${T}\`).then(r=>r.json());
    socksData = { list: [], ...res }; 
    renderSocksUI();
  } catch(e){ toast('读取 SOCKS 配置失败'); }
}

function renderSocksUI() {
  document.getElementById('s5En').checked = !!socksData.enabled;
  
  const activeStrEl = document.getElementById('s5ActiveStr');
  const activeTagEl = document.getElementById('s5ActiveTag');
  if(socksData.host) {
     activeStrEl.innerText = \`\${socksData.host}:\${socksData.port}\`;
     if(socksData.tag) { activeTagEl.style.display='inline-flex'; activeTagEl.innerText = socksData.tag; }
     else { activeTagEl.style.display='none'; }
  } else {
     activeStrEl.innerText = '未配置';
     activeTagEl.style.display='none';
  }

  const listArea = document.getElementById('s5ListArea');
  document.getElementById('s5Count').innerText = socksData.list ? socksData.list.length : 0;
  
  if(!socksData.list || socksData.list.length === 0) {
      listArea.innerHTML = '<div style="text-align:center;color:var(--sec);padding:20px;">暂无保存的 SOCKS5 节点</div>';
      return;
  }

  listArea.innerHTML = socksData.list.map((item, idx) => {
     const isActive = (item.host === socksData.host && parseInt(item.port) === parseInt(socksData.port));
     const latColor = (item.lat > 0) ? 'color:var(--green)' : (item.lat === -1 ? 'color:var(--red)' : '');
     const latText = (item.lat > 0) ? \`\${item.lat}ms\` : (item.lat === -1 ? 'Timeout' : '');

     return \`<div class="s5-item \${isActive?'active':''}">
        <div class="s5-info">
            <div class="s5-host">\${item.host}:\${item.port}</div>
            <div class="s5-tag">
               \${item.tag || '无备注'} 
               \${item.user ? '<span style="border:1px solid var(--brd);padding:0 2px;border-radius:3px;">Auth</span>' : ''}
               <span style="font-weight:bold;margin-left:5px;\${latColor}" id="s5lat-\${idx}">\${latText}</span>
            </div>
        </div>
        <div class="s5-actions">
            <button class="btn o btn-sm" onclick="testSocksItem(\${idx})">测速</button>
            <button class="btn o btn-sm" onclick="editSocksItem(\${idx})">✎</button>
            <button class="btn p btn-sm" \${isActive?'disabled':''} onclick="applySocksItem(\${idx})">\${isActive?'当前':'应用'}</button>
            <button class="btn r btn-sm" onclick="delSocksItem(\${idx})">×</button>
        </div>
     </div>\`;
  }).join('');
}

// ---------------------------------
// SOCKS5 编辑/导入/导出/测速逻辑
// ---------------------------------

function editSocksItem(idx) {
    editingSocksIdx = idx;
    const item = socksData.list[idx];
    document.getElementById('edHost').value = item.host;
    document.getElementById('edPort').value = item.port;
    document.getElementById('edUser').value = item.user;
    document.getElementById('edPass').value = item.pass;
    document.getElementById('edTag').value = item.tag || '';

    // 切换到编辑视图
    document.getElementById('s5EditBox').style.display = 'block';
    document.getElementById('s5MainView').style.display = 'none';
}

function cancelSocksEdit() {
    editingSocksIdx = -1;
    document.getElementById('s5EditBox').style.display = 'none';
    document.getElementById('s5MainView').style.display = 'block';
}

function saveSocksEdit() {
    const host = document.getElementById('edHost').value;
    const port = document.getElementById('edPort').value;
    if(!host || !port) return toast('Host 和 Port 不能为空');

    socksData.list[editingSocksIdx] = {
        ...socksData.list[editingSocksIdx],
        host,
        port: parseInt(port),
        user: document.getElementById('edUser').value,
        pass: document.getElementById('edPass').value,
        tag: document.getElementById('edTag').value,
        lat: 0 // 修改后重置测速状态
    };
    saveSocksData(false);
    cancelSocksEdit();
    renderSocksUI();
    toast('节点已更新');
}

function parseSocksImport(text) {
    const lines = text.split(/[\\n;]+/).map(l => l.trim()).filter(l => l);
    const results = [];
    for (let line of lines) {
        let tag = '';
        if (line.includes('#')) {
            const parts = line.split('#');
            line = parts[0].trim();
            tag = parts[1].trim();
        }
        let host, port, user = '', pass = '';
        if (line.startsWith('socks5://')) {
            const content = line.substring(9);
            if (content.includes('@')) {
                const [auth, addr] = content.split('@');
                const [u, p] = auth.split(':');
                user = u; pass = p;
                const [h, po] = addr.split(':');
                host = h; port = po;
            } else {
                const [h, po] = content.split(':');
                host = h; port = po;
            }
        }
        else if (line.includes('@')) {
             const [auth, addr] = line.split('@');
             const [u, p] = auth.split(':');
             user = u; pass = p;
             const [h, po] = addr.split(':');
             host = h; port = po;
        }
        else if (line.split(':').length === 4) {
            const parts = line.split(':');
            host = parts[0]; port = parts[1]; user = parts[2]; pass = parts[3];
        }
        else if (line.split(':').length === 2) {
             const parts = line.split(':');
             host = parts[0]; port = parts[1];
        }
        if (host && port) {
            results.push({ host, port: parseInt(port), user: user || '', pass: pass || '', tag: tag || host, lat: 0 });
        }
    }
    return results;
}

function importSocksNodes() {
    const txt = document.getElementById('s5Import').value;
    const news = parseSocksImport(txt);
    if(news.length === 0) return toast('未识别到有效节点');
    if(!socksData.list) socksData.list = [];
    const exists = new Set(socksData.list.map(i => i.host + ':' + i.port));
    let count = 0;
    news.forEach(n => {
        if(!exists.has(n.host + ':' + n.port)) {
            socksData.list.push(n);
            count++;
        }
    });
    document.getElementById('s5Import').value = '';
    saveSocksData(false);
    renderSocksUI();
    toast(\`成功导入 \${count} 个节点\`);
}

function exportSocksNodes() {
    if(!socksData.list || !socksData.list.length) return toast('列表为空');
    const text = socksData.list.map(n => {
        let auth = (n.user && n.pass) ? \`\${n.user}:\${n.pass}@\` : '';
        let tag = n.tag ? \`#\${n.tag}\` : '';
        return \`socks5://\${auth}\${n.host}:\${n.port}\${tag}\`;
    }).join('\\n');
    
    showModal('导出 SOCKS5 节点', \`
        <textarea id="s5ExpArea" style="width:100%;height:300px;font-size:0.8rem;background:var(--bg);font-family:monospace;">\${text}</textarea>
        <div style="display:flex;gap:10px;justify-content:flex-end;margin-top:10px;">
            <button class="btn g" onclick="copy(document.getElementById('s5ExpArea').value)">📋 复制</button>
            <button class="btn s" onclick="closeModal()">关闭</button>
        </div>
    \`, true);
}

// 批量测速
async function testAllSocks() {
    if(!socksData.list || !socksData.list.length) return;
    const btn = document.getElementById('btnTestAll');
    btn.disabled = true; btn.innerText = '测速中...';
    
    const pool = [...socksData.list.map((item, idx) => ({item, idx}))];
    const worker = async () => {
        while(pool.length) {
            const {item, idx} = pool.shift();
            const span = document.getElementById('s5lat-'+idx);
            if(span) { span.innerText = '...'; span.className = 'spin'; }
            
            try {
                const r = await fetch(\`\${API}/socks-test?token=\${T}\`, {
                    method: 'POST', body: JSON.stringify(item)
                }).then(res => res.json());
                
                socksData.list[idx].lat = r.success ? r.latency : -1;
                if(span) {
                    span.className = '';
                    if(r.success) {
                        span.innerText = r.latency + 'ms';
                        span.style.color = 'var(--green)';
                    } else {
                        span.innerText = 'Fail';
                        span.style.color = 'var(--red)';
                    }
                }
            } catch(e) {}
        }
    };
    
    await Promise.all([worker(), worker(), worker()]);
    btn.disabled = false; btn.innerText = '⚡ 测速';
    saveSocksData(false);
    toast('全量测速完成');
}

function sortSocks() {
    if(!socksData.list || !socksData.list.length) return;
    socksData.list.sort((a, b) => {
        const getW = (l) => (l > 0 ? l : (l === -1 ? 999999 : 99999)); 
        return getW(a.lat) - getW(b.lat);
    });
    renderSocksUI();
    saveSocksData(false);
    toast('已按延迟排序');
}

function cleanInvalidSocks() {
    if(!socksData.list) return;
    const before = socksData.list.length;
    socksData.list = socksData.list.filter(n => n.lat !== -1);
    const after = socksData.list.length;
    if(before === after) return toast('没有无效节点');
    
    saveSocksData(false);
    renderSocksUI();
    toast(\`已清理 \${before - after} 个无效节点\`);
}

async function testSocksItem(idx) {
    const item = socksData.list[idx];
    const span = document.getElementById('s5lat-'+idx);
    span.innerText = '...'; span.className = 'spin'; span.style.color = 'var(--sec)';
    
    try {
        const r = await fetch(\`\${API}/socks-test?token=\${T}\`, {
            method: 'POST', body: JSON.stringify(item)
        }).then(res => res.json());
        
        span.className = '';
        if(r.success) {
            socksData.list[idx].lat = r.latency;
            span.innerText = r.latency + 'ms';
            span.style.color = 'var(--green)';
        } else {
            socksData.list[idx].lat = -1;
            span.innerText = 'Fail';
            span.style.color = 'var(--red)';
        }
        saveSocksData(false);
    } catch(e) {
        span.className = ''; span.innerText = 'Err';
    }
}

function applySocksItem(idx) {
    const item = socksData.list[idx];
    socksData.host = item.host;
    socksData.port = item.port;
    socksData.user = item.user;
    socksData.pass = item.pass;
    socksData.tag = item.tag;
    socksData.enabled = true;
    saveSocksData(true);
}

function delSocksItem(idx) {
    if(!confirm('确定删除此 SOCKS5 节点?')) return;
    socksData.list.splice(idx, 1);
    saveSocksData(false);
    renderSocksUI();
}

function clearSocksList() {
    if(!confirm('确定清空列表?')) return;
    socksData.list = [];
    saveSocksData(false);
    renderSocksUI();
}

function toggleSocksEn() {
    socksData.enabled = document.getElementById('s5En').checked;
    saveSocksData(true);
}

async function saveSocksData(refreshInit = false) {
    await fetch(\`\${API}/socks-set?token=\${T}\`, {
        method: 'POST',
        body: JSON.stringify(socksData)
    });
    if(refreshInit) {
        init(); 
        renderSocksUI();
        toast('配置已应用');
    }
}

init();
</script>
</body>
</html>
  `;
  return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8' } });
}

// ######################################################################
// 工具函数
// ######################################################################
function Utils_ParseTarget(d) {
  try {
    const c = d.replace(/^(CONNECT|conn)[\s:]+/i, '').trim();
    const a = c.split(':');
    return { host: a[0], port: parseInt(a[1]) || 443 };
  } catch (e) { return null; }
}
function Utils_ParseAddr(s) {
  if(!s) return {host:null, port:443};
  const i = s.lastIndexOf(':');
  return i === -1 ? { host: s, port: 443 } : { host: s.substring(0, i), port: parseInt(s.substring(i + 1)) };
}
