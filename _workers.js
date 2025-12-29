import { connect } from 'cloudflare:sockets';

// ==========================================
// 默认兜底列表 (当 KV 为空或不可用时使用)
const FIXED_FALLBACK_IPS = [
  'tw.881288.xyz:443', '47.242.191.41:2056', '220.128.110.108:43',
  '115.94.122.118:50001', 'as.ezawa.dpdns.org:443', '360tw1.ihom.eu.org:443',
  '360tw2.ihom.eu.org:443', 'all.ai9527.top:443', 'yxip.now.cc:443'
];

const TOKEN = '1'; 

// 连续失败阈值 (超过此次数会被 Cron 任务删除)
const MAX_FAILURES = 5;

// 优选延迟阈值 (ms)
const BEST_LATENCY_LIMIT = 100;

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
        return Admin_Handler(request, env, isKvBound);
      }
      return new Response('Worker is running', { status: 200 });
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
// 区域 A: 代理核心 (含自动重试机制)
// ######################################################################
async function Proxy_Handler(request, env, ctx) {
  const protocolHeader = request.headers.get('Sec-WebSocket-Protocol');
  if (TOKEN && protocolHeader !== TOKEN) return new Response('Unauthorized', { status: 401 });
  const webSocketPair = new WebSocketPair();
  const [client, server] = Object.values(webSocketPair);
  server.accept();
  ctx.waitUntil(Proxy_HandleSession(server, env));
  return new Response(null, { status: 101, webSocket: client, headers: protocolHeader ? { 'Sec-WebSocket-Protocol': protocolHeader } : {} });
}

async function Proxy_HandleSession(webSocket, env) {
  let remoteSocket = null; let writer = null; let reader = null; let isConnected = false;
  const close = () => { isConnected = false; try { webSocket.close(); if(remoteSocket) remoteSocket.close(); if(writer) writer.releaseLock(); if(reader) reader.releaseLock(); } catch {} };
  webSocket.addEventListener('message', async (event) => {
    try {
      const data = event.data;
      if (data instanceof ArrayBuffer) { if (isConnected && writer) writer.write(new Uint8Array(data)).catch(close); return; }
      if (!isConnected && typeof data === 'string' && (data.includes('CONNECT') || data.includes('conn'))) {
        const parts = Utils_ParseTarget(data);
        if (!parts) { webSocket.send('ERROR: Invalid target'); return close(); }
        remoteSocket = await Proxy_RaceConnect(parts.host, parts.port, env);
        if (!remoteSocket) { webSocket.send('ERROR: Connection failed'); return close(); }
        isConnected = true; writer = remoteSocket.writable.getWriter(); reader = remoteSocket.readable.getReader();
        webSocket.send('CONNECTED');
        Proxy_Pump(reader, webSocket).catch(close);
      }
    } catch (err) { close(); }
  });
  webSocket.addEventListener('close', close); webSocket.addEventListener('error', close);
}

async function Proxy_RaceConnect(host, port, env) {
  const tasks = []; const options = { secureTransport: 'off', allowHalfOpen: false, noDelay: true };
  
  // 1. 直连 (优先级最高，竞速模式)
  tasks.push(Utils_WrapPromise(connect({ hostname: host, port: port }, options)));
  
  // 2. 随机兜底 IP (最后的最后保障)
  const fixedIp = FIXED_FALLBACK_IPS[Math.floor(Math.random() * FIXED_FALLBACK_IPS.length)];
  tasks.push(Utils_WrapPromise(Proxy_ConnectTo(host, port, fixedIp, options)));
  
  // 3. KV 智能选路 (含重试机制)
  if (env && env.KV) tasks.push(Proxy_TryKvConnect(host, port, options, env));
  
  try { return await Promise.any(tasks); } catch (err) { return null; }
}

// === 核心修改：严格分级选路 ===
async function Proxy_TryKvConnect(host, port, options, env) {
  try { 
    const raw = await env.KV.get('FALLBACK_IPS', { type: 'json' }); 
    if (!raw || !raw.length) return new Promise(()=>{});

    // 过滤出所有有效节点
    const validNodes = raw.filter(n => typeof n !== 'string' && n.lat > 0);
    if (!validNodes.length) return new Promise(()=>{});

    // 选节点的内部函数 (支持排除已失败的IP)
    const pickNode = (excludeIp = null) => {
        const candidates = validNodes.filter(n => n.ip !== excludeIp);
        if (!candidates.length) return null;

        // 策略 1: 优先找 家宽 且 延迟 <= 100ms
        const tier1 = candidates.filter(n => n.info?.type === 'home' && n.lat <= BEST_LATENCY_LIMIT);
        if (tier1.length > 0) return tier1[Math.floor(Math.random() * tier1.length)];

        // 策略 2: 如果没有优质家宽，找 机房/未知 且 延迟 <= 100ms
        const tier2 = candidates.filter(n => n.info?.type !== 'home' && n.lat <= BEST_LATENCY_LIMIT);
        if (tier2.length > 0) return tier2[Math.floor(Math.random() * tier2.length)];
        
        // 策略 3: 上面都没有，随机选任意可用的
        return candidates[Math.floor(Math.random() * candidates.length)];
    };

    // --- 第一次尝试 ---
    const primaryNode = pickNode();
    if (!primaryNode) return new Promise(()=>{}); 

    try {
        return await Proxy_ConnectTo(host, port, primaryNode.ip, options);
    } catch (err) {
        // --- 失败后的重试 (Retry) ---
        // 选个新的（排除 primaryNode.ip），同样遵循 1->2->3 策略
        const secondaryNode = pickNode(primaryNode.ip);
        if (secondaryNode) {
            return await Proxy_ConnectTo(host, port, secondaryNode.ip, options);
        }
        throw err;
    }

  } catch(e) {} 
  return new Promise(()=>{}); 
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
// 区域 B: Cron Job (自动巡检)
// ######################################################################
async function Cron_Job(env) {
  const raw = await env.KV.get('FALLBACK_IPS', { type: 'json' });
  if (!raw || !raw.length) return;

  let nodes = raw.map(item => typeof item === 'string' ? { ip: item, lat: -1, fails: 0, info: {}, ts: 0 } : item);

  // 随机抽取 8 个节点进行后台巡检
  const candidates = nodes.sort(() => Math.random() - 0.5).slice(0, 8);
  
  await Promise.all(candidates.map(async (node) => {
    // 巡检时，如果已有 info，传入以避免重复查询 API
    const res = await Admin_SingleTest(node.ip, node.info);
    if (res.success) {
      node.lat = res.latency;
      node.fails = 0;
      node.ts = Date.now();
      // 如果 Geo 信息更新了 (比如之前是空的)，合并进去
      if(res.country) node.info = { country: res.country, isp: res.isp, type: res.type };
    } else {
      node.lat = -1;
      node.fails = (node.fails || 0) + 1;
    }
    const idx = nodes.findIndex(n => n.ip === node.ip);
    if(idx !== -1) nodes[idx] = node;
  }));

  const validNodes = nodes.filter(n => (n.fails || 0) < MAX_FAILURES);
  await env.KV.put('FALLBACK_IPS', JSON.stringify(validNodes));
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
  const url = new URL(request.url);
  const token = url.searchParams.get('token');
  if (token !== TOKEN) return new Response(JSON.stringify({ error: 'Unauthorized' }), { status: 401 });
  const headers = { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' };

  if (url.pathname === '/api/list') {
    if (!isKvBound) {
        const wrapped = FIXED_FALLBACK_IPS.map(ip => ({ ip, lat: -1, fails: 0, info: {}, ts: 0 }));
        return new Response(JSON.stringify({ source: 'system', nodes: wrapped }), { headers });
    }
    const kvData = await env.KV.get('FALLBACK_IPS', { type: 'json' });
    if (!kvData || !kvData.length) return new Response(JSON.stringify({ source: 'kv_empty', nodes: [] }), { headers });
    const normalized = kvData.map(item => typeof item === 'string' ? { ip: item, lat: -1, fails: 0, info: {}, ts: 0 } : item);
    return new Response(JSON.stringify({ source: 'kv', nodes: normalized }), { headers });
  }

  // === 修改：获取现有节点信息，用于避免重复 Geo 查询 ===
  let currentList = [];
  if (isKvBound) {
      currentList = (await env.KV.get('FALLBACK_IPS', { type: 'json' })) || [];
      currentList = currentList.map(item => typeof item === 'string' ? { ip: item, lat: -1, fails: 0, info: {}, ts: 0 } : item);
  }

  if (url.pathname === '/api/test-single') {
    const ip = url.searchParams.get('ip');
    if(!ip) return new Response(JSON.stringify({ status: 'fail' }), { headers });
    
    // 查找 KV 中是否已有该节点信息
    const existingNode = currentList.find(n => n.ip === ip);
    const cachedInfo = existingNode ? existingNode.info : null;

    const result = await Admin_DualTest(ip, cachedInfo);
    return new Response(JSON.stringify(result), { headers });
  }
  
  if (!isKvBound) return new Response(JSON.stringify({ error: 'KV_MISSING' }), { status: 500 });
  
  if (request.method === 'POST') {
    if (url.pathname === '/api/batch-add') {
      const body = await request.json();
      const newIps = body.ips || [];
      const existSet = new Set(currentList.map(n => n.ip));
      newIps.forEach(ip => {
          if (!existSet.has(ip)) currentList.push({ ip: ip, lat: -1, fails: 0, info: {}, ts: Date.now() });
      });
      await env.KV.put('FALLBACK_IPS', JSON.stringify(currentList));
      return new Response('OK', { headers });
    }
    if (url.pathname === '/api/del') {
      const body = await request.json();
      const newList = currentList.filter(n => n.ip !== body.ip);
      await env.KV.put('FALLBACK_IPS', JSON.stringify(newList));
      return new Response('OK', { headers });
    }
    if (url.pathname === '/api/batch-del') {
      const body = await request.json();
      const delSet = new Set(body.ips || []);
      const newList = currentList.filter(n => !delSet.has(n.ip));
      await env.KV.put('FALLBACK_IPS', JSON.stringify(newList));
      return new Response('OK', { headers });
    }
    if (url.pathname === '/api/update-all') {
      const body = await request.json();
      await env.KV.put('FALLBACK_IPS', JSON.stringify(body.nodes));
      return new Response('OK', { headers });
    }
    if (url.pathname === '/api/reset') {
      await env.KV.delete('FALLBACK_IPS');
      return new Response('OK', { headers });
    }
  }
  return new Response('404', { status: 404 });
}

async function Admin_DualTest(ipStr, cachedInfo = null) {
  const r1 = await Admin_SingleTest(ipStr, cachedInfo); 
  if (!r1.success) return r1; 
  
  // 第二次测试不需要重复查 Geo，直接传第一次查到的
  const infoForR2 = (r1.country) ? { country: r1.country, isp: r1.isp, type: r1.type } : cachedInfo;
  await new Promise(r => setTimeout(r, 100));
  const r2 = await Admin_SingleTest(ipStr, infoForR2); 
  
  const avg = Math.round((r1.latency + (r2.success ? r2.latency : r1.latency)) / 2);
  return { status: 'ok', success: true, latency: avg, is_cf: r1.is_cf, country: r1.country, isp: r1.isp, type: r1.type };
}

// === 核心修改：支持传入 cachedInfo 以跳过 fetch ===
async function Admin_SingleTest(ipStr, cachedInfo = null) {
  const { host, port } = Utils_ParseAddr(ipStr);
  let socket; const start = Date.now();
  try {
    socket = connect({ hostname: host, port: port || 443 }, { secureTransport: 'off', allowHalfOpen: false });
    await Promise.race([socket.opened, new Promise((_, r) => setTimeout(() => r(new Error('TIMEOUT')), 2500))]);
    const tcpTime = Date.now() - start;
    const writer = socket.writable.getWriter(); const reader = socket.readable.getReader();
    const reqStr = `HEAD / HTTP/1.1\r\nHost: www.cloudflare.com\r\nUser-Agent: CF-Worker-Test\r\nConnection: close\r\n\r\n`;
    await writer.write(new TextEncoder().encode(reqStr));
    const { value, done } = await Promise.race([reader.read(), new Promise((_, r) => setTimeout(() => r(new Error('READ_TIMEOUT')), 1500))]);
    writer.releaseLock(); reader.releaseLock(); socket.close();
    if (done || !value) throw new Error('EMPTY');
    const text = new TextDecoder().decode(value);
    const isCf = /Server:\s*cloudflare/i.test(text);

    let geo = { country: '', isp: '', type: 'unknown' };
    
    // 如果有缓存且信息完整，直接使用缓存
    if (cachedInfo && cachedInfo.country && cachedInfo.isp) {
        geo = { ...cachedInfo };
    } else {
        // 只有没有缓存时才去请求
        try {
            const geoRes = await fetch(`http://ip-api.com/json/${host}?fields=status,countryCode,isp,hosting`, { headers: { 'User-Agent': 'CF-Worker-Test' } });
            const geoData = await geoRes.json();
            if(geoData.status === 'success') {
            geo.country = geoData.countryCode;
            geo.isp = geoData.isp;
            geo.type = geoData.hosting ? 'center' : 'home';
            }
        } catch(e) {}
    }

    return { success: true, latency: tcpTime, is_cf: isCf, ...geo };
  } catch (e) {
    if(socket) try{socket.close()}catch{}
    return { success: false, msg: e.message, latency: -1 };
  }
}

// ######################################################################
// 区域 D: 面板 (2025 Optimized)
// ######################################################################
async function Admin_Panel(request, env, isKvBound) {
  const html = `
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>节点管理 Ultimate Pro Max</title>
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
body{font-family:-apple-system, "Microsoft YaHei", sans-serif;background:var(--bg);color:var(--txt);padding:20px;max-width:1100px;margin:0 auto;padding-bottom:100px;}
.card{background:var(--card);border-radius:16px;padding:20px;margin-bottom:20px;box-shadow:var(--sd);border:1px solid var(--brd);}
h1{margin:0 0 16px;font-size:1.4rem;display:flex;gap:12px;align-items:center;font-weight:800;letter-spacing:-0.5px;}
.badge{font-size:0.75rem;padding:4px 10px;border-radius:20px;background:var(--brd);color:var(--sec);font-weight:600;}
.badge.kv{background:#dcfce7;color:#15803d;} .badge.err{background:#fee2e2;color:#991b1b;}
.btn{padding:8px 16px;border:none;border-radius:8px;cursor:pointer;color:#fff;font-weight:600;font-size:0.9rem;display:inline-flex;align-items:center;gap:6px;transition:0.2s;user-select:none;}
.btn:hover{filter:brightness(1.08);transform:translateY(-1px);}
.btn:active{transform:translateY(1px);}
.btn:disabled{opacity:0.7;cursor:wait;transform:none;}
.p{background:var(--p);} .r{background:var(--red);} .g{background:var(--green);} .w{background:var(--warn);} .s{background:var(--sec);}
.o{background:transparent;border:1px solid var(--brd);color:var(--txt);} .o:hover{background:var(--bg);}
textarea{width:100%;height:100px;padding:12px;border:1px solid var(--brd);border-radius:10px;background:var(--bg);color:var(--txt);margin-bottom:12px;font-family:monospace;resize:vertical;}
.sch{width:100%;padding:10px 14px;border:1px solid var(--brd);border-radius:10px;background:var(--bg);color:var(--txt);font-size:0.95rem;}
.stats-bar{display:flex;gap:15px;flex-wrap:wrap;padding:12px;background:var(--bg);border-radius:10px;border:1px solid var(--brd);margin-bottom:16px;}
.stat-item{display:flex;flex-direction:column;}
.stat-lbl{font-size:0.75rem;color:var(--sec);}
.stat-val{font-size:1.1rem;font-weight:800;color:var(--txt);}
.tabs{display:flex;gap:6px;margin-bottom:16px;overflow-x:auto;padding-bottom:2px;}
.tab{padding:6px 14px;border-radius:20px;border:1px solid var(--brd);background:var(--card);color:var(--sec);cursor:pointer;font-size:0.85rem;font-weight:600;white-space:nowrap;user-select:none;}
.tab.active{background:var(--p);color:#fff;border-color:var(--p);}
.flag-img{width:20px;height:15px;object-fit:cover;border-radius:2px;display:inline-block;vertical-align:text-bottom;margin-right:4px;box-shadow:0 1px 2px rgba(0,0,0,0.1);}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:14px;}
.item{background:var(--card);border:1px solid var(--brd);border-radius:12px;padding:14px;position:relative;transition:all 0.2s;display:flex;flex-direction:column;gap:8px;}
.item:hover{border-color:var(--p);transform:translateY(-2px);box-shadow:var(--sd);}
.item.best{background:linear-gradient(145deg, var(--card), #f0fdf4);} 
@media(prefers-color-scheme:dark){.item.best{background:linear-gradient(145deg, var(--card), #064e3b);}}
.item.testing-now{border-color:var(--warn); box-shadow:0 0 0 2px rgba(245, 158, 11, 0.3);}
.row-1{display:flex;justify-content:space-between;align-items:center;}
.ip{font-family:monospace;font-weight:700;font-size:1.05rem;color:var(--txt);cursor:text;} 
.act-btns{display:flex;gap:4px;}
.ibtn{width:28px;height:28px;border-radius:6px;border:none;background:transparent;color:var(--sec);cursor:pointer;display:flex;align-items:center;justify-content:center;font-size:1.1rem;}
.ibtn:hover{background:var(--bg);color:var(--p);} .ibtn.del:hover{background:#fee2e2;color:var(--red);}
.row-2{display:flex;align-items:center;gap:6px;flex-wrap:wrap;min-height:24px;}
.tag{padding:3px 8px;border-radius:6px;font-size:0.8rem;font-weight:600;display:flex;align-items:center;gap:4px;}
.t-lat{color:#fff;} .t-lat.ok{background:var(--green);} .t-lat.mid{background:var(--warn);} .t-lat.bad{background:var(--red);}
.t-cnt{background:var(--bg);border:1px solid var(--brd);color:var(--txt);}
.t-type{background:#eff6ff;color:#1d4ed8;border:1px solid #dbeafe;}
@media(prefers-color-scheme:dark){.t-type{background:#1e3a8a;color:#bfdbfe;border:1px solid #172554;}}
.row-3{font-size:0.8rem;color:var(--sec);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;display:flex;align-items:center;gap:5px;}
.pager{display:flex;justify-content:center;align-items:center;gap:12px;margin-top:24px;}
.pg-btn{padding:6px 12px;border-radius:6px;border:1px solid var(--brd);background:var(--card);cursor:pointer;color:var(--txt);user-select:none;}
.pg-btn:disabled{opacity:0.4;cursor:default;}
.pg-info{font-size:0.9rem;color:var(--sec);}
.bar-box{width:100%;background:var(--brd);height:12px;border-radius:6px;margin-top:10px;overflow:hidden;display:none;position:relative;}
.bar-fill{height:100%; width:0; transition:width 0.2s linear;background:linear-gradient(45deg, var(--p) 25%, #60a5fa 25%, #60a5fa 50%, var(--p) 50%, var(--p) 75%, #60a5fa 75%, #60a5fa);background-size:20px 20px;animation:stripe 1s linear infinite;}
@keyframes stripe{from{background-position:0 0}to{background-position:20px 0}}
.spin{animation:s 0.8s linear infinite;width:14px;height:14px;border:2px solid #fff;border-top:transparent;border-radius:50%;display:inline-block;}
@keyframes s{to{transform:rotate(360deg)}}
.modal{position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(0,0,0,0.5);z-index:99;display:none;justify-content:center;align-items:center;backdrop-filter:blur(3px);}
.modal.show{display:flex;}
.m-box{background:var(--card);width:90%;max-width:450px;border-radius:16px;padding:24px;box-shadow:0 10px 25px rgba(0,0,0,0.1);}
.toast{position:fixed;top:30px;left:50%;transform:translateX(-50%);background:rgba(0,0,0,0.85);color:#fff;padding:8px 16px;border-radius:20px;font-size:0.9rem;z-index:100;animation:up 0.3s;}
@keyframes up{from{opacity:0;transform:translate(-50%,-10px)}to{opacity:1;transform:translate(-50%,0)}}
</style>
</head>
<body>
<div id="tBox"></div>

<div class="card">
  <h1>🚀 节点管理 <span id="kvStatus" class="badge">Checking...</span></h1>
  <textarea id="inp" placeholder="粘贴节点 (格式: IP:Port)..."></textarea>
  <div style="display:flex;gap:10px;">
    <button class="btn p" id="addBtn" onclick="addNodes()"><div class="spin" style="display:none"></div> <span>➕ 添加</span></button>
    <button class="btn s" onclick="openExp()"><span>💾 导出</span></button>
    <button class="btn o" onclick="openReset()" style="color:var(--red);border-color:var(--red)"><span>⚠️ 清空</span></button>
  </div>
</div>

<div class="card">
  <div class="stats-bar">
    <div class="stat-item"><span class="stat-lbl">总节点</span><span class="stat-val" id="stTotal">-</span></div>
    <div class="stat-item"><span class="stat-lbl">有效</span><span class="stat-val" style="color:var(--green)" id="stOk">-</span></div>
    <div class="stat-item"><span class="stat-lbl">家宽</span><span class="stat-val" style="color:var(--p)" id="stHome">-</span></div>
    <div class="stat-item"><span class="stat-lbl">平均延迟</span><span class="stat-val" id="stAvg">-</span></div>
  </div>

  <div style="display:flex;gap:10px;margin-bottom:12px;">
    <input class="sch" id="sch" placeholder="🔍 搜索 IP / 国家 / ISP" oninput="onSearch()">
  </div>

  <div class="tabs">
    <div class="tab active" onclick="setFilter('all', this)">全部</div>
    <div class="tab" onclick="setFilter('home', this)">🏠 家宽</div>
    <div class="tab" onclick="setFilter('center', this)">🏢 机房</div>
    <div class="tab" onclick="setFilter('fail', this)">❌ 失败</div>
  </div>

  <div style="display:flex;gap:10px;justify-content:space-between;margin-bottom:15px">
    <div>
        <button class="btn g" id="tBtn" onclick="runTest()"><span>⚡ 全量测速</span></button>
        <button class="btn r" id="cBtn" onclick="cleanBad()"><div class="spin" style="display:none"></div> <span>🧹 删无效</span></button>
    </div>
    <button class="btn o" onclick="init()">🔄 刷新</button>
  </div>
  
  <div class="bar-box" id="pBar"><div class="bar-fill" id="pFill"></div></div>
  <div class="grid" id="grid"></div>
  
  <div class="pager" id="pager" style="display:none">
    <button class="pg-btn" onclick="chPage(-1)" id="pgPrev">◀ 上一页</button>
    <span class="pg-info" id="pgTxt">1 / 1</span>
    <button class="pg-btn" onclick="chPage(1)" id="pgNext">下一页 ▶</button>
  </div>
</div>

<div id="modal" class="modal"><div class="m-box" id="mContent"></div></div>

<script>
const T='${TOKEN}', API='/api', IS_KV=${isKvBound};
const FULL_CN_MAP = {'CN':'中国','HK':'香港','MO':'澳门','TW':'台湾','JP':'日本','KR':'韩国','SG':'新加坡','US':'美国','GB':'英国','FR':'法国','DE':'德国','NL':'荷兰','RU':'俄罗斯','AU':'澳大利亚','CA':'加拿大','MY':'马来西亚','TH':'泰国','VN':'越南','ID':'印尼','PH':'菲律宾','IN':'印度'};

let allNodes=[];
let viewNodes=[];
let curFilter='all';
let curPage=1;
const pageSize=24;

async function init(){
  const g=document.getElementById('grid');
  if(!g.innerHTML) g.innerHTML='<div style="padding:20px;text-align:center;color:var(--sec)">加载数据中...</div>';
  try{
    const res=await fetch(\`\${API}/list?token=\${T}&t=\${Date.now()}\`);
    const d=await res.json();
    const b=document.getElementById('kvStatus');
    if(d.source==='kv'){b.className='badge kv';b.innerText='KV 正常';}
    else if(d.source==='system'){b.className='badge err';b.innerText='无 KV';document.getElementById('addBtn').disabled=true;}
    else{b.className='badge';b.innerText='KV 为空';}
    allNodes=d.nodes||[];
    applyFilter();
  }catch(e){g.innerHTML='<div style="color:var(--red)">加载失败</div>';}
}

function getFlag(code) {
  if(!code) return '';
  return \`<img src="https://flagcdn.com/24x18/\${code.toLowerCase()}.png" class="flag-img" loading="lazy" alt="\${code}">\`;
}

function getCnName(code){
  if(!code) return '未知地区';
  const c = code.toUpperCase();
  const name = FULL_CN_MAP[c] || c;
  return \`\${getFlag(c)} \${name}\`;
}

function renderTags(n) {
    const isHome = n.info?.type==='home';
    const cnLabel = getCnName(n.info?.country);
    let tags='';
    if(n.lat>0){
       const lc = n.lat>300?'bad':(n.lat>150?'mid':'ok');
       tags += \`<span class="tag t-lat \${lc}">\${n.lat}ms</span>\`;
       tags += \`<span class="tag t-cnt">\${cnLabel}</span>\`;
       if(isHome) tags += \`<span class="tag t-type">🏠 家宽</span>\`;
       else if(n.info?.type==='center') tags += \`<span class="tag" style="background:#f1f5f9;color:#64748b;border:1px solid #e2e8f0">🏢 机房</span>\`;
    } else {
       tags = \`<span class="tag t-lat bad">\${n.fails>0 ? '失败 '+n.fails+'次' : '待测速'}</span>\`;
    }
    return tags;
}

function updateStats(){
  const total=allNodes.length;
  const valid=allNodes.filter(n=>n.lat>0);
  const home=valid.filter(n=>n.info?.type==='home').length;
  const avg=valid.length ? Math.round(valid.reduce((a,b)=>a+b.lat,0)/valid.length) : 0;
  
  document.getElementById('stTotal').innerText=total;
  document.getElementById('stOk').innerText=valid.length;
  document.getElementById('stHome').innerText=home;
  document.getElementById('stAvg').innerText=avg+' ms';
}

function setFilter(type, el){
  curFilter=type;
  document.querySelectorAll('.tab').forEach(t=>t.classList.remove('active'));
  el.classList.add('active');
  curPage=1;
  applyFilter();
}

function onSearch(){ curPage=1; applyFilter(); }

function applyFilter(){
  const k=document.getElementById('sch').value.toLowerCase();
  
  let temp = allNodes.filter(n=>{
    const cnName = FULL_CN_MAP[n.info?.country?.toUpperCase()] || '';
    const sStr = (n.ip+(n.info?.isp||'')+(n.info?.country||'')+cnName).toLowerCase();
    if(k && !sStr.includes(k)) return false;
    
    if(curFilter==='home') return n.info?.type==='home' && n.lat>0;
    if(curFilter==='center') return n.info?.type==='center' && n.lat>0;
    if(curFilter==='fail') return n.lat<0 || n.fails>0;
    return true;
  });

  temp.sort((a,b)=>{
    const av=a.lat>0, bv=b.lat>0;
    if(av && !bv) return -1; if(!av && bv) return 1;
    if(av && bv){
      const ah=(a.info?.type==='home')?1:0; const bh=(b.info?.type==='home')?1:0;
      if(ah!==bh) return bh-ah;
      return a.lat-b.lat;
    }
    return 0;
  });

  viewNodes=temp;
  updateStats();
  renderPage();
}

function renderPage(){
  const g=document.getElementById('grid');
  const totalPg = Math.ceil(viewNodes.length/pageSize) || 1;
  if(curPage > totalPg) curPage = totalPg;
  if(curPage < 1) curPage = 1;
  
  const start = (curPage-1)*pageSize;
  const list = viewNodes.slice(start, start+pageSize);
  
  document.getElementById('pager').style.display = viewNodes.length>pageSize ? 'flex':'none';
  document.getElementById('pgTxt').innerText = \`\${curPage} / \${totalPg}\`;
  document.getElementById('pgPrev').disabled = curPage===1;
  document.getElementById('pgNext').disabled = curPage===totalPg;

  g.innerHTML='';
  if(!list.length) return g.innerHTML='<div style="grid-column:1/-1;text-align:center;padding:20px;color:var(--sec)">暂无符合条件的节点</div>';
  
  list.forEach(n=>{
    const id='n-'+n.ip.replace(/[^a-zA-Z0-9]/g,'');
    const isHome = n.info?.type==='home';
    const div=document.createElement('div');
    div.className=\`item \${isHome?'best':''}\`;
    div.id=id;
    div.innerHTML=\`
      <div class="row-1">
        <span class="ip" title="点击复制">\${n.ip}</span>
        <div class="act-btns">
          <button class="ibtn" onclick="testOne('\${n.ip}')" title="单独测速">⚡</button>
          <button class="ibtn del" onclick="del('\${n.ip}')" title="删除">×</button>
        </div>
      </div>
      <div class="row-2" id="tags-\${id}">\${renderTags(n)}</div>
      <div class="row-3" id="isp-\${id}" title="\${n.info?.isp||''}">🏢 \${n.info?.isp||'未知 ISP'}</div>
    \`;
    g.appendChild(div);
  });
}

function chPage(d){ curPage+=d; renderPage(); }

// === 核心修改：单测速不刷新页面，只更新 DOM ===
async function testOne(ip){
  const idStr = ip.replace(/[^a-zA-Z0-9]/g,'');
  const tagEl=document.getElementById('tags-'+idStr);
  const ispEl=document.getElementById('isp-'+idStr);
  
  if(tagEl) tagEl.innerHTML='<span class="tag" style="color:var(--p)">⏳ 测试中...</span>';
  try{
    // 调用 API 测试
    const r = await fetch(\`\${API}/test-single?token=\${T}&ip=\${ip}&t=\${Date.now()}\`).then(res=>res.json());
    
    // 寻找内存中的节点并更新数据
    const idx = allNodes.findIndex(n=>n.ip===ip);
    if(idx!==-1){
      if(r.success){
        allNodes[idx]={...allNodes[idx], lat:r.latency, fails:0, info:{country:r.country, isp:r.isp, type:r.type}};
      }else{
        allNodes[idx].lat=-1; allNodes[idx].fails=(allNodes[idx].fails||0)+1;
      }
      
      // 直接更新 DOM，而不是调用 renderPage()
      if(tagEl) tagEl.innerHTML = renderTags(allNodes[idx]);
      if(ispEl && r.success) ispEl.innerText = '🏢 ' + (r.isp || '未知 ISP');
      
      // 更新统计数据
      updateStats();
      
      // 静默同步 KV，不干扰 UI
      sync();
    }
  }catch(e){ 
      if(tagEl) tagEl.innerHTML='<span class="tag t-lat bad">Error</span>'; 
  }
}

// 批量测速
async function runTest(){
  if(!allNodes.length) return toast('无节点');
  
  const btn = document.getElementById('tBtn');
  const bar = document.getElementById('pBar');
  const fill = document.getElementById('pFill');
  
  btn.disabled = true;
  bar.style.display = 'block';
  fill.style.width = '0%';
  
  const q = [...allNodes];
  const total=q.length;
  let done=0;
  
  const w = async()=>{
    while(q.length){
      const n=q.shift();
      const idStr = n.ip.replace(/[^a-zA-Z0-9]/g,'');
      const card = document.getElementById('n-'+idStr);
      const tagEl = document.getElementById('tags-'+idStr);
      const ispEl = document.getElementById('isp-'+idStr);
      
      if(card) card.classList.add('testing-now');
      if(tagEl) tagEl.innerHTML='<span class="tag" style="color:var(--p)">⏳</span>';

      try{
        const r=await fetch(\`\${API}/test-single?token=\${T}&ip=\${n.ip}\`).then(j=>j.json());
        if(r.success){
          n.lat=r.latency; n.fails=0; n.info={country:r.country, isp:r.isp, type:r.type};
          if(ispEl) ispEl.innerText = '🏢 ' + (r.isp || '未知 ISP');
        }else{
          n.lat=-1; n.fails=(n.fails||0)+1;
        }
      }catch(e){}
      
      done++;
      if(tagEl) tagEl.innerHTML = renderTags(n); // 实时更新单个结果
      btn.innerHTML = \`<div class="spin"></div> <span>正在测速 \${done} / \${total}</span>\`;
      fill.style.width = (done/total)*100+'%';
      
      if(card) card.classList.remove('testing-now');
    }
  };

  await Promise.all([w(),w(),w()]); // 3并发
  
  await sync();
  toast('测速完成');
  
  btn.disabled = false;
  btn.innerHTML = '<span>⚡ 全量测速</span>';
  setTimeout(()=>{ bar.style.display='none'; }, 1000);
  updateStats(); // 批量结束后才更新统计和排序
  // 注意：批量测速后，我保留了原排序，想重新排序需要用户手动点击 tab 或刷新
}

async function addNodes(){
  const v=document.getElementById('inp').value;
  const ips=[];
  v.split(/[\\n\\s,;]+/).forEach(s=>{
     let c=s.replace(/^[a-z]+:\\/\\//,'').split('@').pop().split('/')[0];
     if(c.includes('.') && !c.includes(':')) c+=':443';
     if(c.includes('.') && c.includes(':')) ips.push(c);
  });
  if(!ips.length) return toast('无效IP');
  
  const btn = document.getElementById('addBtn');
  btn.disabled=true; btn.querySelector('.spin').style.display='inline-block';
  
  await fetch(\`\${API}/batch-add?token=\${T}\`,{method:'POST',body:JSON.stringify({ips})});
  document.getElementById('inp').value='';
  toast('已添加'); init(); 
  btn.disabled=false; btn.querySelector('.spin').style.display='none';
}

function cleanBad(){
  const bads=allNodes.filter(n=>n.lat<0 || n.fails>0).map(n=>n.ip);
  if(!bads.length) return toast('无无效节点');
  if(!confirm(\`删除 \${bads.length} 个无效节点?\`)) return;
  
  const btn = document.getElementById('cBtn');
  btn.disabled=true; btn.querySelector('.spin').style.display='inline-block';
  
  fetch(\`\${API}/batch-del?token=\${T}\`,{method:'POST',body:JSON.stringify({ips:bads})})
  .then(()=>{
    toast('已清理'); init();
    btn.disabled=false; btn.querySelector('.spin').style.display='none';
  });
}

async function del(ip){
  if(!confirm('确定删除?')) return;
  allNodes=allNodes.filter(n=>n.ip!==ip);
  applyFilter();
  await fetch(\`\${API}/del?token=\${T}\`,{method:'POST',body:JSON.stringify({ip})});
}

async function sync(){ await fetch(\`\${API}/update-all?token=\${T}\`,{method:'POST',body:JSON.stringify({nodes:allNodes})}); }

function toast(m){const d=document.createElement('div');d.className='toast';d.innerText=m;document.getElementById('tBox').appendChild(d);setTimeout(()=>d.remove(),2000);}
function openExp(){
  const txt=viewNodes.map(n=>n.ip).join('\\n');
  showModal('导出当前列表', \`<textarea class="sch" style="height:200px" onclick="this.select()">\${txt}</textarea>\`);
}
function openReset(){
  if(confirm('⚠️ 确定清空所有数据？')) fetch(\`\${API}/reset?token=\${T}\`,{method:'POST'}).then(init);
}
function showModal(title, body){
  const m=document.getElementById('modal');
  const c=document.getElementById('mContent');
  c.innerHTML=\`<h3 style="margin-top:0">\${title}</h3><div>\${body}</div><div style="text-align:right;margin-top:20px"><button class="btn s" onclick="document.getElementById('modal').classList.remove('show')">关闭</button></div>\`;
  m.classList.add('show');
}

init();
</script>
</body>
</html>
  `;
  return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8' } });
}

// ######################################################################
// 区域 E: 工具
// ######################################################################
async function Utils_WrapPromise(p) { try { const s = await p; await s.opened; return s; } catch (e) { throw e; } }
function Utils_ParseTarget(d) { try { const c = d.replace(/^(CONNECT|conn)[\s:]+/i, '').trim(); const m = c.match(/^([^:]+):(\d+)$/); if (m) return { host: m[1], port: parseInt(m[2]) }; const a = c.split(':'); if (a.length >= 2) return { host: a[0], port: parseInt(a[1]) }; return null; } catch (e) { return null; } }
function Utils_ParseAddr(s) { if(!s) return {host:null, port:null}; const i = s.lastIndexOf(':'); if (i === -1) return { host: s, port: undefined }; return { host: s.substring(0, i), port: parseInt(s.substring(i + 1)) }; }
