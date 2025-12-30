import { connect } from 'cloudflare:sockets';

// ==========================================
// 1. 配置区域
// ==========================================
const FIXED_FALLBACK_IPS = []; // 静态兜底IP，例如 ["1.1.1.1:443", "8.8.8.8:443"]
const TOKEN = '1'; 
const MAX_FAILURES = 5;
const HOME_LATENCY_LIMIT = 100;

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
// 区域 A: 代理核心 (重构：直连 -> 优选家宽 -> 优选机房 -> 静态兜底)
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
        
        // 核心：顺序竞速连接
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

  // 1. 尝试直连
  try {
    const s = connect({ hostname: host, port: port }, options);
    await s.opened; return s;
  } catch (e) {}

  // 2. 从 KV 中按优先级尝试
  if (env && env.KV) {
    const raw = await env.KV.get('FALLBACK_IPS', { type: 'json' });
    if (raw && raw.length) {
      // 过滤有效节点
      const validNodes = raw.filter(n => n.lat > 0);

      // --- 2.1 家宽节点：最快1 -> 最快2 ... ---
      const homeNodes = validNodes
        .filter(n => n.info?.type === 'home')
        .sort((a, b) => a.lat - b.lat);
      
      for (const node of homeNodes) {
        try {
          return await Proxy_ConnectTo(host, port, node.ip, options);
        } catch (err) {}
      }

      // --- 2.2 机房节点：最快1 -> 最快2 ... ---
      const centerNodes = validNodes
        .filter(n => n.info?.type !== 'home')
        .sort((a, b) => a.lat - b.lat);
      
      for (const node of centerNodes) {
        try {
          return await Proxy_ConnectTo(host, port, node.ip, options);
        } catch (err) {}
      }
    }
  }

  // 3. 静态兜底 IP
  for (const fixedIp of FIXED_FALLBACK_IPS) {
    try {
      return await Proxy_ConnectTo(host, port, fixedIp, options);
    } catch (err) {}
  }

  return null;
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
// 区域 C: API (含优化的测速逻辑)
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
    return new Response(JSON.stringify({ source: isKvBound ? (kvData?'kv':'kv_empty') : 'system', nodes: kvData || [] }), { headers });
  }
  if (url.pathname === '/api/test-single') {
    return new Response(JSON.stringify(await Admin_DualTest(url.searchParams.get('ip'))), { headers });
  }
  if (url.pathname === '/api/test-speed') {
    return new Response(JSON.stringify(await Admin_SpeedMeasure(url.searchParams.get('ip'))), { headers });
  }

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
    const writer = socket.writable.getWriter(), reader = socket.readable.getReader();
    await writer.write(new TextEncoder().encode(`HEAD / HTTP/1.1\r\nHost: www.cloudflare.com\r\nConnection: close\r\n\r\n`));
    const { value } = await Promise.race([reader.read(), new Promise((_, r) => setTimeout(() => r(new Error('R')), 1000))]);
    writer.releaseLock(); reader.releaseLock(); socket.close();
    const isCf = value ? new TextDecoder().decode(value).includes('cloudflare') : false;
    let geo = { country: '', isp: '', type: 'unknown' };
    if(checkGeo) {
      const gres = await fetch(`http://ip-api.com/json/${host}?fields=status,countryCode,isp,hosting`).then(r=>r.json()).catch(()=>({}));
      if(gres.status === 'success') geo = { country: gres.countryCode, isp: gres.isp, type: gres.hosting?'center':'home' };
    }
    return { success: true, latency: tcpTime, is_cf: isCf, ...geo };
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
// 区域 D: 面板 (UX 完整版)
// ######################################################################
async function Admin_Panel(request, env, isKvBound) {
  const html = `
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>节点管理 Pro Max (集成增强检测)</title>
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
.badge.kv{background:#dcfce7;color:#15803d;} .badge.err{background:#fee2e2;color:#991b1b;}
.btn{padding:8px 16px;border:none;border-radius:8px;cursor:pointer;color:#fff;font-weight:600;font-size:0.9rem;display:inline-flex;align-items:center;gap:6px;transition:0.2s;}
.btn:hover:not(:disabled){filter:brightness(1.08);transform:translateY(-1px);}
.p{background:var(--p);} .r{background:var(--red);} .g{background:var(--green);} .w{background:var(--warn);} .s{background:var(--sec);}
.o{background:transparent;border:1px solid var(--brd);color:var(--txt);}
textarea{width:100%;height:100px;padding:12px;border:1px solid var(--brd);border-radius:10px;background:var(--bg);color:var(--txt);margin-bottom:12px;font-family:monospace;}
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
.m-box{background:var(--card);width:90%;max-width:450px;border-radius:16px;padding:24px;}
.toast{position:fixed;top:30px;left:50%;transform:translateX(-50%);background:rgba(0,0,0,0.85);color:#fff;padding:8px 16px;border-radius:20px;z-index:100;}
</style>
</head>
<body>
<div id="tBox"></div>
<div class="card">
  <h1>🚀 节点管理中心 <span id="kvStatus" class="badge">Checking...</span></h1>
  <textarea id="inp" placeholder="粘贴节点 IP:Port..."></textarea>
  <div style="display:flex;gap:10px;">
    <button class="btn p" id="addBtn" onclick="addNodes()">➕ 添加节点</button>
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
    <button class="btn o" onclick="chPage(-1)">◀</button>
    <span id="pgTxt" style="line-height:36px;"></span>
    <button class="btn o" onclick="chPage(1)">▶</button>
  </div>
</div>

<div id="modal" class="modal"><div class="m-box" id="mContent"></div></div>

<script>
const T='${TOKEN}', API='/api', CN_MAP = {
    'CN':'中国','HK':'香港','MO':'澳门','TW':'台湾','JP':'日本','KR':'韩国','SG':'新加坡','US':'美国','GB':'英国','FR':'法国','DE':'德国','NL':'荷兰','RU':'俄罗斯','AU':'澳大利亚','CA':'加拿大'
};

let allNodes=[], viewNodes=[], curFilter='all', curPage=1, pageSize=24;

async function init(){
  const res = await fetch(\`\${API}/list?token=\${T}&t=\${Date.now()}\`).then(r=>r.json());
  const b = document.getElementById('kvStatus');
  b.className = res.source==='kv'?'badge kv':'badge err';
  b.innerText = res.source==='kv'?'KV 正常':(res.source==='system'?'无 KV':'KV 为空');
  allNodes = res.nodes || [];
  applyFilter();
}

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
  const list = viewNodes.slice((curPage-1)*pageSize, curPage*pageSize);
  p.style.display = viewNodes.length>pageSize?'flex':'none';
  document.getElementById('pgTxt').innerText = \`\${curPage} / \${totalPg}\`;
  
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
function chPage(d){ curPage+=d; render(); }
function sync(){ fetch(\`\${API}/update-all?token=\${T}\`,{method:'POST',body:JSON.stringify({nodes:allNodes})}); }
function copy(t){ navigator.clipboard.writeText(t); toast('已复制'); }
function toast(m){ const d=document.createElement('div');d.className='toast';d.innerText=m;document.body.appendChild(d);setTimeout(()=>d.remove(),2000); }
function openExp(){ showModal('导出节点', \`<textarea style="width:100%;height:200px">\${allNodes.filter(n=>n.lat>0).map(n=>n.ip).join('\\n')}</textarea>\`); }
function openReset(){ if(confirm('确定清空数据?')) fetch(\`\${API}/reset?token=\${T}\`,{method:'POST'}).then(init); }
function showModal(t, b){
  const m=document.getElementById('modal');
  document.getElementById('mContent').innerHTML=\`<h3>\${t}</h3>\${b}<br><button class="btn s" onclick="document.getElementById('modal').classList.remove('show')">关闭</button>\`;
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
