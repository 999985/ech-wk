import { connect } from 'cloudflare:sockets';

// ==========================================
// 1. 静态配置 (Worker 2 原版列表)
// ==========================================
const FIXED_FALLBACK_IPS = [
  'tw.881288.xyz:443', '47.242.191.41:2056', '220.128.110.108:43',
  '115.94.122.118:50001', 'as.ezawa.dpdns.org:443', '360tw1.ihom.eu.org:443',
  '360tw2.ihom.eu.org:443', 'all.ai9527.top:443', '443-wrt-yx.888687.xyz:443',
  'yxip.now.cc:443', 'bpb.yousef.isegaro.com:443', 'cip.tronbank.site:443',
  'kr.cmliu.cloudns.org.cdn.cloudflare.net:443', 'proxyip.cmliussss.net:443',
  'proxyip.fxxk.dedyn.io:443', 'nezha.lzj.pp.ua:443', 'sg.881288.xyz:443',
  'sjc.o00o.ooo:443', '193.122.114.82:443'
];

const TOKEN = '1'; 

export default {
  async fetch(request, env, ctx) {
    try {
      const url = new URL(request.url);
      const upgradeHeader = request.headers.get('Upgrade');
      const isKvBound = !!(env && env.KV);

      // 路由分流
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
};

// ######################################################################
// 区域 A: 代理核心 (不变)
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
  tasks.push(Utils_WrapPromise(connect({ hostname: host, port: port }, options)));
  const fixedIp = FIXED_FALLBACK_IPS[Math.floor(Math.random() * FIXED_FALLBACK_IPS.length)];
  tasks.push(Utils_WrapPromise(Proxy_ConnectTo(host, port, fixedIp, options)));
  if (env && env.KV) tasks.push(Proxy_TryKvConnect(host, port, options, env));
  try { return await Promise.any(tasks); } catch (err) { return null; }
}

async function Proxy_TryKvConnect(host, port, options, env) {
  try { const list = await env.KV.get('FALLBACK_IPS', { type: 'json' }); if (list && list.length) return Proxy_ConnectTo(host, port, list[Math.floor(Math.random() * list.length)], options); } catch(e) {} return new Promise(()=>{}); 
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
// 区域 B: 管理与测速 (不变)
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
    if (!isKvBound) return new Response(JSON.stringify({ source: 'system', ips: FIXED_FALLBACK_IPS }), { headers });
    const kvData = await env.KV.get('FALLBACK_IPS', { type: 'json' });
    if (!kvData || !kvData.length) return new Response(JSON.stringify({ source: 'kv_empty', ips: [] }), { headers });
    return new Response(JSON.stringify({ source: 'kv', ips: kvData }), { headers });
  }
  if (url.pathname === '/api/test-single') {
    const ip = url.searchParams.get('ip');
    if(!ip) return new Response(JSON.stringify({ status: 'fail' }), { headers });
    const result = await Admin_DualTest(ip);
    return new Response(JSON.stringify(result), { headers });
  }
  if (!isKvBound) return new Response(JSON.stringify({ error: 'KV_MISSING' }), { status: 500 });
  const currentList = (await env.KV.get('FALLBACK_IPS', { type: 'json' })) || [];
  if (request.method === 'POST') {
    if (url.pathname === '/api/batch-add') {
      const body = await request.json();
      const combined = new Set([...currentList, ...(body.ips || [])]);
      await env.KV.put('FALLBACK_IPS', JSON.stringify(Array.from(combined)));
      return new Response('OK', { headers });
    }
    if (url.pathname === '/api/del') {
      const body = await request.json();
      const newList = currentList.filter(i => i !== body.ip);
      await env.KV.put('FALLBACK_IPS', JSON.stringify(newList));
      return new Response('OK', { headers });
    }
    if (url.pathname === '/api/batch-del') {
      const body = await request.json();
      const delSet = new Set(body.ips || []);
      const newList = currentList.filter(ip => !delSet.has(ip));
      await env.KV.put('FALLBACK_IPS', JSON.stringify(newList));
      return new Response('OK', { headers });
    }
    if (url.pathname === '/api/reset') {
      await env.KV.delete('FALLBACK_IPS');
      return new Response('OK', { headers });
    }
  }
  return new Response('404', { status: 404 });
}

async function Admin_DualTest(ipStr) {
  const r1 = await Admin_SingleTest(ipStr);
  if (!r1.success) return r1; 
  await new Promise(r => setTimeout(r, 100));
  const r2 = await Admin_SingleTest(ipStr);
  const avg = Math.round((r1.latency + (r2.success ? r2.latency : r1.latency)) / 2);
  return { status: 'ok', success: true, latency: avg, is_cf: r1.is_cf, msg: 'OK' };
}

async function Admin_SingleTest(ipStr) {
  const { host, port } = Utils_ParseAddr(ipStr);
  let socket; const start = Date.now();
  try {
    socket = connect({ hostname: host, port: port || 443 }, { secureTransport: 'off', allowHalfOpen: false });
    await Promise.race([socket.opened, new Promise((_, r) => setTimeout(() => r(new Error('TIMEOUT')), 2000))]);
    const tcpTime = Date.now() - start;
    const writer = socket.writable.getWriter(); const reader = socket.readable.getReader();
    const reqStr = `HEAD / HTTP/1.1\r\nHost: www.cloudflare.com\r\nUser-Agent: CF-Worker-Test\r\nConnection: close\r\n\r\n`;
    await writer.write(new TextEncoder().encode(reqStr));
    const { value, done } = await Promise.race([reader.read(), new Promise((_, r) => setTimeout(() => r(new Error('READ_TIMEOUT')), 1500))]);
    writer.releaseLock(); reader.releaseLock(); socket.close();
    if (done || !value) throw new Error('EMPTY');
    const text = new TextDecoder().decode(value);
    return { success: true, latency: tcpTime, is_cf: /Server:\s*cloudflare/i.test(text) };
  } catch (e) {
    if(socket) try{socket.close()}catch{}
    return { success: false, msg: e.message, latency: -1 };
  }
}

// ######################################################################
// 区域 C: 管理面板 HTML (UI 全面升级)
// ######################################################################
async function Admin_Panel(request, env, isKvBound) {
  const html = `
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>节点管理 PRO</title>
<style>
:root{--p:#2563eb;--bg:#f1f5f9;--card:#ffffff;--txt:#1e293b;--sec:#64748b;--red:#ef4444;--green:#10b981;--warn:#f59e0b;--brd:#e2e8f0;--hov:#dbeafe;}
@media(prefers-color-scheme:dark){:root{--p:#3b82f6;--bg:#0f172a;--card:#1e293b;--txt:#f1f5f9;--sec:#94a3b8;--brd:#334155;--hov:#1e3a8a;}}
*{box-sizing:border-box;outline:none;}
body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;background:var(--bg);color:var(--txt);padding:20px;max-width:900px;margin:0 auto;padding-bottom:120px;}

.card{background:var(--card);border-radius:12px;padding:24px;margin-bottom:20px;border:1px solid var(--brd);box-shadow:0 1px 3px rgba(0,0,0,0.05);}
h1{margin:0 0 15px;font-size:1.4rem;display:flex;gap:12px;align-items:center;font-weight:700;}
.badge{font-size:0.75rem;padding:3px 8px;border-radius:12px;background:var(--brd);color:var(--sec);font-weight:normal;}
.badge.kv{background:#dcfce7;color:#15803d;border:1px solid #bbf7d0;}
.badge.err{background:#fee2e2;color:#b91c1c;}

textarea{width:100%;height:100px;padding:12px;border:1px solid var(--brd);border-radius:8px;background:var(--bg);color:var(--txt);margin-bottom:12px;resize:vertical;font-family:monospace;font-size:0.9rem;transition:border 0.2s;}
textarea:focus{border-color:var(--p);box-shadow:0 0 0 2px var(--hov);}

.btn-group{display:flex;gap:8px;flex-wrap:wrap;}
.btn{padding:8px 16px;border:none;border-radius:6px;cursor:pointer;color:#fff;font-weight:600;font-size:0.85rem;transition:all 0.15s;display:inline-flex;align-items:center;gap:6px;position:relative;overflow:hidden;}
.btn:active{transform:translateY(1px);}
.btn:disabled{opacity:0.6;cursor:not-allowed;}
.p{background:var(--p);} .p:hover{filter:brightness(1.1);}
.r{background:#fff;color:var(--red);border:1px solid var(--red);} .r:hover{background:#fef2f2;}
.g{background:var(--green);} .g:hover{filter:brightness(1.1);}
.w{background:var(--warn);} 
.cr{background:var(--red);} .cr:hover{filter:brightness(1.1);}
.s{background:var(--sec);}

/* 加载动画 */
.spin{animation:spin 1s linear infinite;width:14px;height:14px;border:2px solid #fff;border-top-color:transparent;border-radius:50%;display:none;}
.btn.loading .spin{display:block;}
.btn.loading span{display:none;}
@keyframes spin{to{transform:rotate(360deg)}}

.sch{width:100%;padding:10px 14px;border:1px solid var(--brd);border-radius:8px;background:var(--bg);color:var(--txt);margin-bottom:15px;}
.sch:focus{border-color:var(--p);}

.bar{height:4px;background:var(--brd);width:100%;border-radius:2px;display:none;margin-bottom:15px;overflow:hidden;}
.fill{height:100%;background:var(--p);width:0;transition:width 0.3s ease-out;}

.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:12px;}
.item{background:var(--card);border:1px solid var(--brd);border-radius:8px;padding:12px;transition:all 0.2s;position:relative;}
.item:hover{border-color:var(--p);transform:translateY(-2px);box-shadow:0 4px 12px rgba(0,0,0,0.05);}
.item-top{display:flex;justify-content:space-between;align-items:center;margin-bottom:6px;}
.ip-txt{font-family:monospace;font-weight:600;font-size:0.95rem;word-break:break-all;}
.del-btn{background:transparent;border:none;color:var(--brd);cursor:pointer;font-size:1.4rem;line-height:1;padding:0 4px;transition:color 0.2s;}
.item:hover .del-btn{color:var(--sec);}
.del-btn:hover{color:var(--red)!important;}

.status{font-size:0.8rem;color:var(--sec);display:flex;align-items:center;min-height:20px;}
.tag{padding:2px 6px;border-radius:4px;font-size:0.7rem;color:#fff;margin-right:6px;font-weight:bold;}
.ok{background:var(--green);} .mid{background:var(--warn);} .bad{background:var(--red);}

/* Toast */
.toast-box{position:fixed;top:20px;left:50%;transform:translateX(-50%);z-index:9999;display:flex;flex-direction:column;gap:8px;pointer-events:none;}
.toast{background:rgba(0,0,0,0.85);color:#fff;padding:8px 16px;border-radius:20px;font-size:0.9rem;backdrop-filter:blur(4px);animation:slideIn 0.2s forwards;box-shadow:0 4px 12px rgba(0,0,0,0.15);}
@keyframes slideIn{from{opacity:0;transform:translateY(-10px)} to{opacity:1;transform:translateY(0)}}

/* 模态框 (Modal) */
.modal{position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(0,0,0,0.5);z-index:2000;display:none;justify-content:center;align-items:center;backdrop-filter:blur(2px);opacity:0;transition:opacity 0.2s;}
.modal.show{opacity:1;}
.m-card{background:var(--card);width:90%;max-width:480px;border-radius:12px;padding:24px;box-shadow:0 20px 25px -5px rgba(0,0,0,0.1);transform:scale(0.95);transition:transform 0.2s;}
.modal.show .m-card{transform:scale(1);}
.m-head{display:flex;justify-content:space-between;align-items:center;margin-bottom:16px;}
.m-title{font-size:1.2rem;font-weight:700;}
.m-close{background:transparent;border:none;font-size:1.5rem;color:var(--sec);cursor:pointer;}
.m-body{margin-bottom:20px;max-height:60vh;overflow-y:auto;}
.m-foot{display:flex;justify-content:flex-end;gap:10px;}
.m-txt{width:100%;height:200px;font-family:monospace;padding:10px;border:1px solid var(--brd);border-radius:6px;background:var(--bg);color:var(--txt);font-size:0.85rem;}
</style>
</head>
<body>
<div class="toast-box" id="tBox"></div>

<!-- 通用模态框 -->
<div id="modal" class="modal">
  <div class="m-card">
    <div class="m-head">
      <div class="m-title" id="mTitle">标题</div>
      <button class="m-close" onclick="closeModal()">×</button>
    </div>
    <div class="m-body" id="mBody"></div>
    <div class="m-foot" id="mFoot"></div>
  </div>
</div>

<div class="card">
  <h1>🚀 节点管理 <span id="bg" class="badge">Checking...</span></h1>
  <textarea id="inp" placeholder="在此粘贴节点 IP (格式: 1.1.1.1:443)...&#10;支持批量粘贴，自动去重"></textarea>
  <div class="btn-group">
    <button class="btn p" id="addBtn" onclick="addNodes()">
      <div class="spin"></div><span>➕ 批量添加</span>
    </button>
    <button class="btn s" onclick="openExport()">
      <span>💾 导出 TXT</span>
    </button>
    <button class="btn r" id="rstBtn" onclick="confirmReset()">
      <span>⚠️ 清空所有</span>
    </button>
  </div>
</div>

<div class="card">
  <input class="sch" id="sch" placeholder="🔍 搜索 IP..." oninput="filterList()">
  
  <div class="btn-group" style="margin-bottom:15px">
    <button class="btn g" id="tBtn" onclick="runTest()">
      <div class="spin"></div><span>⚡ 全部测速</span>
    </button>
    <button class="btn cr" id="clsBtn" onclick="cleanInvalid()">
      <div class="spin"></div><span>🧹 删无效</span>
    </button>
    <button class="btn w" onclick="openCleanSlow()">
      <span>🐢 删慢速</span>
    </button>
    <button class="btn p" onclick="copyAll()">
      <span>📋 复制全部</span>
    </button>
    <button class="btn s" onclick="init()">
      <span>🔄 刷新</span>
    </button>
  </div>
  
  <div class="bar" id="pBar"><div class="fill" id="pFill"></div></div>
  <div class="grid" id="grid"></div>
</div>

<script>
const T='${TOKEN}', API='/api', IS_KV=${isKvBound};
let allNodes = [];

// === UI 交互核心 ===
function toast(msg) {
  const d = document.createElement('div');
  d.className = 'toast';
  d.innerText = msg;
  document.getElementById('tBox').appendChild(d);
  setTimeout(() => { d.style.opacity='0'; setTimeout(()=>d.remove(),300); }, 2500);
}

function setLoading(btnId, isLoading) {
  const btn = document.getElementById(btnId);
  if(!btn) return;
  if(isLoading) { btn.classList.add('loading'); btn.disabled=true; }
  else { btn.classList.remove('loading'); btn.disabled=false; }
}

// === 模态框管理 ===
const modal = document.getElementById('modal');
const mTitle = document.getElementById('mTitle');
const mBody = document.getElementById('mBody');
const mFoot = document.getElementById('mFoot');

function openModal(title, htmlBody, htmlFoot) {
  mTitle.innerText = title;
  mBody.innerHTML = htmlBody;
  mFoot.innerHTML = htmlFoot || '<button class="btn s" onclick="closeModal()">关闭</button>';
  modal.style.display = 'flex';
  setTimeout(() => modal.classList.add('show'), 10);
}

function closeModal() {
  modal.classList.remove('show');
  setTimeout(() => modal.style.display = 'none', 200);
}

// === 数据加载 ===
async function init() {
  const grid = document.getElementById('grid');
  grid.innerHTML = '<div style="color:var(--sec);padding:20px;">正在加载列表...</div>';
  
  try {
    const res = await fetch(\`\${API}/list?token=\${T}&t=\${Date.now()}\`);
    const data = await res.json();
    
    const badge = document.getElementById('bg');
    if(data.source === 'kv') {
        badge.className='badge kv'; badge.innerText='KV 模式'; setReadOnly(false);
    } else if(data.source === 'kv_empty') {
        badge.className='badge'; badge.innerText='KV 为空'; setReadOnly(false);
    } else {
        badge.className='badge err'; badge.innerText='未绑定 KV'; setReadOnly(true);
    }
    
    allNodes = data.ips || [];
    render(allNodes);
  } catch(e) {
    grid.innerHTML = '<div style="color:var(--red)">网络错误，无法加载列表</div>';
  }
}

function setReadOnly(isRo) {
  document.getElementById('addBtn').disabled = isRo;
  document.getElementById('rstBtn').disabled = isRo;
  if(isRo) document.getElementById('inp').placeholder = "当前 Worker 未绑定 KV，仅展示系统默认节点。";
}

function render(list) {
  const grid = document.getElementById('grid');
  grid.innerHTML = '';
  document.getElementById('pBar').style.display = 'none';
  
  if(!list || list.length === 0) {
    grid.innerHTML = '<div style="grid-column:1/-1;text-align:center;color:var(--sec);padding:40px;">列表为空<br><small>请添加节点或重置</small></div>';
    return;
  }
  
  const search = document.getElementById('sch').value.toLowerCase();
  
  list.forEach(ip => {
    if(search && !ip.toLowerCase().includes(search)) return;
    
    const id = 'n-' + ip.replace(/[^a-zA-Z0-9]/g, '');
    const div = document.createElement('div');
    div.className = 'item';
    div.id = id;
    div.dataset.ip = ip;
    div.innerHTML = \`
      <div class="item-top">
        <span class="ip-txt">\${ip}</span>
        <button class="del-btn" onclick="delNode('\${ip}', '\${id}')" title="删除">×</button>
      </div>
      <div class="status" id="s-\${id}">待测速...</div>
    \`;
    grid.appendChild(div);
  });
}

function filterList() { render(allNodes); }

// === 增删改查 ===
async function addNodes() {
  if(!IS_KV) return toast('未绑定 KV');
  const input = document.getElementById('inp');
  const raw = input.value;
  if(!raw.trim()) return toast('请输入内容');
  
  setLoading('addBtn', true);
  
  // 增强的正则提取，兼容各种混乱格式
  const lines = raw.split(/[\\n\\s,;]+/);
  const ips = [];
  lines.forEach(line => {
    // 移除 http:// 等前缀，提取 ip:port
    let clean = line.replace(/^(https?|wss?):\\/\\//, '').split('/')[0];
    if(clean && (clean.includes('.') || clean.includes('['))) {
       if(!clean.includes(':')) clean += ':443';
       ips.push(clean);
    }
  });

  if(ips.length === 0) {
      setLoading('addBtn', false);
      return toast('未识别到有效 IP');
  }

  try {
    await fetch(\`\${API}/batch-add?token=\${T}\`, {
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body: JSON.stringify({ ips })
    });
    input.value = '';
    toast(\`已添加 \${ips.length} 个节点\`);
    await init();
  } catch(e) {
    toast('添加失败');
  }
  setLoading('addBtn', false);
}

async function delNode(ip, id) {
  if(!IS_KV) return toast('默认列表不可删');
  
  // 乐观 UI：直接移除，不弹窗确认，感觉更快
  const el = document.getElementById(id);
  if(el) {
      el.style.opacity = '0';
      el.style.transform = 'scale(0.9)';
      setTimeout(() => el.remove(), 200);
  }
  
  // 后台静默删除
  try {
      await fetch(\`\${API}/del?token=\${T}\`, {
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body: JSON.stringify({ ip })
      });
      // 更新本地缓存
      allNodes = allNodes.filter(x => x !== ip);
  } catch(e) {
      toast('删除请求失败');
      // 如果失败，理论上应该恢复显示，但为了简化，这里不做复杂回滚
  }
}

function confirmReset() {
  if(!IS_KV) return;
  openModal(
    '⚠️ 危险操作', 
    '<p>确定要清空所有自定义节点吗？<br>清空后将恢复使用系统默认兜底列表。</p>',
    \`<button class="btn s" onclick="closeModal()">取消</button>
      <button class="btn r" onclick="doReset()">确定清空</button>\`
  );
}

async function doReset() {
  closeModal();
  setLoading('rstBtn', true);
  try {
    await fetch(\`\${API}/reset?token=\${T}\`, { method:'POST' });
    toast('已重置');
    await init();
  } catch(e) { toast('重置失败'); }
  setLoading('rstBtn', false);
}

// === 导出 ===
function openExport() {
  if(!allNodes.length) return toast('列表为空');
  const txt = allNodes.join('\\n');
  openModal(
    '📜 导出节点 (TXT)',
    \`<textarea class="m-txt" id="expTxt" readonly>\${txt}</textarea>\`,
    \`<button class="btn s" onclick="closeModal()">关闭</button>
      <button class="btn p" onclick="copyExp()">复制全部</button>\`
  );
}
function copyExp() {
  const t = document.getElementById('expTxt');
  t.select(); navigator.clipboard.writeText(t.value);
  toast('已复制'); closeModal();
}

function copyAll() {
  if(!allNodes.length) return toast('无数据');
  navigator.clipboard.writeText(allNodes.join('\\n'));
  toast(\`已复制 \${allNodes.length} 个节点\`);
}

// === 测速与清理 ===
let isTesting = false;
async function runTest() {
  if(isTesting) return toast('正在测速中');
  
  // 只获取当前显示的节点（受搜索框影响）
  const domItems = Array.from(document.querySelectorAll('.item')).filter(e => e.style.display !== 'none');
  if(domItems.length === 0) return toast('没有可见节点');
  
  isTesting = true;
  setLoading('tBtn', true);
  document.getElementById('pBar').style.display = 'block';
  document.getElementById('pFill').style.width = '0%';
  
  let done = 0;
  const total = domItems.length;
  
  const pool = [];
  const concurrency = 5; // 并发数
  
  const safeTest = async (ip) => {
      try {
          const res = await fetch(\`\${API}/test-single?token=\${T}&ip=\${ip}&t=\${Date.now()}\`);
          return await res.json();
      } catch(e) { return { success: false }; }
  };

  // 任务队列
  const queue = [...domItems];
  
  for(let i=0; i<concurrency; i++) {
      pool.push((async () => {
          while(queue.length > 0) {
              const el = queue.shift();
              const id = el.id; 
              const ip = el.dataset.ip;
              
              document.getElementById('s-'+id).innerHTML = '<span style="color:var(--p)">测速中...</span>';
              
              const r = await safeTest(ip);
              
              // 再次检查元素是否存在（可能测速期间被用户删了）
              const statusEl = document.getElementById('s-'+id);
              if(statusEl) {
                  if(r.success) {
                      let cls = 'ok';
                      if(r.latency > 200) cls = 'mid';
                      if(r.latency > 400) cls = 'bad';
                      const cfTag = r.is_cf ? '' : '<span class="tag bad">非CF</span>';
                      statusEl.innerHTML = \`<span class="tag \${cls}">\${r.latency}ms</span>\${cfTag}\`;
                  } else {
                      statusEl.innerHTML = '<span class="tag bad">失败</span>';
                  }
              }
              
              done++;
              document.getElementById('pFill').style.width = \`\${(done/total)*100}%\`;
          }
      })());
  }
  
  await Promise.all(pool);
  
  isTesting = false;
  setLoading('tBtn', false);
  setTimeout(() => document.getElementById('pBar').style.display='none', 600);
  toast('测速完成');
}

// 清理无效 (红色标签或失败)
async function cleanInvalid() {
  if(!IS_KV) return toast('KV不可用');
  
  const items = document.querySelectorAll('.item');
  const targets = [];
  
  items.forEach(el => {
      const html = el.innerHTML;
      // 包含 bad class 或者 内容有 "失败"
      if(html.includes('tag bad') || html.includes('失败')) {
          targets.push(el);
      }
  });
  
  if(targets.length === 0) return toast('未发现无效节点，请先测速');
  
  setLoading('clsBtn', true);
  await doBatchDel(targets);
  setLoading('clsBtn', false);
}

// 打开清理慢速的弹窗
function openCleanSlow() {
  if(!IS_KV) return toast('KV不可用');
  openModal(
    '🐢 清理慢速节点',
    \`<div style="padding:10px 0">
        <label>删除延迟超过 <input type="number" id="msInput" value="400" style="width:60px;padding:4px;border-radius:4px;border:1px solid var(--brd)"> ms 的节点</label>
        <p style="font-size:0.8rem;color:var(--sec);margin-top:8px">注意：请先执行测速，否则没有数据可供判断。</p>
     </div>\`,
    \`<button class="btn s" onclick="closeModal()">取消</button>
     <button class="btn r" onclick="doCleanSlow()">执行清理</button>\`
  );
}

async function doCleanSlow() {
  const msVal = parseInt(document.getElementById('msInput').value) || 400;
  closeModal();
  
  const targets = [];
  document.querySelectorAll('.item').forEach(el => {
      const tag = el.querySelector('.tag'); // 找到显示延迟的标签
      if(tag) {
          const txt = tag.innerText; // "120ms"
          const lat = parseInt(txt);
          if(!isNaN(lat) && lat > msVal) {
              targets.push(el);
          }
      }
  });
  
  if(targets.length === 0) return toast('没有符合条件的节点');
  await doBatchDel(targets);
}

async function doBatchDel(domElements) {
  const ips = domElements.map(el => el.dataset.ip);
  
  // 视觉删除
  domElements.forEach(el => {
      el.style.opacity = '0';
      setTimeout(() => el.remove(), 300);
  });
  
  try {
      await fetch(\`\${API}/batch-del?token=\${T}\`, {
          method:'POST',
          headers:{'Content-Type':'application/json'},
          body: JSON.stringify({ ips })
      });
      toast(\`已清理 \${ips.length} 个节点\`);
      // 更新缓存
      const set = new Set(ips);
      allNodes = allNodes.filter(ip => !set.has(ip));
  } catch(e) {
      toast('清理请求失败');
  }
}

// 启动
init();

</script>
</body>
</html>
  `;
  return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8' } });
}

// ######################################################################
// 区域 D: 工具函数 (不变)
// ######################################################################
async function Utils_WrapPromise(p) { try { const s = await p; await s.opened; return s; } catch (e) { throw e; } }
function Utils_ParseTarget(d) { try { const c = d.replace(/^(CONNECT|conn)[\s:]+/i, '').trim(); const m = c.match(/^([^:]+):(\d+)$/); if (m) return { host: m[1], port: parseInt(m[2]) }; const a = c.split(':'); if (a.length >= 2) return { host: a[0], port: parseInt(a[1]) }; return null; } catch (e) { return null; } }
function Utils_ParseAddr(s) { if(!s) return {host:null, port:null}; const i = s.lastIndexOf(':'); if (i === -1) return { host: s, port: undefined }; return { host: s.substring(0, i), port: parseInt(s.substring(i + 1)) }; }
