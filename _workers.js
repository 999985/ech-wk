import { connect } from 'cloudflare:sockets';

// ==========================================
// 1. 核心配置 (完整恢复你的原始列表)
// ==========================================
// 当 KV 为空、未绑定或出错时，Worker 会自动使用这个列表作为兜底
// 确保任何情况下都能连接上
const ORIGINAL_FALLBACK_IPS = [
  'tw.881288.xyz:443',
  '47.242.191.41:2056',
  '220.128.110.108:43',
  '115.94.122.118:50001',
  'as.ezawa.dpdns.org:443',
  '360tw1.ihom.eu.org:443',
  '360tw2.ihom.eu.org:443',
  'all.ai9527.top:443',
  '443-wrt-yx.888687.xyz:443',
  'yxip.now.cc:443',
  'bpb.yousef.isegaro.com:443',
  'cip.tronbank.site:443',
  'kr.cmliu.cloudns.org.cdn.cloudflare.net:443',
  'proxyip.cmliussss.net:443',
  'proxyip.fxxk.dedyn.io:443',
  'nezha.lzj.pp.ua:443',
  'sg.881288.xyz:443',
  'sjc.o00o.ooo:443',
  '193.122.114.82:443'
];

// 鉴权 Token
const TOKEN = '1'; 

// 自动剔除阈值
const MAX_FAILURES = 10; 

export default {
  async fetch(request, env, ctx) {
    try {
      const url = new URL(request.url);
      const upgradeHeader = request.headers.get('Upgrade');
      const isKvBound = !!(env && env.KV);

      // ==========================================
      // 管理面板 & API
      // ==========================================
      if (url.pathname === '/admin') return handleAdmin(request, env, isKvBound);
      if (url.pathname.startsWith('/api/')) return handleApi(request, env, isKvBound);

      // ==========================================
      // WebSocket 代理 (核心连接逻辑)
      // ==========================================
      if (!upgradeHeader || upgradeHeader.toLowerCase() !== 'websocket') {
        return new Response('Worker is running.', { status: 200 });
      }

      const protocolHeader = request.headers.get('Sec-WebSocket-Protocol');
      if (TOKEN && protocolHeader !== TOKEN) {
        return new Response('Unauthorized', { status: 401 });
      }

      const webSocketPair = new WebSocketPair();
      const [client, server] = Object.values(webSocketPair);

      server.accept();
      ctx.waitUntil(handleSession(server, env, ctx));

      return new Response(null, {
        status: 101,
        webSocket: client,
        headers: protocolHeader ? { 'Sec-WebSocket-Protocol': protocolHeader } : {}
      });
      
    } catch (err) {
      return new Response(err.toString(), { status: 500 });
    }
  },
};

// ==========================================
// 2. 核心连接逻辑 (保持你“能连上”的那版逻辑)
// ==========================================
async function handleSession(webSocket, env, ctx) {
  let remoteSocket = null;
  let writer = null;
  let reader = null;
  let isConnected = false;

  const close = () => {
    isConnected = false;
    try { webSocket.close(); } catch {}
    try { 
      if(remoteSocket) remoteSocket.close();
      if(writer) writer.releaseLock();
      if(reader) reader.releaseLock();
    } catch {}
  };

  webSocket.addEventListener('message', async (event) => {
    try {
      const data = event.data;

      if (data instanceof ArrayBuffer) {
        if (isConnected && writer) {
          writer.write(new Uint8Array(data)).catch(close);
        }
        return;
      }

      if (!isConnected && typeof data === 'string' && (data.includes('CONNECT') || data.includes('conn'))) {
        const parts = parseTarget(data);
        if (!parts) {
          webSocket.send('ERROR: Invalid target');
          return close();
        }

        remoteSocket = await raceConnect(parts.host, parts.port, env, ctx);
        
        if (!remoteSocket) {
          webSocket.send('ERROR: Connection failed');
          return close();
        }

        isConnected = true;
        writer = remoteSocket.writable.getWriter();
        reader = remoteSocket.readable.getReader();
        webSocket.send('CONNECTED');
        pumpRemoteToWs(reader, webSocket).catch(close);
      }
    } catch (err) {
      close();
    }
  });

  webSocket.addEventListener('close', close);
  webSocket.addEventListener('error', close);
}

// 竞速连接：优先从 KV 取，取不到用默认列表
async function raceConnect(host, port, env, ctx) {
  const tasks = [];
  const options = { secureTransport: 'off', allowHalfOpen: false, noDelay: true };

  // 1. 直连任务
  tasks.push(wrapPromise(connect({ hostname: host, port: port }, options)));

  // 2. 优选 IP 任务
  let fallbackList = ORIGINAL_FALLBACK_IPS;
  
  // 尝试读取 KV，如果成功则替换默认列表
  if (env && env.KV) {
    try {
      const kvList = await env.KV.get('FALLBACK_IPS', { type: 'json' });
      if (Array.isArray(kvList) && kvList.length > 0) {
        fallbackList = kvList;
      }
    } catch(e) {}
  }

  // 随机取一个 IP
  const fallbackStr = fallbackList[Math.floor(Math.random() * fallbackList.length)];
  tasks.push(wrapPromise(connectToFallback(host, port, fallbackStr, options, env, ctx)));
  
  try {
    return await Promise.any(tasks);
  } catch (err) {
    return null;
  }
}

async function connectToFallback(ogHost, ogPort, fallbackStr, options, env, ctx) {
  const { host, port } = parseAddr(fallbackStr);
  try {
    const socket = connect({ hostname: host, port: port || ogPort }, options);
    await socket.opened; 
    return socket;
  } catch (e) {
    if (env && env.KV) {
        ctx.waitUntil(recordFailure(env, fallbackStr));
    }
    throw e;
  }
}

async function recordFailure(env, ipStr) {
  if (!env.KV) return;
  const key = `FAIL_COUNT:${ipStr}`;
  let count = await env.KV.get(key, { type: 'text' });
  count = count ? parseInt(count) : 0;
  count++;
  if (count >= MAX_FAILURES) {
    const kvList = await env.KV.get('FALLBACK_IPS', { type: 'json' });
    if(kvList && Array.isArray(kvList)) {
        const newList = kvList.filter(ip => ip !== ipStr);
        await env.KV.put('FALLBACK_IPS', JSON.stringify(newList));
    }
    await env.KV.delete(key);
  } else {
    await env.KV.put(key, count.toString(), { expirationTtl: 3600 });
  }
}

// ==========================================
// 3. API 接口 (恢复高级测速 API)
// ==========================================
async function handleApi(request, env, isKvBound) {
  const url = new URL(request.url);
  const token = url.searchParams.get('token');
  
  if (token !== TOKEN) return new Response(JSON.stringify({ error: 'Unauthorized' }), { status: 401 });

  const headers = { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' };

  // 获取列表
  if (url.pathname === '/api/list') {
    if (!isKvBound) {
      return new Response(JSON.stringify({ 
        source: 'system', 
        ips: ORIGINAL_FALLBACK_IPS, 
        msg: 'KV 未绑定' 
      }), { headers });
    }

    const kvData = await env.KV.get('FALLBACK_IPS', { type: 'json' });
    if (!kvData || !Array.isArray(kvData) || kvData.length === 0) {
      return new Response(JSON.stringify({ 
        source: 'kv_empty', 
        ips: [], 
        msg: 'KV 为空' 
      }), { headers });
    }

    return new Response(JSON.stringify({ 
      source: 'kv', 
      ips: kvData, 
      msg: 'KV 数据' 
    }), { headers });
  }

  // 高级双重测速 API
  if (url.pathname === '/api/test-single') {
    const ip = url.searchParams.get('ip');
    if(!ip) return new Response(JSON.stringify({ status: 'fail', msg: '无IP' }), { headers });
    const result = await dualTestIp(ip);
    return new Response(JSON.stringify(result), { headers });
  }

  // 写操作
  if (!isKvBound) {
    return new Response(JSON.stringify({ error: 'KV_MISSING', msg: '未绑定 KV' }), { status: 500 });
  }

  const currentList = (await env.KV.get('FALLBACK_IPS', { type: 'json' })) || [];

  if (request.method === 'POST') {
    if (url.pathname === '/api/batch-add') {
      const body = await request.json();
      const combined = new Set([...currentList, ...(body.ips || [])]);
      await env.KV.put('FALLBACK_IPS', JSON.stringify(Array.from(combined)));
      return new Response(JSON.stringify({ status: 'ok', count: combined.size }), { headers });
    }
    if (url.pathname === '/api/del') {
      const body = await request.json();
      const newList = currentList.filter(i => i !== body.ip);
      await env.KV.put('FALLBACK_IPS', JSON.stringify(newList));
      await env.KV.delete(`FAIL_COUNT:${body.ip}`);
      return new Response(JSON.stringify({ status: 'ok' }), { headers });
    }
    if (url.pathname === '/api/batch-del') {
      const body = await request.json();
      const ipsToDelete = new Set(body.ips || []);
      const newList = currentList.filter(ip => !ipsToDelete.has(ip));
      await env.KV.put('FALLBACK_IPS', JSON.stringify(newList));
      return new Response(JSON.stringify({ status: 'ok', left: newList.length }), { headers });
    }
    if (url.pathname === '/api/reset') {
      await env.KV.delete('FALLBACK_IPS');
      return new Response(JSON.stringify({ status: 'reset' }), { headers });
    }
  }
  return new Response('404', { status: 404 });
}

// === 双重测速逻辑 ===
async function dualTestIp(ipStr) {
  // 1. 第一次测试
  const r1 = await performSingleTest(ipStr);
  if (!r1.success) return r1; 

  // 2. 间隔 150ms 第二次测试
  await new Promise(r => setTimeout(r, 150));
  const r2 = await performSingleTest(ipStr);

  // 3. 取平均值
  const avgLatency = Math.round((r1.latency + (r2.success ? r2.latency : r1.latency)) / 2);
  
  return {
    status: 'ok',
    success: true,
    latency: avgLatency,
    is_cf: r1.is_cf,
    msg: 'OK'
  };
}

async function performSingleTest(ipStr) {
  const { host, port } = parseAddr(ipStr);
  let socket;
  const start = Date.now();

  try {
    socket = connect({ hostname: host, port: port || 443 }, { secureTransport: 'off', allowHalfOpen: false });
    // 2秒连接超时
    const timeoutPromise = new Promise((_, reject) => setTimeout(() => reject(new Error('TIMEOUT')), 2000));
    await Promise.race([socket.opened, timeoutPromise]);
    
    const tcpTime = Date.now() - start;

    const writer = socket.writable.getWriter();
    const reader = socket.readable.getReader();
    // HTTP HEAD 请求
    const req = `HEAD / HTTP/1.1\r\nHost: www.cloudflare.com\r\nUser-Agent: CF-Worker-Test\r\nConnection: close\r\n\r\n`;
    await writer.write(new TextEncoder().encode(req));
    
    // 1.5秒读取超时
    const readTimeout = new Promise((_, reject) => setTimeout(() => reject(new Error('READ_TIMEOUT')), 1500));
    const { value, done } = await Promise.race([reader.read(), readTimeout]);
    
    writer.releaseLock();
    reader.releaseLock();
    socket.close();

    if (done || !value) throw new Error('EMPTY_RESPONSE');
    
    const text = new TextDecoder().decode(value);
    const isCf = /Server:\s*cloudflare/i.test(text);

    return { success: true, latency: tcpTime, is_cf: isCf };

  } catch (e) {
    if(socket) try{socket.close()}catch{}
    return { success: false, msg: e.message, latency: -1 };
  }
}

// ==========================================
// 4. 管理面板 (恢复高级 UI)
// ==========================================
async function handleAdmin(request, env, isKvBound) {
  const html = `
<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Proxy 节点管理</title>
  <style>
    :root { 
      --p: #2563eb; --bg: #f8fafc; --white: #fff; --text: #0f172a; 
      --red: #ef4444; --green: #22c55e; --warn: #f59e0b; 
      --border: #e2e8f0;
    }
    * { box-sizing: border-box; outline:none; }
    body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); padding: 20px; max-width: 950px; margin: 0 auto; padding-bottom: 120px; }
    
    .card { background: var(--white); border-radius: 12px; box-shadow: 0 1px 2px rgba(0,0,0,0.05); padding: 24px; margin-bottom: 20px; border: 1px solid var(--border); }
    
    /* 顶部状态栏 */
    .top-bar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 15px; }
    h1 { margin: 0; font-size: 1.5rem; display: flex; align-items: center; gap: 10px; }
    .status-badge { font-size: 0.8rem; padding: 4px 10px; border-radius: 20px; font-weight: 600; }
    .status-kv { background: #dcfce7; color: #166534; border: 1px solid #bbf7d0; }
    .status-sys { background: #f1f5f9; color: #475569; border: 1px solid #cbd5e1; }
    .status-err { background: #fee2e2; color: #991b1b; border: 1px solid #fecaca; }

    textarea { width: 100%; height: 85px; padding: 12px; border: 1px solid #cbd5e1; border-radius: 8px; font-family: monospace; resize: vertical; margin-bottom: 12px; font-size: 14px; }
    textarea:focus { border-color: var(--p); ring: 2px solid #bfdbfe; }
    
    .btn { padding: 8px 16px; border: none; border-radius: 6px; cursor: pointer; font-weight: 600; font-size: 13px; color: white; transition: all 0.2s; display: inline-flex; align-items: center; gap: 6px; user-select: none; }
    .btn:hover { filter: brightness(1.05); transform: translateY(-1px); }
    .btn:active { transform: translateY(0); }
    .btn:disabled { opacity: 0.6; cursor: not-allowed; transform: none; }
    
    .btn-p { background: var(--p); }
    .btn-r { background: var(--white); color: var(--red); border: 1px solid var(--red); }
    .btn-r:hover { background: #fee2e2; }
    .btn-g { background: var(--green); }
    .btn-w { background: var(--warn); color: white; }
    .btn-clean-red { background: var(--red); color: white; }
    .btn-s { background: #64748b; }

    .toolbar { display: flex; flex-wrap: wrap; gap: 10px; justify-content: space-between; align-items: center; }
    .tools-left { display: flex; gap: 8px; flex-wrap: wrap; }

    .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(280px, 1fr)); gap: 12px; margin-top: 15px; }
    
    .item { 
      background: #fff; border: 1px solid var(--border); border-radius: 8px; padding: 12px; 
      display: flex; flex-direction: column; gap: 8px; position: relative; transition: all 0.2s;
    }
    .item:hover { border-color: #94a3b8; box-shadow: 0 4px 6px -1px rgba(0,0,0,0.1); }
    .item.deleted { opacity: 0; transform: scale(0.9); pointer-events: none; }
    
    .item-top { display: flex; justify-content: space-between; align-items: flex-start; }
    .ip-txt { font-family: monospace; font-weight: 600; font-size: 1rem; color: #334155; }
    
    .del-btn { background: transparent; border: none; color: #cbd5e1; cursor: pointer; font-size: 1.4rem; line-height: 1; padding: 0 4px; }
    .del-btn:hover { color: var(--red); }

    .status-row { display: flex; align-items: center; gap: 8px; min-height: 22px; font-size: 0.85rem; }
    
    .tag { padding: 2px 6px; border-radius: 4px; font-size: 0.75rem; font-weight: 700; border: 1px solid transparent; }
    .tag.cf { background: #dbeafe; color: var(--p); border-color: #bfdbfe; }
    .tag.nocf { background: #fee2e2; color: var(--red); border-color: #fecaca; }
    
    .lat { font-family: monospace; color: white; }
    .lat.ok { background: var(--green); }     
    .lat.mid { background: var(--warn); }     
    .lat.bad { background: var(--red); }      
    .lat.err { background: #94a3b8; }

    .toast-box { position: fixed; top: 20px; left: 50%; transform: translateX(-50%); z-index: 999; display: flex; flex-direction: column; gap: 8px; pointer-events: none; }
    .toast { background: rgba(0,0,0,0.8); color: white; padding: 10px 20px; border-radius: 50px; font-size: 0.9rem; backdrop-filter: blur(4px); animation: slideIn 0.3s forwards; box-shadow: 0 5px 15px rgba(0,0,0,0.2); display: flex; align-items: center; gap: 8px; }
    .toast.error { background: rgba(220, 38, 38, 0.9); }
    @keyframes slideIn { from { opacity:0; transform: translateY(-20px); } to { opacity:1; transform: translateY(0); } }

    .progress { height: 3px; background: #f1f5f9; width: 100%; margin-top: 15px; border-radius: 2px; overflow: hidden; display: none; }
    .bar { height: 100%; background: var(--p); width: 0; transition: width 0.2s; }
  </style>
</head>
<body>

<div class="toast-box" id="toastBox"></div>

<div class="card">
  <div class="top-bar">
    <h1>节点管理 <span id="sourceBadge" class="status-badge status-sys">检测中...</span></h1>
    <span style="font-size:0.9rem; color:#64748b;" id="count">0 个节点</span>
  </div>

  <textarea id="input" placeholder="在此处粘贴节点 (IP 或 域名)...&#10;支持批量，自动去重，自动修正格式"></textarea>
  
  <div class="toolbar">
    <button class="btn btn-p" id="addBtn" onclick="batchAdd()">➕ 批量添加</button>
    <button class="btn btn-r" id="resetBtn" onclick="resetDefault()">⚠️ 清空重置</button>
  </div>
</div>

<div class="card">
  <div class="toolbar">
    <div class="tools-left">
      <button class="btn btn-g" id="testBtn" onclick="runAllTests()">⚡ 全部测速</button>
      <button class="btn btn-clean-red" onclick="clearFailed()">🧹 删除无效</button>
      <button class="btn btn-w" onclick="clearSlow()">🐢 删除慢速 (>300ms)</button>
    </div>
    <button class="btn btn-s" onclick="initList()">🔄 刷新列表</button>
  </div>
  
  <div class="progress" id="pBar"><div class="bar" id="pFill"></div></div>
  <div class="grid" id="grid"></div>
</div>

<script>
  const TOKEN = "${TOKEN}";
  const API = "/api";
  const IS_KV = ${isKvBound}; 

  function toast(msg, type = 'info') {
    const box = document.getElementById('toastBox');
    const div = document.createElement('div');
    div.className = \`toast \${type === 'error' ? 'error' : ''}\`;
    div.innerHTML = type === 'error' ? '❌ ' + msg : '✅ ' + msg;
    box.appendChild(div);
    setTimeout(() => { div.style.opacity = '0'; setTimeout(() => div.remove(), 300); }, 3000);
  }

  let currentSource = '';

  async function initList() {
    const grid = document.getElementById('grid');
    const badge = document.getElementById('sourceBadge');
    
    grid.innerHTML = '<div style="color:#94a3b8; padding:20px;">正在加载配置...</div>';
    
    try {
      const res = await fetch(\`\${API}/list?token=\${TOKEN}&t=\${Date.now()}\`);
      const data = await res.json();
      
      currentSource = data.source;
      if (data.source === 'kv') {
        badge.className = 'status-badge status-kv';
        badge.innerText = '正在使用 KV 数据';
        setReadOnly(false);
      } else if (data.source === 'kv_empty') {
        badge.className = 'status-badge status-sys';
        badge.innerText = 'KV 为空 (使用默认兜底)';
        setReadOnly(false);
      } else if (data.source === 'system') {
        badge.className = 'status-badge status-err';
        badge.innerText = 'KV 未绑定 (仅读默认)';
        setReadOnly(true); 
      }

      render(data.ips);
    } catch(e) {
      grid.innerHTML = '<div style="color:var(--red)">加载失败，请检查网络</div>';
    }
  }

  function setReadOnly(readonly) {
    document.getElementById('addBtn').disabled = readonly;
    document.getElementById('resetBtn').disabled = readonly;
    if(readonly) {
        document.getElementById('input').placeholder = "当前 Worker 未绑定 KV，无法添加自定义节点。请先去 Cloudflare 后台绑定。";
        document.getElementById('input').disabled = true;
    }
  }

  function render(list) {
    const grid = document.getElementById('grid');
    document.getElementById('count').innerText = list.length + ' 个节点';
    grid.innerHTML = '';

    if (list.length === 0) {
      grid.innerHTML = '<div style="grid-column:1/-1; text-align:center; padding:30px; color:#cbd5e1;">列表为空<br><span style="font-size:0.8rem">添加节点后将覆盖系统默认列表</span></div>';
      return;
    }

    list.forEach(ip => {
      const id = 'item-' + ip.replace(/[^a-zA-Z0-9]/g, '');
      const div = document.createElement('div');
      div.className = 'item';
      div.id = id;
      div.dataset.ip = ip;
      div.innerHTML = \`
        <div class="item-top">
          <span class="ip-txt">\${ip}</span>
          <button class="del-btn" onclick="deleteItem('\${ip}', '\${id}')">×</button>
        </div>
        <div class="status-row" id="status-\${id}">
          <span style="color:#cbd5e1">待测速...</span>
        </div>
      \`;
      grid.appendChild(div);
    });
  }

  async function batchAdd() {
    if (!IS_KV) return toast('未绑定 KV，无法操作', 'error');
    const input = document.getElementById('input');
    const raw = input.value;
    if (!raw.trim()) return toast('内容为空', 'error');

    const lines = raw.split(/[\\n,\\s]+/);
    const valid = new Set();
    lines.forEach(l => {
      let s = l.trim().replace(/^https?:\\/\\//, '').split('/')[0];
      if (s) {
        if (!s.includes(':')) s += ':443';
        valid.add(s);
      }
    });

    if (valid.size === 0) return toast('无有效格式', 'error');

    try {
      const res = await fetch(\`\${API}/batch-add?token=\${TOKEN}\`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({ ips: Array.from(valid) })
      });
      if (res.ok) {
        toast(\`添加 \${valid.size} 个节点\`);
        input.value = '';
        initList();
      }
    } catch(e) { toast('添加失败', 'error'); }
  }

  async function deleteItem(ip, domId) {
    if (!IS_KV) return toast('无法删除默认列表', 'error');
    const el = document.getElementById(domId);
    if(el) { el.classList.add('deleted'); setTimeout(() => el.remove(), 200); }
    
    fetch(\`\${API}/del?token=\${TOKEN}\`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({ ip })
    });
    toast('已删除');
  }

  async function resetDefault() {
    if (!IS_KV) return;
    if(!confirm('确定清空所有自定义数据？')) return;
    await fetch(\`\${API}/reset?token=\${TOKEN}\`, { method: 'POST' });
    initList();
  }

  let isTesting = false;

  async function runAllTests() {
    if(isTesting) return toast('正在测速中...', 'error');
    const items = document.querySelectorAll('.item');
    if(items.length === 0) return toast('没有可测节点', 'error');

    isTesting = true;
    const btn = document.getElementById('testBtn');
    btn.disabled = true; btn.innerText = '测速中...';
    
    const pBar = document.getElementById('pBar');
    const pFill = document.getElementById('pFill');
    pBar.style.display = 'block'; pFill.style.width = '0';

    const ips = Array.from(items).map(el => ({ ip: el.dataset.ip, id: el.id }));
    let doneCount = 0;

    const workers = [];
    for(let i=0; i<3; i++) workers.push((async () => {
      while(ips.length > 0) {
        const task = ips.shift();
        if(!document.getElementById(task.id)) continue;
        await testSingle(task.ip, task.id);
        doneCount++;
        pFill.style.width = \`\${(doneCount / items.length) * 100}%\`;
      }
    })());

    await Promise.all(workers);
    
    isTesting = false;
    btn.disabled = false; btn.innerText = '⚡ 全部测速';
    setTimeout(() => { pBar.style.display = 'none'; }, 600);
    toast('测速完成');
  }

  async function testSingle(ip, domId) {
    const row = document.getElementById('status-' + domId);
    if(!row) return;
    row.innerHTML = '<span style="color:var(--p)">...</span>';
    
    try {
      const res = await fetch(\`\${API}/test-single?token=\${TOKEN}&ip=\${ip}\`);
      const data = await res.json();
      
      if(!document.getElementById(domId)) return;

      if (data.success) {
        let latClass = 'ok';
        if (data.latency > 150) latClass = 'mid';
        if (data.latency > 300) latClass = 'bad'; 

        const cfTag = data.is_cf 
          ? '<span class="tag cf">CF</span>' 
          : '<span class="tag nocf">非CF</span>';
        
        row.innerHTML = \`<span class="tag lat \${latClass}">\${data.latency} ms</span> \${cfTag}\`;
      } else {
        let msg = '失败';
        if (data.msg.includes('TIMEOUT')) msg = '超时';
        if (data.msg.includes('EMPTY')) msg = '无响应';
        row.innerHTML = \`<span class="tag lat bad">\${msg}</span>\`;
      }
    } catch(e) {
      if(row) row.innerHTML = '<span class="tag lat err">API错</span>';
    }
  }

  async function clearFailed() {
    if (!IS_KV) return toast('无法操作默认列表', 'error');
    const badNodes = Array.from(document.querySelectorAll('.item')).filter(el => {
      return el.querySelector('.lat.bad') || el.querySelector('.tag.nocf');
    });

    if (badNodes.length === 0) return toast('无无效节点', 'info');
    if (!confirm(\`删除 \${badNodes.length} 个无效/高延迟节点？\`)) return;

    const ips = badNodes.map(el => el.dataset.ip);
    await doBatchDel(ips, badNodes);
  }

  async function clearSlow() {
    if (!IS_KV) return toast('无法操作默认列表', 'error');
    const thresholdStr = prompt("输入延迟阈值 (ms)，大于此值将被删除:", "300");
    if (!thresholdStr) return;
    const threshold = parseInt(thresholdStr);

    const slowNodes = [];
    document.querySelectorAll('.item').forEach(el => {
      const latTag = el.querySelector('.lat');
      if (latTag) {
        const ms = parseInt(latTag.innerText);
        if (!isNaN(ms) && ms > threshold) slowNodes.push(el);
      }
    });

    if (slowNodes.length === 0) return toast('未发现慢速节点', 'info');
    
    const ips = slowNodes.map(el => el.dataset.ip);
    await doBatchDel(ips, slowNodes);
  }

  async function doBatchDel(ips, nodes) {
    nodes.forEach(el => {
      el.classList.add('deleted');
      setTimeout(() => el.remove(), 300);
    });

    try {
      await fetch(\`\${API}/batch-del?token=\${TOKEN}\`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({ ips })
      });
      toast(\`清理了 \${ips.length} 个节点\`);
    } catch(e) { toast('清理请求失败', 'error'); }
  }

  initList();

</script>
</body>
</html>
  `;
  return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8' } });
}

// 5. 辅助函数
async function wrapPromise(p) { const s = await p; await s.opened; return s; }
async function pumpRemoteToWs(r, w) {
  try { while(true) { const {done,value} = await r.read(); if(done)break; if(w.readyState===1)w.send(value); else break; } } 
  catch(e){} finally { try{r.releaseLock()}catch{}; if(w.readyState===1)w.close(); }
}
function parseTarget(d) {
  try { const m=d.replace(/^(CONNECT|conn)[\s:]+/i,'').trim().match(/^([^:]+):(\d+)$/); return m?{host:m[1],port:parseInt(m[2])}:(d.includes(':')?{host:d.split(':')[0],port:parseInt(d.split(':')[1])}:null); } catch{return null}
}
function parseAddr(s) { const i=s.lastIndexOf(':'); return i===-1?{host:s,port:undefined}:{host:s.substring(0,i),port:parseInt(s.substring(i+1))}; }
