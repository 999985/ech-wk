import { connect } from 'cloudflare:sockets';

// ==========================================
// 1. 配置区域
// ==========================================
const FIXED_FALLBACK_IPS = [
  'tw.881288.xyz:443', '47.242.191.41:2056', '220.128.110.108:43',
  '115.94.122.118:50001', 'as.ezawa.dpdns.org:443', '360tw1.ihom.eu.org:443',
  '360tw2.ihom.eu.org:443', 'all.ai9527.top:443', 'yxip.now.cc:443'
];

// 访问面板和API的密钥
const TOKEN = '1'; 

// 连续失败阈值 (超过此次数会被 Cron 任务删除)
const MAX_FAILURES = 5;

// 家宽优先阈值 (ms)
const HOME_LATENCY_LIMIT = 100;

export default {
  async fetch(request, env, ctx) {
    try {
      const url = new URL(request.url);
      const upgradeHeader = request.headers.get('Upgrade');
      const isKvBound = !!(env && env.KV);

      // WebSocket 代理请求处理
      if (upgradeHeader === 'websocket' || upgradeHeader === 'WebSocket') {
        return await Proxy_Handler(request, env, ctx);
      }
      
      // 管理面板与 API 请求处理
      if (url.pathname === '/admin' || url.pathname.startsWith('/api/')) {
        return Admin_Handler(request, env, isKvBound);
      }

      // 默认返回 400
      return new Response('', { status: 400 });
    } catch (err) {
      return new Response(err.toString(), { status: 500 });
    }
  },

  // Cron 定时任务 (自动巡检 KV 中的节点)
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
  let remoteSocket = null; 
  let writer = null; 
  let reader = null; 
  let isConnected = false;
  
  const close = () => { 
    isConnected = false; 
    try { webSocket.close(); if(remoteSocket) remoteSocket.close(); if(writer) writer.releaseLock(); if(reader) reader.releaseLock(); } catch {} 
  };
  
  webSocket.addEventListener('message', async (event) => {
    try {
      const data = event.data;
      if (data instanceof ArrayBuffer) { 
        if (isConnected && writer) writer.write(new Uint8Array(data)).catch(close); 
        return; 
      }
      
      // 处理首次连接请求
      if (!isConnected && typeof data === 'string' && (data.includes('CONNECT') || data.includes('conn'))) {
        const parts = Utils_ParseTarget(data);
        if (!parts) { webSocket.send('ERROR: Invalid target'); return close(); }
        
        remoteSocket = await Proxy_RaceConnect(parts.host, parts.port, env);
        if (!remoteSocket) { webSocket.send('ERROR: Connection failed'); return close(); }
        
        isConnected = true; 
        writer = remoteSocket.writable.getWriter(); 
        reader = remoteSocket.readable.getReader();
        
        webSocket.send('CONNECTED');
        Proxy_Pump(reader, webSocket).catch(close);
      }
    } catch (err) { close(); }
  });
  
  webSocket.addEventListener('close', close); 
  webSocket.addEventListener('error', close);
}

// 竞速连接核心：直连 -> 优选节点 -> 兜底IP
async function Proxy_RaceConnect(host, port, env) {
  const options = { secureTransport: 'off', allowHalfOpen: false, noDelay: true };
  
  // 1. 优先尝试直连
  try {
    const socket = connect({ hostname: host, port: port }, options);
    await socket.opened;
    return socket;
  } catch (e) {
    // 直连失败，进入代理流程
  }

  // 2. 代理流程：并发尝试 KV优选节点 和 静态兜底IP
  const tasks = [];
  
  // 2.1 随机静态兜底 IP
  const fixedIp = FIXED_FALLBACK_IPS[Math.floor(Math.random() * FIXED_FALLBACK_IPS.length)];
  tasks.push(Utils_WrapPromise(Proxy_ConnectTo(host, port, fixedIp, options)));
  
  // 2.2 KV 智能选路
  if (env && env.KV) tasks.push(Proxy_TryKvConnect(host, port, options, env));
  
  try { return await Promise.any(tasks); } catch (err) { return null; }
}

async function Proxy_TryKvConnect(host, port, options, env) {
  try { 
    const raw = await env.KV.get('FALLBACK_IPS', { type: 'json' }); 
    if (!raw || !raw.length) return new Promise(()=>{});

    const validNodes = raw.filter(n => typeof n !== 'string' && n.lat > 0);
    if (!validNodes.length) return new Promise(()=>{});

    // 智能选点策略
    const pickNode = (excludeIp = null) => {
        const premium = validNodes.filter(n => 
            n.info?.type === 'home' && n.lat <= HOME_LATENCY_LIMIT && n.ip !== excludeIp
        );
        if (premium.length > 0) return premium[Math.floor(Math.random() * premium.length)];

        const candidates = validNodes.filter(n => n.ip !== excludeIp);
        if (candidates.length > 0) return candidates[Math.floor(Math.random() * candidates.length)];
        return null;
    };

    const primaryNode = pickNode();
    if (!primaryNode) return new Promise(()=>{});

    try {
        return await Proxy_ConnectTo(host, port, primaryNode.ip, options);
    } catch (err) {
        // 重试机制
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
  try { 
    while (true) { 
      const { done, value } = await reader.read(); 
      if (done) break; 
      if (webSocket.readyState === WebSocket.OPEN) webSocket.send(value); 
      else break; 
    } 
  } catch (e) {} 
  finally { 
    try { reader.releaseLock(); } catch {} 
    if (webSocket.readyState === WebSocket.OPEN) webSocket.close(); 
  }
}

// ######################################################################
// 区域 B: Cron Job (自动巡检)
// ######################################################################
async function Cron_Job(env) {
  const raw = await env.KV.get('FALLBACK_IPS', { type: 'json' });
  if (!raw || !raw.length) return;

  // 格式化旧数据
  let nodes = raw.map(item => typeof item === 'string' ? { ip: item, lat: -1, fails: 0, info: {}, ts: 0 } : item);

  // 每次随机抽取 8 个节点进行巡检
  const candidates = nodes.sort(() => Math.random() - 0.5).slice(0, 8);
  
  await Promise.all(candidates.map(async (node) => {
    // 使用精准检测
    const res = await Admin_SingleTest(node.ip, false); // 定时任务不一定需要测地理位置，省资源
    if (res.success) {
      node.lat = res.latency;
      node.fails = 0;
      node.ts = Date.now();
    } else {
      node.lat = -1;
      node.fails = (node.fails || 0) + 1;
    }
    // 更新原列表
    const idx = nodes.findIndex(n => n.ip === node.ip);
    if(idx !== -1) nodes[idx] = node;
  }));

  // 移除超过失败阈值的节点
  const validNodes = nodes.filter(n => (n.fails || 0) < MAX_FAILURES);
  await env.KV.put('FALLBACK_IPS', JSON.stringify(validNodes));
}

// ######################################################################
// 区域 C: API & 检测逻辑 (集成 Testspeed 逻辑)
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

  // 获取列表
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

  // 单点测速
  if (url.pathname === '/api/test-single') {
    const ip = url.searchParams.get('ip');
    if(!ip) return new Response(JSON.stringify({ status: 'fail' }), { headers });
    const result = await Admin_DualTest(ip);
    return new Response(JSON.stringify(result), { headers });
  }
  
  if (!isKvBound) return new Response(JSON.stringify({ error: 'KV_MISSING' }), { status: 500 });
  
  // KV 写操作
  let currentList = (await env.KV.get('FALLBACK_IPS', { type: 'json' })) || [];
  currentList = currentList.map(item => typeof item === 'string' ? { ip: item, lat: -1, fails: 0, info: {}, ts: 0 } : item);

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

// === 高级双重测速 (Testspeed 逻辑集成) ===
async function Admin_DualTest(ipStr) {
  // 第一次测试：含 Geo 信息获取
  const r1 = await Admin_SingleTest(ipStr, true); 
  if (!r1.success) return r1; 
  
  // 间隔 100ms 进行第二次测试
  await new Promise(r => setTimeout(r, 100));
  const r2 = await Admin_SingleTest(ipStr, false); 
  
  // 取两次测试的平均延迟
  const avg = Math.round((r1.latency + (r2.success ? r2.latency : r1.latency)) / 2);
  
  return { 
    status: 'ok', 
    success: true, 
    latency: avg, 
    is_cf: r1.is_cf, 
    country: r1.country, 
    isp: r1.isp, 
    type: r1.type 
  };
}

// === 单次精准测速核心 ===
async function Admin_SingleTest(ipStr, checkGeo = true) {
  const { host, port } = Utils_ParseAddr(ipStr);
  let socket; 
  const start = Date.now();
  
  try {
    // 1. TCP 连接测试
    socket = connect({ hostname: host, port: port || 443 }, { secureTransport: 'off', allowHalfOpen: false });
    
    // 设置 2.5秒 连接超时 (过滤慢速节点)
    await Promise.race([
        socket.opened, 
        new Promise((_, r) => setTimeout(() => r(new Error('TIMEOUT')), 2500))
    ]);
    
    // 记录 TCP 握手时间 (最准确的延迟指标)
    const tcpTime = Date.now() - start;
    
    // 2. HTTP 协议验证 (确保是 CF 节点)
    const writer = socket.writable.getWriter(); 
    const reader = socket.readable.getReader();
    
    // 发送 HEAD 请求
    const reqStr = `HEAD / HTTP/1.1\r\nHost: www.cloudflare.com\r\nUser-Agent: CF-Worker-Test\r\nConnection: close\r\n\r\n`;
    await writer.write(new TextEncoder().encode(reqStr));
    
    // 读取响应，超时 1.5秒
    const { value, done } = await Promise.race([
        reader.read(), 
        new Promise((_, r) => setTimeout(() => r(new Error('READ_TIMEOUT')), 1500))
    ]);
    
    writer.releaseLock(); 
    reader.releaseLock(); 
    socket.close();
    
    if (done || !value) throw new Error('EMPTY_RESPONSE');
    
    const text = new TextDecoder().decode(value);
    // 验证 Server 头
    const isCf = /Server:\s*cloudflare/i.test(text);

    // 3. 地理位置信息获取 (仅在需要时执行)
    let geo = { country: '', isp: '', type: 'unknown' };
    if(checkGeo) {
      try {
        const geoRes = await fetch(`http://ip-api.com/json/${host}?fields=status,countryCode,isp,hosting`, { 
            headers: { 'User-Agent': 'CF-Worker-Test' },
            cf: { cacheTtl: 86400, cacheEverything: true } // 尝试利用 CF 缓存加速查询
        });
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
// 区域 D: 面板 (2025 UX Enhanced - 强交互版)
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

/* 通用组件 */
.card{background:var(--card);border-radius:16px;padding:20px;margin-bottom:20px;box-shadow:var(--sd);border:1px solid var(--brd);}
h1{margin:0 0 16px;font-size:1.4rem;display:flex;gap:12px;align-items:center;font-weight:800;letter-spacing:-0.5px;}
.badge{font-size:0.75rem;padding:4px 10px;border-radius:20px;background:var(--brd);color:var(--sec);font-weight:600;}
.badge.kv{background:#dcfce7;color:#15803d;} .badge.err{background:#fee2e2;color:#991b1b;}

/* 按钮组 */
.btn{padding:8px 16px;border:none;border-radius:8px;cursor:pointer;color:#fff;font-weight:600;font-size:0.9rem;display:inline-flex;align-items:center;gap:6px;transition:0.2s;user-select:none;}
.btn:hover:not(:disabled){filter:brightness(1.08);transform:translateY(-1px);}
.btn:active:not(:disabled){transform:translateY(1px);}
.btn:disabled{opacity:0.6;cursor:not-allowed;filter:grayscale(0.5);}
.p{background:var(--p);} .r{background:var(--red);} .g{background:var(--green);} .w{background:var(--warn);} .s{background:var(--sec);}
.o{background:transparent;border:1px solid var(--brd);color:var(--txt);} .o:hover{background:var(--bg);}

/* 输入框 */
textarea{width:100%;height:100px;padding:12px;border:1px solid var(--brd);border-radius:10px;background:var(--bg);color:var(--txt);margin-bottom:12px;font-family:monospace;resize:vertical;}
.sch{width:100%;padding:10px 14px;border:1px solid var(--brd);border-radius:10px;background:var(--bg);color:var(--txt);font-size:0.95rem;}

/* 统计栏 */
.stats-bar{display:flex;gap:15px;flex-wrap:wrap;padding:12px;background:var(--bg);border-radius:10px;border:1px solid var(--brd);margin-bottom:16px;}
.stat-item{display:flex;flex-direction:column;}
.stat-lbl{font-size:0.75rem;color:var(--sec);}
.stat-val{font-size:1.1rem;font-weight:800;color:var(--txt);}

/* 筛选 Tabs */
.tabs{display:flex;gap:6px;margin-bottom:16px;overflow-x:auto;padding-bottom:2px;}
.tab{padding:6px 14px;border-radius:20px;border:1px solid var(--brd);background:var(--card);color:var(--sec);cursor:pointer;font-size:0.85rem;font-weight:600;white-space:nowrap;user-select:none;transition:0.2s;}
.tab:hover{border-color:var(--p);color:var(--p);}
.tab.active{background:var(--p);color:#fff;border-color:var(--p);}

/* 国旗图片样式 */
.flag-img{width:20px;height:15px;object-fit:cover;border-radius:2px;display:inline-block;vertical-align:text-bottom;margin-right:4px;box-shadow:0 1px 2px rgba(0,0,0,0.1);}

/* 列表网格 */
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:14px;}
.item{background:var(--card);border:1px solid var(--brd);border-radius:12px;padding:14px;position:relative;transition:all 0.2s;display:flex;flex-direction:column;gap:8px;}
.item:hover{border-color:var(--p);transform:translateY(-2px);box-shadow:var(--sd);}
.item.best{background:linear-gradient(145deg, var(--card), #f0fdf4);} 
@media(prefers-color-scheme:dark){.item.best{background:linear-gradient(145deg, var(--card), #064e3b);}}

/* 正在测速的呼吸灯效果 */
@keyframes pulse-yellow { 0%{box-shadow: 0 0 0 0 rgba(245, 158, 11, 0.7);} 70%{box-shadow: 0 0 0 6px rgba(245, 158, 11, 0);} 100%{box-shadow: 0 0 0 0 rgba(245, 158, 11, 0);} }
.item.testing-now{border-color:var(--warn); animation: pulse-yellow 1.5s infinite;}

.row-1{display:flex;justify-content:space-between;align-items:center;}
.ip{font-family:monospace;font-weight:700;font-size:1.05rem;color:var(--txt);cursor:pointer;border-bottom:1px dashed var(--brd);} 
.ip:hover{color:var(--p);border-bottom-color:var(--p);}
.act-btns{display:flex;gap:4px;}
.ibtn{width:28px;height:28px;border-radius:6px;border:none;background:transparent;color:var(--sec);cursor:pointer;display:flex;align-items:center;justify-content:center;font-size:1.1rem;transition:0.2s;}
.ibtn:hover{background:var(--bg);color:var(--p);} .ibtn.del:hover{background:#fee2e2;color:var(--red);}
.ibtn:disabled{opacity:0.5;cursor:wait;}

.row-2{display:flex;align-items:center;gap:6px;flex-wrap:wrap;min-height:24px;}
.tag{padding:3px 8px;border-radius:6px;font-size:0.8rem;font-weight:600;display:flex;align-items:center;gap:4px;transition:0.2s;}
.t-lat{color:#fff;} .t-lat.ok{background:var(--green);} .t-lat.mid{background:var(--warn);} .t-lat.bad{background:var(--red);}
.t-cnt{background:var(--bg);border:1px solid var(--brd);color:var(--txt);}
.t-type{background:#eff6ff;color:#1d4ed8;border:1px solid #dbeafe;}
@media(prefers-color-scheme:dark){.t-type{background:#1e3a8a;color:#bfdbfe;border:1px solid #172554;}}

.row-3{font-size:0.8rem;color:var(--sec);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;display:flex;align-items:center;gap:5px;}

/* 分页 */
.pager{display:flex;justify-content:center;align-items:center;gap:12px;margin-top:24px;}
.pg-btn{padding:6px 12px;border-radius:6px;border:1px solid var(--brd);background:var(--card);cursor:pointer;color:var(--txt);user-select:none;}
.pg-btn:disabled{opacity:0.4;cursor:default;}
.pg-info{font-size:0.9rem;color:var(--sec);}

/* 增强版进度条动画 */
.bar-box{width:100%;background:var(--brd);height:10px;border-radius:5px;margin-top:12px;overflow:hidden;display:none;position:relative;}
.bar-fill{
  height:100%; width:0; transition:width 0.2s ease-out;
  background:linear-gradient(45deg, var(--p) 25%, #60a5fa 25%, #60a5fa 50%, var(--p) 50%, var(--p) 75%, #60a5fa 75%, #60a5fa);
  background-size:20px 20px;
  animation:stripe 1s linear infinite;
  box-shadow: 0 0 10px var(--p);
}
@keyframes stripe{from{background-position:0 0}to{background-position:20px 0}}

/* 辅助 */
.spin{animation:s 0.8s linear infinite;width:14px;height:14px;border:2px solid currentColor;border-top-color:transparent;border-radius:50%;display:inline-block;}
@keyframes s{to{transform:rotate(360deg)}}

/* 弹窗 */
.modal{position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(0,0,0,0.5);z-index:99;display:none;justify-content:center;align-items:center;backdrop-filter:blur(3px);}
.modal.show{display:flex;}
.m-box{background:var(--card);width:90%;max-width:450px;border-radius:16px;padding:24px;box-shadow:0 10px 25px rgba(0,0,0,0.1);}
.toast{position:fixed;top:30px;left:50%;transform:translateX(-50%);background:rgba(0,0,0,0.85);color:#fff;padding:8px 16px;border-radius:20px;font-size:0.9rem;z-index:100;animation:up 0.3s;box-shadow:0 4px 12px rgba(0,0,0,0.15);}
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
  <!-- 统计面板 -->
  <div class="stats-bar">
    <div class="stat-item"><span class="stat-lbl">总节点</span><span class="stat-val" id="stTotal">-</span></div>
    <div class="stat-item"><span class="stat-lbl">有效</span><span class="stat-val" style="color:var(--green)" id="stOk">-</span></div>
    <div class="stat-item"><span class="stat-lbl">家宽</span><span class="stat-val" style="color:var(--p)" id="stHome">-</span></div>
    <div class="stat-item"><span class="stat-lbl">平均延迟</span><span class="stat-val" id="stAvg">-</span></div>
  </div>

  <div style="display:flex;gap:10px;margin-bottom:12px;">
    <input class="sch" id="sch" placeholder="🔍 搜索 IP / 国家 / ISP" oninput="onSearch()">
  </div>

  <!-- 分类筛选 -->
  <div class="tabs">
    <div class="tab active" onclick="setFilter('all', this)">全部</div>
    <div class="tab" onclick="setFilter('home', this)">🏠 家宽</div>
    <div class="tab" onclick="setFilter('center', this)">🏢 机房</div>
    <div class="tab" onclick="setFilter('fail', this)">❌ 失败</div>
  </div>

  <div style="display:flex;gap:10px;justify-content:space-between;margin-bottom:15px;align-items:center;">
    <div style="display:flex;gap:8px;">
        <button class="btn g" id="tBtn" onclick="runTest()"><span>⚡ 全量测速</span></button>
        <button class="btn r" id="cBtn" onclick="cleanBad()"><div class="spin" style="display:none"></div> <span>🧹 删无效</span></button>
    </div>
    <button class="btn o" onclick="init()">🔄 刷新</button>
  </div>
  
  <div class="bar-box" id="pBar"><div class="bar-fill" id="pFill"></div></div>
  <div class="grid" id="grid"></div>
  
  <!-- 分页控件 -->
  <div class="pager" id="pager" style="display:none">
    <button class="pg-btn" onclick="chPage(-1)" id="pgPrev">◀ 上一页</button>
    <span class="pg-info" id="pgTxt">1 / 1</span>
    <button class="pg-btn" onclick="chPage(1)" id="pgNext">下一页 ▶</button>
  </div>
</div>

<div id="modal" class="modal"><div class="m-box" id="mContent"></div></div>

<script>
const T='${TOKEN}', API='/api', IS_KV=${isKvBound};

// 全量国家代码中文映射
const FULL_CN_MAP = {
    'CN':'中国','HK':'香港','MO':'澳门','TW':'台湾','JP':'日本','KR':'韩国','SG':'新加坡','US':'美国',
    'GB':'英国','FR':'法国','DE':'德国','NL':'荷兰','RU':'俄罗斯','AU':'澳大利亚','CA':'加拿大',
    'MY':'马来西亚','TH':'泰国','VN':'越南','ID':'印尼','PH':'菲律宾','IN':'印度',
    'BR':'巴西','AR':'阿根廷','ZA':'南非','EG':'埃及','TR':'土耳其','SA':'沙特','AE':'阿联酋',
    'IT':'意大利','ES':'西班牙','PT':'葡萄牙','SE':'瑞典','NO':'挪威','DK':'丹麦','FI':'芬兰',
    'CH':'瑞士','AT':'奥地利','BE':'比利时','IE':'爱尔兰','PL':'波兰','CZ':'捷克','HU':'匈牙利',
    'UA':'乌克兰','IL':'以色列','IR':'伊朗','PK':'巴基斯坦','BD':'孟加拉','NP':'尼泊尔',
    'KZ':'哈萨克','UZ':'乌兹别克','KG':'吉尔吉斯','TJ':'塔吉克','MN':'蒙古',
    'MM':'缅甸','KH':'柬埔寨','LA':'老挝','BN':'文莱','LK':'斯里兰卡','MV':'马尔代夫',
    'KP':'朝鲜','KW':'科威特','QA':'卡塔尔','OM':'阿曼','BH':'巴林','LB':'黎巴嫩','JO':'约旦',
    'SY':'叙利亚','IQ':'伊拉克','YE':'也门','CY':'塞浦路斯','GR':'希腊','RO':'罗马尼亚',
    'BG':'保加利亚','RS':'塞尔维亚','HR':'克罗地亚','SI':'斯洛文尼亚','SK':'斯洛伐克',
    'EE':'爱沙尼亚','LV':'拉脱维亚','LT':'立陶宛','BY':'白俄罗斯','MD':'摩尔多瓦',
    'AZ':'阿塞拜疆','GE':'格鲁吉亚','AM':'亚美尼亚','AF':'阿富汗','DZ':'阿尔及利亚','MA':'摩洛哥',
    'TN':'突尼斯','LY':'利比亚','SD':'苏丹','ET':'埃塞俄比亚','KE':'肯尼亚','TZ':'坦桑尼亚',
    'UG':'乌干达','NG':'尼日利亚','GH':'加纳','CI':'科特迪瓦','SN':'塞内加尔','CM':'喀麦隆',
    'AO':'安哥拉','ZM':'赞比亚','ZW':'津巴布韦','MZ':'莫桑比克','MG':'马达加斯加','MU':'毛里求斯',
    'MX':'墨西哥','CL':'智利','CO':'哥伦比亚','PE':'秘鲁','VE':'委内瑞拉','EC':'厄瓜多尔',
    'BO':'玻利维亚','PY':'巴拉圭','UY':'乌拉圭','CU':'古巴','PA':'巴拿马','CR':'哥斯达黎加',
    'NZ':'新西兰','FJ':'斐济','PG':'巴布亚新几内亚','IS':'冰岛','LU':'卢森堡','MC':'摩纳哥',
    'MT':'马耳他','LI':'列支敦士登','AD':'安道尔','SM':'圣马力诺','VA':'梵蒂冈'
};

let allNodes=[];
let viewNodes=[];
let curFilter='all';
let curPage=1;
const pageSize=24;

async function init(){
  const g=document.getElementById('grid');
  if(!g.innerHTML) g.innerHTML='<div style="padding:40px;text-align:center;color:var(--sec)"><div class="spin" style="width:24px;height:24px;margin-bottom:10px"></div><br>加载数据中...</div>';
  try{
    const res=await fetch(\`\${API}/list?token=\${T}&t=\${Date.now()}\`);
    const d=await res.json();
    const b=document.getElementById('kvStatus');
    if(d.source==='kv'){b.className='badge kv';b.innerText='KV 正常';}
    else if(d.source==='system'){b.className='badge err';b.innerText='无 KV';document.getElementById('addBtn').disabled=true;}
    else{b.className='badge';b.innerText='KV 为空';}
    allNodes=d.nodes||[];
    applyFilter();
  }catch(e){g.innerHTML='<div style="color:var(--red);text-align:center">加载失败</div>';}
}

// 获取国旗图片的 HTML
function getFlag(code) {
  if(!code) return '';
  const c = code.toLowerCase();
  return \`<img src="https://flagcdn.com/24x18/\${c}.png" class="flag-img" loading="lazy" alt="\${code}">\`;
}

function getCnName(code){
  if(!code) return '未知地区';
  const c = code.toUpperCase();
  const name = FULL_CN_MAP[c] || c;
  const flag = getFlag(c);
  return \`\${flag} \${name}\`;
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

  // 排序：有效的靠前 -> 家宽靠前 -> 延迟低靠前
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

// 辅助：生成标签HTML，用于即时更新
function renderNodeTags(n) {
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
    const idStr = n.ip.replace(/[^a-zA-Z0-9]/g,'');
    const id='n-'+idStr;
    const isHome = n.info?.type==='home';
    const tags = renderNodeTags(n);

    const div=document.createElement('div');
    div.className=\`item \${isHome?'best':''}\`;
    div.id=id;
    div.innerHTML=\`
      <div class="row-1">
        <span class="ip" title="点击复制" onclick="copyIp('\${n.ip}')">\${n.ip}</span>
        <div class="act-btns">
          <button class="ibtn" id="btn-t-\${idStr}" onclick="testOne('\${n.ip}')" title="单独测速">⚡</button>
          <button class="ibtn del" onclick="del('\${n.ip}')" title="删除">×</button>
        </div>
      </div>
      <div class="row-2" id="tags-\${idStr}">\${tags}</div>
      <div class="row-3" id="isp-\${idStr}" title="\${n.info?.isp||''}">🏢 \${n.info?.isp||'未知 ISP'}</div>
    \`;
    g.appendChild(div);
  });
}

function chPage(d){ curPage+=d; renderPage(); }

// 复制功能
function copyIp(txt){
    navigator.clipboard.writeText(txt).then(()=>toast('已复制: '+txt));
}

// 单测逻辑 - 即时反馈版
async function testOne(ip){
  const idStr = ip.replace(/[^a-zA-Z0-9]/g,'');
  const tagEl = document.getElementById('tags-'+idStr);
  const btnEl = document.getElementById('btn-t-'+idStr);
  const card = document.getElementById('n-'+idStr);
  
  // Visual Start
  if(tagEl) tagEl.innerHTML='<span class="tag" style="color:var(--p)"><div class="spin" style="width:12px;height:12px;"></div> 测试中...</span>';
  if(btnEl) { btnEl.disabled=true; btnEl.innerHTML='<div class="spin" style="width:12px;height:12px;"></div>'; }
  if(card) card.classList.add('testing-now');
  
  try{
    const r = await fetch(\`\${API}/test-single?token=\${T}&ip=\${ip}&t=\${Date.now()}\`).then(res=>res.json());
    const idx = allNodes.findIndex(n=>n.ip===ip);
    if(idx!==-1){
      if(r.success){
        allNodes[idx]={...allNodes[idx], lat:r.latency, fails:0, info:{country:r.country, isp:r.isp, type:r.type}};
      }else{
        allNodes[idx].lat=-1; allNodes[idx].fails=(allNodes[idx].fails||0)+1;
      }
      // 即时更新 DOM，不重新渲染整个列表，体验更好
      if(tagEl) tagEl.innerHTML = renderNodeTags(allNodes[idx]);
      if(document.getElementById('isp-'+idStr)) document.getElementById('isp-'+idStr).innerText = '🏢 '+(allNodes[idx].info?.isp||'未知 ISP');
      
      // 异步同步数据
      sync();
    }
  }catch(e){ 
    if(tagEl) tagEl.innerHTML='<span class="tag t-lat bad">Error</span>'; 
  } finally {
      if(btnEl) { btnEl.disabled=false; btnEl.innerHTML='⚡'; }
      if(card) card.classList.remove('testing-now');
  }
}

// 批量测速 - 强交互动画版
async function runTest(){
  if(!allNodes.length) return toast('无节点');
  
  const btn = document.getElementById('tBtn');
  const bar = document.getElementById('pBar');
  const fill = document.getElementById('pFill');
  
  // UI 进入测速状态
  btn.disabled = true;
  bar.style.display = 'block';
  fill.style.width = '0%';
  
  const q = [...allNodes]; // 复制队列
  const total=q.length;
  let done=0;
  
  // 并发数控制
  const worker = async()=>{
    while(q.length){
      const n=q.shift();
      const idStr = n.ip.replace(/[^a-zA-Z0-9]/g,'');
      const tagEl = document.getElementById('tags-'+idStr);
      const card = document.getElementById('n-'+idStr);
      
      // 1. 立即改变卡片状态 (视觉反馈)
      if(card) card.classList.add('testing-now');
      if(tagEl) tagEl.innerHTML='<span class="tag" style="color:var(--p)"><div class="spin" style="width:12px;height:12px;margin-right:4px"></div> 测速中</span>';

      // 2. 发起请求
      try{
        const r=await fetch(\`\${API}/test-single?token=\${T}&ip=\${n.ip}\`).then(j=>j.json());
        
        // 3. 更新内存数据
        const realIdx = allNodes.findIndex(x=>x.ip===n.ip);
        if(realIdx!==-1){
            if(r.success){
              allNodes[realIdx].lat=r.latency; 
              allNodes[realIdx].fails=0; 
              allNodes[realIdx].info={country:r.country, isp:r.isp, type:r.type};
            }else{
              allNodes[realIdx].lat=-1; 
              allNodes[realIdx].fails=(allNodes[realIdx].fails||0)+1;
            }
            // 4. ***关键***：立即更新该卡片的DOM，不等待整体刷新
            if(tagEl) tagEl.innerHTML = renderNodeTags(allNodes[realIdx]);
            if(document.getElementById('isp-'+idStr)) document.getElementById('isp-'+idStr).innerText = '🏢 '+(allNodes[realIdx].info?.isp||'未知 ISP');
        }
      }catch(e){}
      
      // 5. 移除动画，更新总进度条
      if(card) card.classList.remove('testing-now');
      done++;
      btn.innerHTML = \`<div class="spin" style="width:12px;height:12px;"></div> <span>\${done} / \${total}</span>\`;
      fill.style.width = ((done/total)*100).toFixed(1)+'%';
    }
  };

  // 3个并发线程
  await Promise.all([worker(),worker(),worker()]);
  
  // 6. 收尾
  await sync();
  toast('全量测速完成');
  
  // 恢复状态，重新排序列表（因为延迟变了，顺序可能要变）
  btn.disabled = false;
  btn.innerHTML = '<span>⚡ 全量测速</span>';
  setTimeout(()=>{ 
      bar.style.display='none'; 
      applyFilter(); // 最后再做一次大重排
  }, 1200);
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
  applyFilter(); // 立即在UI移除
  await fetch(\`\${API}/del?token=\${T}\`,{method:'POST',body:JSON.stringify({ip})});
}

async function sync(){ await fetch(\`\${API}/update-all?token=\${T}\`,{method:'POST',body:JSON.stringify({nodes:allNodes})}); }

// 工具UI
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
