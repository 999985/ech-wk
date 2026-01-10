# ECHWorkers - High Performance WebSocket Proxy

ECHWorkers 是一个高性能的 WebSocket 代理系统，专为极致速度和抗封锁设计。采用 Client-Edge-Origin 架构，结合了 Cloudflare Workers 的全球边缘网络和自定义的高效二进制协议。

## 🚀 核心特性

- **0-RTT 建连**: 客户端内置连接池 (Connection Pool) 和 Worker 端的 TCP_NODELAY 优化，实现毫秒级响应。
- **抗封锁 (Anti-Censorship)**: 支持 ECH (Encrypted Client Hello) 技术，有效防御 SNI 阻断。
- **自定义二进制协议**: Worker 端采用类似 VLESS 的轻量级二进制协议直连后端，消除了 SOCKS5 的握手延迟，CPU 占用极低。
- **智能优选**: Python GUI 客户端内置智能选路算法，自动寻找最快的 Cloudflare 入口 IP。
- **回国分流**: 自动识别中国 IP，国内流量直连，节省带宽。

## 🛠️ 部署指南

### 1. 服务端 (Cloudflare Worker)

1.  登录 Cloudflare Dashboard，创建一个新的 Worker。
2.  将 `worker.js` 的内容复制到 Worker 编辑器中。
3.  **关键配置**: 修改 `worker.js` 顶部的 `CONFIG` 对象，填入你的后端节点信息：
    ```javascript
    const CONFIG = {
      identity: 'your-uuid',       // 访问标识 (UUID)
      nodeIp: '1.2.3.4',           // 后端节点 IP
      nodePort: 55084,             // 后端节点端口
      accessCode: '1'              // 连接暗号 (对应客户端 Token)
    };
    ```
4.  保存并部署。

### 2. 客户端 (Windows)

1.  下载最新版本的 `ECHClient.exe` (GUI) 和 `ech-workers.exe` (核心)。
2.  确保这两个文件在同一目录下。
3.  运行 `ECHClient.exe`。
4.  在配置界面填入你的 Worker 域名 (例如 `my-proxy.worker.dev`) 和 Token。
5.  点击“运行状态”页面的大按钮启动。

## 🏗️ 源码构建

如果你想自己编译本项目：

### 核心 (Go)

需要 Go 1.20+ 环境。

```bash
go mod tidy
go build -ldflags "-s -w" -o ech-workers.exe main.go
```

### GUI (Python)

需要 Python 3.8+ 和 PyInstaller。

```bash
pip install pyinstaller PyQt5
pyinstaller --noconfirm --onefile --windowed --icon=icon.ico --name "ECHClient" --add-data "config.json;." main.py
```

## ⚠️ 注意事项

- 本项目仅供学习和技术研究使用。
- Worker 的 `nodeIp` 建议使用开启了 BBR 加速的服务器，以获得最佳视频体验。

复刻于https://github.com/byJoey/ech-wk

