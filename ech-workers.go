package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ======================== 全局参数与配置 ========================

var (
	listenAddr  string
	serverAddr  string
	serverIP    string
	token       string
	dnsServer   string
	echDomain   string
	routingMode string

	// ECH 相关缓存
	echListMu    sync.RWMutex
	echList      []byte
	lastECHFetch time.Time

	// 优化1: WebSocket 连接池
	// 缓冲设为 20，应对突发流量（如网页并发加载图片）
	connPool = make(chan *websocket.Conn, 20)

	// 内存池：复用 32KB 缓冲区
	bufPool = sync.Pool{
		New: func() interface{} {
			return make([]byte, 32*1024)
		},
	}

	// 中国 IP 列表
	chinaIPRangesMu sync.RWMutex
	chinaIPRanges   []ipRange
)

type ipRange struct {
	start uint32
	end   uint32
}

// ======================== UDP Session Management ========================

type udpSession struct {
	wsConn     *websocket.Conn
	lastActive time.Time
	mu         sync.Mutex
}

var (
	// map[SourceAddr_DestinationAddr]*udpSession
	// Key format: "ClientIP:ClientPort_TargetIP:TargetPort"
	udpSessions   = make(map[string]*udpSession)
	udpSessionsMu sync.RWMutex
	udpPacketConn *net.UDPConn
	udpListenAddr *net.UDPAddr
)

func init() {
	flag.StringVar(&listenAddr, "l", "127.0.0.1:30000", "本地监听地址")
	flag.StringVar(&serverAddr, "f", "", "Worker 地址 (例如: my.worker.dev:443)")
	flag.StringVar(&serverIP, "ip", "", "指定 Worker IP (可选，用于优选 IP)")
	flag.StringVar(&token, "token", "1", "暗号数字 (Subprotocol)")
	flag.StringVar(&dnsServer, "dns", "https://dns.alidns.com/dns-query", "默认 DoH 接口")
	flag.StringVar(&echDomain, "ech", "cloudflare-ech.com", "ECH 域名")
	flag.StringVar(&routingMode, "routing", "bypass_cn", "分流模式: global, bypass_cn, none")
}

func main() {
	flag.Parse()

	if serverAddr == "" {
		log.Fatal("必须指定服务端地址 -f\n示例: ./client -f my.worker.dev:443 -token 1")
	}

	// 初始化资源
	log.Printf("[启动] 正在初始化 ECH 配置...")
	if err := prepareECH(); err != nil {
		log.Printf("[警告] 初始获取 ECH 失败，将在连接时重试: %v", err)
	}

	// 启动后台任务
	go startECHAutoRefresh()

	// 优化1: 启动连接池维护协程
	go maintainConnectionPool()

	if routingMode == "bypass_cn" {
		log.Printf("[启动] 正在检查/下载中国 IP 列表...")
		if err := checkAndLoadIPLists(); err != nil {
			log.Printf("[警告] IP 列表加载失败: %v", err)
		} else {
			log.Printf("[启动] IP 列表加载完成")
		}
	}

	// 启动 UDP Relay
	go func() {
		if err := startUDPRelay(); err != nil {
			log.Printf("[警告] UDP Relay 启动失败: %v", err)
		}
	}()

	runProxyServer(listenAddr)
}

// ======================== 连接池逻辑 (核心优化) ========================

// maintainConnectionPool 负责在后台默默建立连接并塞入池子
func maintainConnectionPool() {
	log.Println("[池化] 连接池预热系统已启动")
	for {
		// 如果池子未满，且当前看起来需要连接
		if len(connPool) < cap(connPool) {
			// 并发建立连接，加快填充速度
			go func() {
				// 这里的重试设为 1，因为是在后台预热，失败了也没关系，下一轮循环会继续
				wsConn, err := dialWebSocketWithECH(1)
				if err == nil {
					select {
					case connPool <- wsConn:
						// 成功入池
					default:
						// 池子刚才可能满了，关闭连接防止泄漏
						wsConn.Close()
					}
				}
			}()
			// 稍微控制一下频率，避免瞬间发起太多 DNS/TCP 请求被系统限制
			time.Sleep(100 * time.Millisecond)
		} else {
			// 池子满了，休息一会
			time.Sleep(1 * time.Second)
		}
	}
}

// ======================== 核心隧道逻辑 (高性能版) ========================

func handleTunnel(conn net.Conn, target, clientAddr string, mode int, firstFrame string) error {
	targetHost, _, _ := net.SplitHostPort(target)
	if targetHost == "" {
		targetHost = target
	}

	// 优化3: 分流检查 (已移除 DNS 解析)
	if shouldBypassProxy(targetHost) {
		log.Printf("[直连] %s -> %s (直连)", clientAddr, target)
		return handleDirectConnection(conn, target, clientAddr, mode, firstFrame)
	}

	// 优化4: 激进的 TCP 参数调整 (针对本地连接)
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		tcpConn.SetNoDelay(true)
		tcpConn.SetKeepAlive(true)
		tcpConn.SetReadBuffer(64 * 1024)  // 增大读缓冲
		tcpConn.SetWriteBuffer(64 * 1024) // 增大写缓冲
	}

	// === 优化2: 从连接池获取连接 ===
	var wsConn *websocket.Conn
	var err error

	// 尝试非阻塞获取
	select {
	case wsConn = <-connPool:
		// 命中缓存！零延迟。
	default:
		// 缓存未命中（池子空了），不得不现场连接
		wsConn, err = dialWebSocketWithECH(3)
		if err != nil {
			sendErrorResponse(conn, mode)
			return err
		}
	}
	defer wsConn.Close()
	// =================================

	// 1. 发送 CONNECT 指令
	// 注意：如果从池子里拿出来的连接已经断了（比如服务器超时关闭），这里的 Write 会失败
	connectMsg := fmt.Sprintf("CONNECT:%s|%s", target, firstFrame)
	if err := wsConn.WriteMessage(websocket.TextMessage, []byte(connectMsg)); err != nil {
		// 写入失败，说明连接已死。由于我们已经从池里取出来了，它会被 defer Close。
		// 这里可以做一个补救：尝试重新连接一次（降级处理）
		log.Printf("[池化] 缓存连接失效，正在重连: %v", err)
		wsConn.Close() // 关掉旧的
		wsConn, err = dialWebSocketWithECH(3)
		if err != nil {
			sendErrorResponse(conn, mode)
			return err
		}
		// 重试发送
		if err := wsConn.WriteMessage(websocket.TextMessage, []byte(connectMsg)); err != nil {
			return err
		}
	}

	// 2. 等待 Worker 回复 CONNECTED
	// 设置一个较短的超时，防止假死
	wsConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, msg, err := wsConn.ReadMessage()
	wsConn.SetReadDeadline(time.Time{}) // 重置超时

	if err != nil || string(msg) != "CONNECTED" {
		// 握手失败
		return fmt.Errorf("握手失败: %v", err)
	}

	sendSuccessResponse(conn, mode)

	log.Printf("[代理] %s -> %s (隧道建立)", clientAddr, target)

	// 3. 高性能双向转发
	done := make(chan struct{}, 2)

	// 上行：本地 -> Worker
	// 优化: 1对1模型下，只有一个协程写 WebSocket，不需要锁
	go func() {
		defer func() { done <- struct{}{} }()
		buf := bufPool.Get().([]byte)
		defer bufPool.Put(buf)

		for {
			conn.SetReadDeadline(time.Now().Add(300 * time.Second))
			n, err := conn.Read(buf)
			if n > 0 {
				// 直接写入，无锁
				err := wsConn.WriteMessage(websocket.BinaryMessage, buf[:n])
				if err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()

	// 下行：Worker -> 本地
	go func() {
		defer func() { done <- struct{}{} }()
		for {
			mt, msg, err := wsConn.ReadMessage()
			if err != nil {
				return
			}
			if mt == websocket.BinaryMessage || mt == websocket.TextMessage {
				if _, err := conn.Write(msg); err != nil {
					return
				}
			}
		}
	}()

	<-done
	return nil
}

// ======================== 协议处理 (SOCKS5/HTTP) ========================

func runProxyServer(addr string) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("监听失败: %v", err)
	}
	log.Printf("[代理] 服务器就绪: %s", addr)
	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

	buf := make([]byte, 1)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(buf)
	if err != nil || n == 0 {
		return
	}
	conn.SetReadDeadline(time.Time{})

	if buf[0] == 0x05 {
		handleSOCKS5(conn, conn.RemoteAddr().String(), buf[0])
	} else {
		handleHTTP(conn, conn.RemoteAddr().String(), buf[0])
	}
}

func handleSOCKS5(conn net.Conn, clientAddr string, firstByte byte) {
	nMethodsBuf := make([]byte, 1)
	if _, err := io.ReadFull(conn, nMethodsBuf); err != nil {
		return
	}
	methods := make([]byte, int(nMethodsBuf[0]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return
	}
	conn.Write([]byte{0x05, 0x00})

	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return
	}

	var target string
	switch header[3] {
	case 0x01: // IPv4
		buf := make([]byte, 4)
		io.ReadFull(conn, buf)
		target = net.IP(buf).String()
	case 0x03: // Domain
		buf := make([]byte, 1)
		io.ReadFull(conn, buf)
		domainLen := int(buf[0])
		domainBuf := make([]byte, domainLen)
		io.ReadFull(conn, domainBuf)
		target = string(domainBuf)
	case 0x04: // IPv6
		buf := make([]byte, 16)
		io.ReadFull(conn, buf)
		target = net.IP(buf).String()
	}

	portBuf := make([]byte, 2)
	io.ReadFull(conn, portBuf)
	port := int(portBuf[0])<<8 | int(portBuf[1])
	target = fmt.Sprintf("%s:%d", target, port)

	// Check Command
	if header[1] == 0x03 { // UDP ASSOCIATE
		handleSOCKS5UDP(conn)
		return
	}

	if header[1] != 0x01 { // CONNECT
		// Only CONNECT and UDP ASSOCIATE supported
		return
	}

	handleTunnel(conn, target, clientAddr, 1, "")
}

// ======================== UDP Relay Logic ========================

func startUDPRelay() error {
	addr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0") // Random port
	if err != nil {
		return fmt.Errorf("ResolveUDPAddr failed: %v", err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return fmt.Errorf("ListenUDP failed: %v", err)
	}

	// Assign to globals
	udpPacketConn = conn
	udpListenAddr = conn.LocalAddr().(*net.UDPAddr)
	log.Printf("[UDP] Relay server successfully started at %s", udpListenAddr.String())

	go func() {
		defer conn.Close()
		buf := make([]byte, 65535)
		for {
			n, clientAddr, err := conn.ReadFromUDP(buf)
			if err != nil {
				log.Printf("[UDP] ReadLoop Error: %v", err)
				return
			}
			go handleUDPPacket(clientAddr, buf[:n])
		}
	}()
	return nil
}

func handleSOCKS5UDP(conn net.Conn) {
	if udpListenAddr == nil {
		log.Printf("[错误] UDP Relay 未就绪或启动失败，无法处理请求")
		conn.Close()
		return
	}

	// Reply with the address of our UDP relay
	// SOCKS5 Reply: VER REP RSV ATYP BND.ADDR BND.PORT
	// 0x05 0x00 0x00 0x01 <IP> <Port>
	ip := udpListenAddr.IP.To4()
	port := udpListenAddr.Port
	resp := []byte{0x05, 0x00, 0x00, 0x01}
	resp = append(resp, ip...)
	resp = append(resp, byte(port>>8), byte(port&0xff))
	if _, err := conn.Write(resp); err != nil {
		log.Printf("[错误] 发送 UDP 握手回复失败: %v", err)
		return
	}

	log.Printf("[UDP] 建立关联: 客户 %s <-> Relay %s", conn.RemoteAddr(), udpListenAddr)

	// Hold the TCP connection. If it closes, we should clean up UDP sessions.
	// For simplicity in this v1, we just hold it.
	io.Copy(io.Discard, conn)
}

func handleUDPPacket(clientAddr *net.UDPAddr, data []byte) {
	// Parse SOCKS5 UDP Header from the packet payload
	// +----+------+------+----------+----------+----------+
	// |RSV | FRAG | ATYP | DST.ADDR | DST.PORT |   DATA   |
	// +----+------+------+----------+----------+----------+
	// | 2  |  1   |  1   | Variable |    2     | Variable |
	// +----+------+------+----------+----------+----------+

	if len(data) < 10 {
		return
	}
	// RSV (2) + FRAG (1)
	if data[0] != 0 || data[1] != 0 || data[2] != 0 {
		return // No fragmentation support
	}

	var targetHost string
	var offset int

	switch data[3] {
	case 0x01: // IPv4
		targetHost = net.IP(data[4:8]).String()
		offset = 8
	case 0x03: // Domain
		l := int(data[4])
		targetHost = string(data[5 : 5+l])
		offset = 5 + l
	case 0x04: // IPv6
		targetHost = net.IP(data[4:20]).String()
		offset = 20
	default:
		return
	}

	targetPort := int(data[offset])<<8 | int(data[offset+1])
	offset += 2
	payload := data[offset:]
	target := fmt.Sprintf("%s:%d", targetHost, targetPort)

	// Session Key: ClientAddr maps to the target?
	// Actually, SOCKS5 UDP is stateless, but we need to map the "Client <-> Target" flow
	// to a specific WebSocket connection to the Worker.
	// Unique session key: ClientIP:ClientPort + TargetHost:TargetPort
	sessionKey := clientAddr.String() + "_" + target

	udpSessionsMu.RLock()
	sess, exists := udpSessions[sessionKey]
	udpSessionsMu.RUnlock()

	if !exists {
		// Create new WebSocket connection for this UDP flow
		wsConn, err := dialWebSocketWithECH(3) // Reuse existing dialer
		if err != nil {
			log.Printf("[UDP] Dial error for %s: %v", target, err)
			return
		}

		// Init Handshake for UDP
		// Command: UDP:targetHost:targetPort|
		handshake := fmt.Sprintf("UDP:%s|", target)
		if err := wsConn.WriteMessage(websocket.TextMessage, []byte(handshake)); err != nil {
			wsConn.Close()
			return
		}

		// Wait for CONNECTED
		_, msg, err := wsConn.ReadMessage()
		if err != nil || string(msg) != "CONNECTED" {
			wsConn.Close()
			return
		}

		sess = &udpSession{
			wsConn:     wsConn,
			lastActive: time.Now(),
		}

		udpSessionsMu.Lock()
		udpSessions[sessionKey] = sess
		udpSessionsMu.Unlock()

		// Start downstream reader (Worker -> Local UDP)
		go func() {
			defer func() {
				udpSessionsMu.Lock()
				delete(udpSessions, sessionKey)
				udpSessionsMu.Unlock()
				sess.wsConn.Close()
			}()

			for {
				sess.wsConn.SetReadDeadline(time.Now().Add(60 * time.Second))
				_, msg, err := sess.wsConn.ReadMessage()
				if err != nil {
					return
				}
				sess.lastActive = time.Now()

				// Encapsulate back to SOCKS5 UDP header and send to client
				// Header: RSV(2) FRAG(1) ATYP(1) ADDR... PORT(2) DATA
				// We can just spoof the source address as the target address (standard SOCKS5 behavior)
				// But we need to reconstruct the header based on 'target' string

				// Construction
				var pkt []byte
				pkt = append(pkt, 0, 0, 0) // RSV, FRAG

				// Address type parsing from 'target' string
				host, portStr, _ := net.SplitHostPort(target)
				p, _ := net.LookupPort("tcp", portStr) // Just to parse int

				ip := net.ParseIP(host)
				if ip != nil {
					if ip4 := ip.To4(); ip4 != nil {
						pkt = append(pkt, 0x01)
						pkt = append(pkt, ip4...)
					} else {
						pkt = append(pkt, 0x04)
						pkt = append(pkt, ip...)
					}
				} else {
					pkt = append(pkt, 0x03)
					pkt = append(pkt, byte(len(host)))
					pkt = append(pkt, []byte(host)...)
				}
				pkt = append(pkt, byte(p>>8), byte(p&0xff))
				pkt = append(pkt, msg...) // Payload

				udpPacketConn.WriteToUDP(pkt, clientAddr)
			}
		}()
		log.Printf("[UDP] Session started: %s -> %s", clientAddr, target)
	}

	// Forward packet to Worker via WebSocket
	sess.mu.Lock()
	err := sess.wsConn.WriteMessage(websocket.BinaryMessage, payload)
	sess.mu.Unlock()
	if err != nil {
		// If write fails, close session
		sess.wsConn.Close()
		udpSessionsMu.Lock()
		delete(udpSessions, sessionKey)
		udpSessionsMu.Unlock()
	} else {
		sess.lastActive = time.Now()
	} // No trailing bracket here, will check context
}

func handleHTTP(conn net.Conn, clientAddr string, firstByte byte) {
	reader := bufio.NewReader(io.MultiReader(strings.NewReader(string(firstByte)), conn))
	req, err := http.ReadRequest(reader)
	if err != nil {
		return
	}

	target := req.Host
	if !strings.Contains(target, ":") {
		target += ":80"
	}

	if req.Method == "CONNECT" {
		handleTunnel(conn, target, clientAddr, 2, "")
	} else {
		var buf bytes.Buffer
		req.Write(&buf)
		handleTunnel(conn, target, clientAddr, 3, buf.String())
	}
}

// ======================== 直连与辅助 ========================

func handleDirectConnection(conn net.Conn, target, clientAddr string, mode int, firstFrame string) error {
	// 直连也要优化 TCP
	targetConn, err := net.DialTimeout("tcp", target, 5*time.Second)
	if err != nil {
		sendErrorResponse(conn, mode)
		return err
	}

	// 优化4: 直连 TCP 调优
	if tConn, ok := targetConn.(*net.TCPConn); ok {
		tConn.SetNoDelay(true)
		tConn.SetReadBuffer(64 * 1024)
		tConn.SetWriteBuffer(64 * 1024)
	}
	defer targetConn.Close()

	sendSuccessResponse(conn, mode)

	if firstFrame != "" {
		targetConn.Write([]byte(firstFrame))
	}

	done := make(chan struct{}, 2)
	go func() { io.Copy(targetConn, conn); done <- struct{}{} }()
	go func() { io.Copy(conn, targetConn); done <- struct{}{} }()
	<-done
	return nil
}

func sendErrorResponse(conn net.Conn, mode int) {
	if mode == 1 {
		conn.Write([]byte{0x05, 0x04, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	} else {
		conn.Write([]byte("HTTP/1.1 502 Bad Gateway\r\n\r\n"))
	}
}

func sendSuccessResponse(conn net.Conn, mode int) {
	if mode == 1 {
		conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	} else if mode == 2 {
		conn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
	}
}

// ======================== ECH, 分流 (优化版) ========================

func shouldBypassProxy(target string) bool {
	if routingMode == "none" {
		return true
	}
	if routingMode == "global" {
		return false
	}
	if routingMode == "bypass_cn" {
		// Strip port if present
		host, _, err := net.SplitHostPort(target)
		if err != nil {
			host = target // fallback
		}

		// 1. If it's an IP, check directly
		if ip := net.ParseIP(host); ip != nil {
			return isChinaIP(host)
		}

		// 2. If it's a domain, resolve it to IP
		// User requirement: Strict usage of chn_ip.txt
		// Warning: Local DNS resolution might be slow or polluted
		ips, err := net.LookupIP(host)
		if err != nil {
			// Resolution failed (likely blocked or network issue), use proxy
			return false
		}

		// Check if any of the resolved IPs are in China
		for _, ip := range ips {
			if isChinaIP(ip.String()) {
				return true
			}
		}

		// Resolved to foreign IP -> Proxy
		return false
	}
	return false
}

func prepareECH() error {
	dohServers := []string{
		dnsServer,
		"https://dns.pub/dns-query",
		"https://doh.360.cn/dns-query",
	}
	var lastErr error
	for _, ds := range dohServers {
		echBase64, err := queryHTTPSRecord(echDomain, ds)
		if err == nil && echBase64 != "" {
			raw, err := base64.StdEncoding.DecodeString(echBase64)
			if err == nil {
				echListMu.Lock()
				echList = raw
				lastECHFetch = time.Now()
				echListMu.Unlock()
				log.Printf("[ECH] 成功更新来自: %s", ds)
				return nil
			}
		}
		lastErr = err
	}
	return lastErr
}

func getECHList() ([]byte, error) {
	echListMu.RLock()
	if len(echList) > 0 {
		data := echList
		echListMu.RUnlock()
		return data, nil
	}
	echListMu.RUnlock()
	if err := prepareECH(); err != nil {
		return nil, err
	}
	echListMu.RLock()
	defer echListMu.RUnlock()
	return echList, nil
}

func startECHAutoRefresh() {
	ticker := time.NewTicker(55 * time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		if err := prepareECH(); err != nil {
			log.Printf("[ECH] 后台刷新失败: %v", err)
		}
	}
}

// ======================== 基础工具函数 ========================

func dialWebSocketWithECH(maxRetries int) (*websocket.Conn, error) {
	host, port, path, err := parseServerAddr(serverAddr)
	if err != nil {
		return nil, err
	}
	wsURL := fmt.Sprintf("wss://%s:%s%s", host, port, path)

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if attempt > 1 {
			time.Sleep(200 * time.Millisecond) // 失败重试间隔缩短
		}
		echBytes, err := getECHList()
		if err != nil {
			refreshECH()
			continue
		}
		tlsCfg, _ := buildTLSConfigWithECH(host, echBytes)

		dialer := websocket.Dialer{
			TLSClientConfig:  tlsCfg,
			HandshakeTimeout: 5 * time.Second, // 缩短超时时间，快速失败
			ReadBufferSize:   64 * 1024,
			WriteBufferSize:  64 * 1024,
			Subprotocols:     []string{token},
		}

		if serverIP != "" {
			dialer.NetDial = func(network, address string) (net.Conn, error) {
				tAddr := serverIP
				if !strings.Contains(tAddr, ":") {
					tAddr = net.JoinHostPort(serverIP, port)
				}
				// 优化4: 到 Worker 的连接也进行 TCP 调优
				conn, err := net.DialTimeout(network, tAddr, 5*time.Second)
				if err == nil {
					if tcpConn, ok := conn.(*net.TCPConn); ok {
						tcpConn.SetNoDelay(true)
						tcpConn.SetReadBuffer(64 * 1024)
						tcpConn.SetWriteBuffer(64 * 1024)
					}
				}
				return conn, err
			}
		}

		wsConn, _, dialErr := dialer.Dial(wsURL, nil)
		if dialErr != nil {
			if strings.Contains(dialErr.Error(), "ECH") || strings.Contains(dialErr.Error(), "handshake") {
				_ = prepareECH()
			}
			continue
		}
		return wsConn, nil
	}
	return nil, errors.New("连接超时")
}

func parseServerAddr(addr string) (host, port, path string, err error) {
	path = "/"
	if idx := strings.Index(addr, "/"); idx != -1 {
		path = addr[idx:]
		addr = addr[:idx]
	}
	host, port, err = net.SplitHostPort(addr)
	return
}

func queryHTTPSRecord(domain, dnsServer string) (string, error) {
	u, _ := url.Parse(dnsServer)
	dnsQuery := append([]byte{0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0}, buildQName(domain)...)
	dnsQuery = append(dnsQuery, 0, 65, 0, 1)

	q := u.Query()
	q.Set("dns", base64.RawURLEncoding.EncodeToString(dnsQuery))
	u.RawQuery = q.Encode()

	req, _ := http.NewRequest("GET", u.String(), nil)
	req.Header.Set("Accept", "application/dns-message")

	client := &http.Client{Timeout: 3 * time.Second} // DNS 查询超时缩短
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	return parseHTTPSRecord(body), nil
}

func parseHTTPSRecord(data []byte) string {
	for i := 0; i < len(data)-4; i++ {
		if data[i] == 0x00 && data[i+1] == 0x05 {
			ln := int(binary.BigEndian.Uint16(data[i+2 : i+4]))
			if i+4+ln <= len(data) {
				return base64.StdEncoding.EncodeToString(data[i+4 : i+4+ln])
			}
		}
	}
	return ""
}

func buildQName(domain string) []byte {
	var buf []byte
	for _, part := range strings.Split(domain, ".") {
		buf = append(buf, byte(len(part)))
		buf = append(buf, part...)
	}
	return append(buf, 0)
}

func buildTLSConfigWithECH(serverName string, echList []byte) (*tls.Config, error) {
	roots, _ := x509.SystemCertPool()
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: serverName,
		RootCAs:    roots,
	}
	val := reflect.ValueOf(cfg).Elem()
	f := val.FieldByName("EncryptedClientHelloConfigList")
	if f.IsValid() && f.CanSet() {
		f.Set(reflect.ValueOf(echList))
	}
	f2 := val.FieldByName("EncryptedClientHelloRejectionVerify")
	if f2.IsValid() && f2.CanSet() {
		rejectionFunc := func(cs tls.ConnectionState) error { return errors.New("ECH 被拒绝") }
		f2.Set(reflect.ValueOf(rejectionFunc))
	}
	return cfg, nil
}

func refreshECH() { _ = prepareECH() }

// ======================== 中国 IP 列表逻辑 ========================

func isChinaIP(ipStr string) bool {
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		val := binary.BigEndian.Uint32(ip4)
		chinaIPRangesMu.RLock()
		defer chinaIPRangesMu.RUnlock()
		l, r := 0, len(chinaIPRanges)
		for l < r {
			mid := (l + r) / 2
			if val < chinaIPRanges[mid].start {
				r = mid
			} else if val > chinaIPRanges[mid].end {
				l = mid + 1
			} else {
				return true
			}
		}
		return false
	}
	return false
}

func checkAndLoadIPLists() error {
	const ipv4Url = "https://raw.githubusercontent.com/mayaxcn/china-ip-list/refs/heads/master/chn_ip.txt"
	if _, err := os.Stat("chn_ip.txt"); os.IsNotExist(err) {
		downloadFile(ipv4Url, "chn_ip.txt")
	}

	f, err := os.Open("chn_ip.txt")
	if err != nil {
		return err
	}
	defer f.Close()

	var ranges []ipRange
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) < 2 {
			continue
		}
		s := net.ParseIP(parts[0]).To4()
		e := net.ParseIP(parts[1]).To4()
		if s != nil && e != nil {
			ranges = append(ranges, ipRange{
				start: binary.BigEndian.Uint32(s),
				end:   binary.BigEndian.Uint32(e),
			})
		}
	}
	chinaIPRangesMu.Lock()
	chinaIPRanges = ranges
	chinaIPRangesMu.Unlock()
	return nil
}

func downloadFile(url, path string) {
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	out, err := os.Create(path)
	if err != nil {
		return
	}
	defer out.Close()
	io.Copy(out, resp.Body)
}
