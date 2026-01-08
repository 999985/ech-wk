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

// ======================== 全局参数与缓存 ========================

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

	// DNS 缓存相关
	dnsCache    = make(map[string][]net.IP)
	dnsCacheMu  sync.RWMutex
	dnsCacheTTL = 10 * time.Minute

	// 内存池：复用 32KB 缓冲区，降低 GC 压力 (高性能核心)
	bufPool = sync.Pool{
		New: func() interface{} {
			return make([]byte, 32*1024)
		},
	}

	// 中国 IP 列表
	chinaIPRangesMu   sync.RWMutex
	chinaIPRanges     []ipRange
	chinaIPV6RangesMu sync.RWMutex
	chinaIPV6Ranges   []ipRangeV6
)

type ipRange struct {
	start uint32
	end   uint32
}

type ipRangeV6 struct {
	start [16]byte
	end   [16]byte
}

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

	log.Printf("[启动] 正在初始化 ECH 配置...")
	if err := prepareECH(); err != nil {
		log.Printf("[警告] 初始获取 ECH 失败，将在连接时重试: %v", err)
	}
	go startECHAutoRefresh()
	if routingMode == "bypass_cn" {
		log.Printf("[启动] 正在检查/下载中国 IP 列表...")
		if err := checkAndLoadIPLists(); err != nil {
			log.Printf("[警告] IP 列表加载失败: %v", err)
		} else {
			log.Printf("[启动] IP 列表加载完成")
		}
	}

	runProxyServer(listenAddr)
}

// 自动在后台刷新 ECH 配置，防止过期导致连接卡顿
func startECHAutoRefresh() {
	// 设置为 55 分钟，略小于 Cloudflare 的密钥轮换周期 (1小时)
	ticker := time.NewTicker(55 * time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		log.Println("[ECH] 后台正在静默刷新配置...")
		// 即使失败也没关系，旧的可能还能用，或者由 dial 逻辑触发重试
		if err := prepareECH(); err != nil {
			log.Printf("[ECH] 后台刷新失败 (不影响连接): %v", err)
		} else {
			log.Println("[ECH] 后台刷新成功，密钥已更新")
		}
	}
}

// ======================== 核心隧道逻辑 (高性能版) ========================

func handleTunnel(conn net.Conn, target, clientAddr string, mode int, firstFrame string) error {
	targetHost, _, _ := net.SplitHostPort(target)
	if targetHost == "" {
		targetHost = target
	}

	// 检查分流
	if shouldBypassProxy(targetHost) {
		log.Printf("[分流] %s -> %s (直连)", clientAddr, target)
		return handleDirectConnection(conn, target, clientAddr, mode, firstFrame)
	}

	log.Printf("[代理] %s -> %s", clientAddr, target)

	// 自动重连逻辑：尝试 3 次
	wsConn, err := dialWebSocketWithECH(3)
	if err != nil {
		sendErrorResponse(conn, mode)
		return err
	}
	defer wsConn.Close()

	// 优化 TCP 参数
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		tcpConn.SetNoDelay(true)
		tcpConn.SetKeepAlive(true)
	}

	// 1. 发送连接指令 (保持与 Worker 协议一致)
	connectMsg := fmt.Sprintf("CONNECT:%s|%s", target, firstFrame)
	if err := wsConn.WriteMessage(websocket.TextMessage, []byte(connectMsg)); err != nil {
		return err
	}

	// 2. 等待 Worker 回复 CONNECTED
	_, msg, err := wsConn.ReadMessage()
	if err != nil || string(msg) != "CONNECTED" {
		return fmt.Errorf("握手失败: %v", err)
	}

	sendSuccessResponse(conn, mode)

	// 3. 高性能双向转发
	done := make(chan struct{}, 2)
	var mu sync.Mutex // 保护 WS 写入并发安全

	// 上行：本地 -> Worker (使用内存池)
	go func() {
		defer func() { done <- struct{}{} }()
		buf := bufPool.Get().([]byte)
		defer bufPool.Put(buf)
		for {
			conn.SetReadDeadline(time.Now().Add(300 * time.Second)) // 设置超时防止死连接
			n, err := conn.Read(buf)
			if n > 0 {
				mu.Lock()
				// 关键：发送 BinaryMessage 触发 Worker 高速路径
				err := wsConn.WriteMessage(websocket.BinaryMessage, buf[:n])
				mu.Unlock()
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

	// 读取第一个字节判断协议
	buf := make([]byte, 1)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(buf)
	if err != nil || n == 0 {
		return
	}
	conn.SetReadDeadline(time.Time{}) // 重置 Deadline

	if buf[0] == 0x05 {
		handleSOCKS5(conn, conn.RemoteAddr().String(), buf[0])
	} else {
		handleHTTP(conn, conn.RemoteAddr().String(), buf[0])
	}
}

func handleSOCKS5(conn net.Conn, clientAddr string, firstByte byte) {
	// 1. 读取 NMETHODS (客户端支持的方法数量)
	nMethodsBuf := make([]byte, 1)
	if _, err := io.ReadFull(conn, nMethodsBuf); err != nil {
		return
	}
	nMethods := int(nMethodsBuf[0])

	// 2. 读取 METHODS (根据数量读取对应长度，而不是死读 255)
	methods := make([]byte, nMethods)
	if _, err := io.ReadFull(conn, methods); err != nil {
		return
	}

	// 3. 响应：无需认证 (0x00)
	conn.Write([]byte{0x05, 0x00})

	// 4. 读取请求详情
	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return
	}

	// header[1] 是命令: 0x01=CONNECT, 0x03=UDP Associate
	if header[1] != 0x01 {
		if header[1] == 0x03 {
			handleUDPAssociate(conn, clientAddr)
			return
		}
		// 不支持的命令
		return
	}

	// 5. 解析目标地址
	var target string
	switch header[3] { // ATYP
	case 0x01: // IPv4
		buf := make([]byte, 4)
		io.ReadFull(conn, buf)
		target = net.IP(buf).String()
	case 0x03: // 域名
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

	// 6. 读取端口
	portBuf := make([]byte, 2)
	io.ReadFull(conn, portBuf)
	port := int(portBuf[0])<<8 | int(portBuf[1])
	target = fmt.Sprintf("%s:%d", target, port)

	// 7. 发起隧道
	const modeSOCKS5 = 1
	handleTunnel(conn, target, clientAddr, modeSOCKS5, "")
}

func handleHTTP(conn net.Conn, clientAddr string, firstByte byte) {
	// 使用 MultiReader 找回读取的第一个字节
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
		const modeHTTPConnect = 2
		handleTunnel(conn, target, clientAddr, modeHTTPConnect, "")
	} else {
		// 普通 HTTP 代理，需要把首包拼回去转发
		var buf bytes.Buffer
		req.Write(&buf)
		const modeHTTPProxy = 3
		handleTunnel(conn, target, clientAddr, modeHTTPProxy, buf.String())
	}
}

func handleUDPAssociate(tcpConn net.Conn, clientAddr string) {
	// 简单的 UDP 处理，绑定本地随机端口
	udpAddr, _ := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	udpConn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return
	}
	defer udpConn.Close()

	lAddr := udpConn.LocalAddr().(*net.UDPAddr)
	// 回复客户端 UDP 端口
	reply := []byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, byte(lAddr.Port >> 8), byte(lAddr.Port)}
	tcpConn.Write(reply)

	// 保持 TCP 连接不关闭
	io.Copy(io.Discard, tcpConn)
}

// ======================== 直连与辅助 ========================

func handleDirectConnection(conn net.Conn, target, clientAddr string, mode int, firstFrame string) error {
	targetConn, err := net.DialTimeout("tcp", target, 5*time.Second)
	if err != nil {
		sendErrorResponse(conn, mode)
		return err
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

// ======================== ECH, DNS, 路由 ========================

func prepareECH() error {
	dohServers := []string{
		dnsServer,
		"https://dns.pub/dns-query",    // 腾讯
		"https://doh.360.cn/dns-query", // 360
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
	// 只要有数据，直接返回，不检查时间！
	// 时间检查交给后台 ticker 去做，这里要保证毫秒级响应
	if len(echList) > 0 {
		data := echList
		echListMu.RUnlock()
		return data, nil
	}
	echListMu.RUnlock()

	// 只有在程序刚启动且初始化失败的情况下，这里才会执行
	if err := prepareECH(); err != nil {
		return nil, err
	}

	echListMu.RLock()
	defer echListMu.RUnlock()
	return echList, nil
}

func shouldBypassProxy(targetHost string) bool {
	if routingMode == "none" {
		return true
	}
	if routingMode == "global" {
		return false
	}
	if routingMode == "bypass_cn" {
		if ip := net.ParseIP(targetHost); ip != nil {
			return isChinaIP(targetHost)
		}
		// DNS 缓存
		dnsCacheMu.RLock()
		ips, found := dnsCache[targetHost]
		dnsCacheMu.RUnlock()

		if !found {
			var err error
			ips, err = net.LookupIP(targetHost)
			if err != nil {
				return false
			}

			dnsCacheMu.Lock()
			dnsCache[targetHost] = ips
			if len(dnsCache) > 2000 {
				// 清理缓存防止溢出
				dnsCache = make(map[string][]net.IP)
			}
			dnsCacheMu.Unlock()
			time.AfterFunc(dnsCacheTTL, func() {
				dnsCacheMu.Lock()
				delete(dnsCache, targetHost)
				dnsCacheMu.Unlock()
			})
		}
		for _, ip := range ips {
			if isChinaIP(ip.String()) {
				return true
			}
		}
	}
	return false
}

// ======================== 基础工具函数 (网络/IP) ========================

func dialWebSocketWithECH(maxRetries int) (*websocket.Conn, error) {
	host, port, path, err := parseServerAddr(serverAddr)
	if err != nil {
		return nil, err
	}
	wsURL := fmt.Sprintf("wss://%s:%s%s", host, port, path)

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if attempt > 1 {
			time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
		}
		echBytes, err := getECHList()
		if err != nil {
			refreshECH()
			continue
		}
		tlsCfg, _ := buildTLSConfigWithECH(host, echBytes)

		dialer := websocket.Dialer{
			TLSClientConfig:  tlsCfg,
			HandshakeTimeout: 10 * time.Second,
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
				return net.DialTimeout(network, tAddr, 8*time.Second)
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
	dnsQuery = append(dnsQuery, 0, 65, 0, 1) // Type HTTPS(65)

	q := u.Query()
	q.Set("dns", base64.RawURLEncoding.EncodeToString(dnsQuery))
	u.RawQuery = q.Encode()

	req, _ := http.NewRequest("GET", u.String(), nil)
	req.Header.Set("Accept", "application/dns-message")

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	return parseHTTPSRecord(body), nil
}

func parseHTTPSRecord(data []byte) string {
	// 暴力扫描找 ECH (ID=5)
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

// ======================== 中国 IP 列表加载逻辑 ========================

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
	// 自动下载逻辑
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
	resp, err := http.Get(url)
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

func loadChinaIPV6List() error { return nil } // 简化：个人用户暂略过 IPv6 分流
