package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"image/color"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/canvas"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/theme"
	"fyne.io/fyne/v2/widget"
	"golang.org/x/net/proxy"
)

// ================= 1. 配置常量 =================
const (
	XrayFileName   = "xray.exe"
	ConfigFileName = "config.json"
	DefaultWorkers = 8
	TestURL        = "http://www.gstatic.com/generate_204"
)

// ================= 2. 数据结构定义 =================

type AppConfig struct {
	ShareLink string  `json:"share_link"`
	Threads   string  `json:"threads"`
	Loops     string  `json:"loops"`
	WinWidth  float32 `json:"win_width"`
	WinHeight float32 `json:"win_height"`
}

type Task struct {
	IP   string
	Port int
}

type Result struct {
	IP           string
	Port         int
	LatencyList  []int64
	AvgLatency   int64
	TotalLatency int64
	Jitter       int64
	SuccessCount int
	TotalCount   int
	LossRate     float64
	IsOfficial   bool
	Score        float64
}

// --- Xray Config Structs ---
type XrayConfig struct {
	Log       LogConfig  `json:"log"`
	Inbounds  []Inbound  `json:"inbounds"`
	Outbounds []Outbound `json:"outbounds"`
}
type LogConfig struct {
	Loglevel string `json:"loglevel"`
}
type Inbound struct {
	Port     int    `json:"port"`
	Protocol string `json:"protocol"`
	Settings struct {
		Auth string `json:"auth"`
		UDP  bool   `json:"udp"`
	} `json:"settings"`
}
type Outbound struct {
	Protocol string                 `json:"protocol"`
	Settings map[string]interface{} `json:"settings"`
	Stream   *StreamSettings        `json:"streamSettings,omitempty"`
}
type StreamSettings struct {
	Network     string       `json:"network"`
	Security    string       `json:"security"`
	TLSSettings *TLSSettings `json:"tlsSettings,omitempty"`
	WSSettings  *WSSettings  `json:"wsSettings,omitempty"`
}
type TLSSettings struct {
	ServerName    string `json:"serverName"`
	AllowInsecure bool   `json:"allowInsecure"`
	Fingerprint   string `json:"fingerprint,omitempty"`
}
type WSSettings struct {
	Path    string            `json:"path"`
	Headers map[string]string `json:"headers"`
}

// ================= 3. 全局变量 =================
var (
	memoryTasks []Task

	resultMap  map[string]*Result
	resultLock sync.Mutex

	logBuffer []string
	logLock   sync.Mutex

	isRunning  bool
	ctx        context.Context
	cancelFunc context.CancelFunc

	currentRawLink string
	globalSNI      string

	// 统计变量
	atomicProcessed int64
	atomicTotalWait int64

	domainRegex  = regexp.MustCompile(`^([a-zA-Z0-9]([a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,}$`)
	blackListIPs = map[string]bool{"127.0.0.1": true, "0.0.0.0": true, "localhost": true}

	cfIPNets []*net.IPNet
	cfCIDRs  = []string{
		"173.245.48.0/20", "103.21.244.0/22", "103.22.200.0/22", "103.31.4.0/22",
		"141.101.64.0/18", "108.162.192.0/18", "190.93.240.0/20", "188.114.96.0/20",
		"197.234.240.0/22", "198.41.128.0/17", "162.158.0.0/15", "104.16.0.0/13",
		"104.24.0.0/14", "172.64.0.0/13", "131.0.72.0/22",
	}
)

func init() {
	for _, cidr := range cfCIDRs {
		_, network, err := net.ParseCIDR(cidr)
		if err == nil {
			cfIPNets = append(cfIPNets, network)
		}
	}
}

// ================= 4. 主程序 =================
func main() {
	myApp := app.New()
	myApp.Settings().SetTheme(theme.LightTheme())
	myWindow := myApp.NewWindow("CF SpeedTest Ultimate")

	cfg := loadConfig()
	if cfg.WinWidth > 0 && cfg.WinHeight > 0 {
		myWindow.Resize(fyne.NewSize(cfg.WinWidth, cfg.WinHeight))
	} else {
		myWindow.Resize(fyne.NewSize(1000, 720))
		myWindow.CenterOnScreen()
	}

	// --- UI ---
	linkEntry := widget.NewMultiLineEntry()
	linkEntry.SetPlaceHolder("粘贴 vless:// 链接 (用于提取配置)")
	linkEntry.SetText(cfg.ShareLink)
	linkEntry.Wrapping = fyne.TextWrapBreak
	linkEntry.TextStyle = fyne.TextStyle{Monospace: true}
	linkBox := container.NewGridWrap(fyne.NewSize(980, 80), linkEntry)

	ipCountLabel := widget.NewLabel("待测 IP: 0")
	ipCountLabel.TextStyle = fyne.TextStyle{Bold: true}

	importBtn := widget.NewButton("从剪贴板加载 IP", func() {
		loadIPsFromClipboard(myWindow, ipCountLabel)
	})
	importBtn.Icon = theme.ContentPasteIcon()

	statSent := widget.NewLabel("0")
	statSuccess := widget.NewLabel("0")
	statSpeed := widget.NewLabel("0/s")
	statSent.TextStyle = fyne.TextStyle{Bold: true}
	statSuccess.TextStyle = fyne.TextStyle{Bold: true}

	dashboard := container.NewGridWithColumns(3,
		createStatCard("当前进度", statSent, color.NRGBA{R: 100, G: 100, B: 100, A: 255}),
		createStatCard("有效节点", statSuccess, color.NRGBA{R: 0, G: 150, B: 0, A: 255}),
		createStatCard("处理速度", statSpeed, color.NRGBA{R: 0, G: 100, B: 200, A: 255}),
	)

	logEntry := widget.NewMultiLineEntry()
	logEntry.TextStyle = fyne.TextStyle{Monospace: true}
	logEntry.SetText(">>> 系统就绪。\n")

	threadEntry := widget.NewEntry()
	threadEntry.SetText(cfg.Threads)
	if threadEntry.Text == "" {
		threadEntry.SetText(strconv.Itoa(DefaultWorkers))
	}

	loopEntry := widget.NewEntry()
	loopEntry.SetText(cfg.Loops)
	if loopEntry.Text == "" {
		loopEntry.SetText("1")
	}

	limitEntry := widget.NewEntry()
	limitEntry.PlaceHolder = "导出数量"

	startBtn := widget.NewButton("普通测速", nil)
	startBtn.Icon = theme.MediaPlayIcon()

	smartBtn := widget.NewButton("智能优选 Top 10", nil)
	smartBtn.Icon = theme.ConfirmIcon()
	smartBtn.Importance = widget.HighImportance

	cancelBtn := widget.NewButton("停止", nil)
	cancelBtn.Icon = theme.MediaStopIcon()
	cancelBtn.Importance = widget.DangerImportance
	cancelBtn.Disable()

	copyIPBtn := widget.NewButton("复制 IP:端口", nil)
	copyIPBtn.Icon = theme.ContentCopyIcon()
	copyLinkBtn := widget.NewButton("复制 VLESS 链接", nil)
	copyLinkBtn.Icon = theme.ContentCutIcon()

	progressBar := widget.NewProgressBar()
	progressBar.Hide()

	statusLabel := widget.NewLabel("")

	// --- 按钮逻辑 ---
	copyIPBtn.OnTapped = func() {
		content := generateCopyContent(false, limitEntry.Text)
		if content == "" {
			statusLabel.SetText("无数据")
			return
		}
		myWindow.Clipboard().SetContent(content)
		statusLabel.SetText("已复制 IP")
	}

	copyLinkBtn.OnTapped = func() {
		content := generateCopyContent(true, limitEntry.Text)
		if content == "" {
			statusLabel.SetText("无数据")
			return
		}
		myWindow.Clipboard().SetContent(content)
		statusLabel.SetText("已复制链接")
	}

	cancelBtn.OnTapped = func() {
		if cancelFunc != nil {
			statusLabel.SetText("正在停止...")
			cancelFunc()
			cancelBtn.Disable()
		}
	}

	// --- 核心执行器 ---
	runTask := func(workers int, loops int, isSmartMode bool) {
		if isRunning {
			return
		}
		if len(memoryTasks) == 0 {
			statusLabel.SetText("请先加载 IP")
			return
		}

		saveConfig(AppConfig{
			ShareLink: linkEntry.Text, Threads: threadEntry.Text, Loops: loopEntry.Text,
			WinWidth: myWindow.Canvas().Size().Width, WinHeight: myWindow.Canvas().Size().Height,
		})

		currentRawLink = strings.TrimSpace(linkEntry.Text)
		baseOutbound, sni, err := parseLink(currentRawLink)
		if err != nil {
			statusLabel.SetText("VLESS 链接无效")
			appendLog(fmt.Sprintf(">>> 链接解析错误: %v\n", err))
			return
		}
		globalSNI = sni

		ctx, cancelFunc = context.WithCancel(context.Background())
		isRunning = true

		startBtn.Disable()
		smartBtn.Disable()
		importBtn.Disable()
		cancelBtn.Enable()
		copyIPBtn.Disable()
		copyLinkBtn.Disable()
		progressBar.SetValue(0)
		progressBar.Show()

		atomic.StoreInt64(&atomicProcessed, 0)
		atomic.StoreInt64(&atomicTotalWait, 1)

		resultMap = make(map[string]*Result)
		logBuffer = []string{}

		modeName := "普通模式"
		if isSmartMode {
			modeName = "智能优选"
		}
		logEntry.SetText(fmt.Sprintf(">>> %s 启动 | 库容量: %d | 并发: %d\n", modeName, len(memoryTasks), workers))

		// UI 刷新 Timer
		go func() {
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			lastProcessed := int64(0)

			for {
				select {
				case <-ticker.C:
					// 更新数据模型
					currProcessed := atomic.LoadInt64(&atomicProcessed)
					totalWait := atomic.LoadInt64(&atomicTotalWait)
					speed := currProcessed - lastProcessed
					lastProcessed = currProcessed

					prog := float64(currProcessed) / float64(totalWait)
					if prog > 1.0 {
						prog = 1.0
					}
					progressBar.SetValue(prog)
					statSent.SetText(fmt.Sprintf("%.0f%% (%d/%d)", prog*100, currProcessed, totalWait))
					statSpeed.SetText(fmt.Sprintf("%d/s", speed))

					validCount := 0
					resultLock.Lock()
					for _, res := range resultMap {
						if res.SuccessCount > 0 {
							validCount++
						}
					}
					resultLock.Unlock()
					statSuccess.SetText(fmt.Sprintf("%d", validCount))

					// 更新日志 (增加显示行数，避免丢失)
					logLock.Lock()
					if len(logBuffer) > 0 {
						// 修复点：显示最近 100 行，确保最终报告不被顶掉
						showLines := logBuffer
						if len(logBuffer) > 100 {
							showLines = logBuffer[len(logBuffer)-100:]
						}
						logEntry.SetText(strings.Join(showLines, ""))
					}
					logLock.Unlock()

					// 如果任务结束，退出Ticker
					if !isRunning {
						return
					}

				case <-ctx.Done():
					return
				}
			}
		}()

		// 逻辑线程
		go func() {
			startTime := time.Now()
			baseOutboundBytes, _ := json.Marshal(baseOutbound)

			if !isSmartMode {
				// --- 普通模式 ---
				totalTasks := int64(len(memoryTasks) * loops)
				atomic.StoreInt64(&atomicTotalWait, totalTasks)
				atomic.StoreInt64(&atomicProcessed, 0)

				for i := 0; i < loops; i++ {
					if ctx.Err() != nil {
						break
					}
					title := fmt.Sprintf("第 %d/%d 轮", i+1, loops)
					runBatch(ctx, workers, memoryTasks, baseOutboundBytes, 3*time.Second, title)
				}

			} else {
				// --- 智能模式 ---
				// [1] 海选
				atomic.StoreInt64(&atomicTotalWait, int64(len(memoryTasks)))
				atomic.StoreInt64(&atomicProcessed, 0)
				appendLog("\n=== 阶段 1: 海选 (快速连通性) ===\n")

				runBatch(ctx, workers, memoryTasks, baseOutboundBytes, 2*time.Second, "海选赛")
				if ctx.Err() != nil {
					goto END
				}

				survivors := getSortedResults()
				totalSurvivor := len(survivors)
				if totalSurvivor == 0 {
					appendLog("❌ 严重: 无任何节点存活\n")
					goto END
				}

				// [2] 复赛
				countR2 := 50
				if totalSurvivor < 50 {
					countR2 = totalSurvivor
				}

				tasksR2 := make([]Task, 0, countR2)
				for i := 0; i < countR2; i++ {
					tasksR2 = append(tasksR2, Task{IP: survivors[i].IP, Port: survivors[i].Port})
				}

				atomic.StoreInt64(&atomicTotalWait, int64(len(tasksR2)*3))
				atomic.StoreInt64(&atomicProcessed, 0)
				appendLog(fmt.Sprintf("\n=== 阶段 2: 复赛 (Top %d 稳定性测试) ===\n", countR2))

				runBatch(ctx, workers, tasksR2, baseOutboundBytes, 3*time.Second, "复赛-第1轮")
				runBatch(ctx, workers, tasksR2, baseOutboundBytes, 3*time.Second, "复赛-第2轮")
				runBatch(ctx, workers, tasksR2, baseOutboundBytes, 3*time.Second, "复赛-第3轮")
				if ctx.Err() != nil {
					goto END
				}

				// [3] 决赛
				survivors = getSortedResults()
				countR3 := 20
				if len(survivors) < 20 {
					countR3 = len(survivors)
				}

				tasksR3 := make([]Task, 0, countR3)
				for i := 0; i < countR3; i++ {
					tasksR3 = append(tasksR3, Task{IP: survivors[i].IP, Port: survivors[i].Port})
				}

				atomic.StoreInt64(&atomicTotalWait, int64(len(tasksR3)*5))
				atomic.StoreInt64(&atomicProcessed, 0)
				appendLog(fmt.Sprintf("\n=== 阶段 3: 决赛 (Top %d 高压测试) ===\n", countR3))

				for k := 0; k < 5; k++ {
					runBatch(ctx, workers, tasksR3, baseOutboundBytes, 4*time.Second, fmt.Sprintf("决赛-第%d轮", k+1))
				}
			}

		END:
			isRunning = false
			duration := time.Since(startTime)
			results := getSortedResults()

			// 生成最终的全局统计报告
			var globalSuccess int64 = 0
			var globalTotalLat int64 = 0
			for _, r := range results {
				globalSuccess += int64(r.SuccessCount)
				globalTotalLat += r.TotalLatency
			}
			var globalAvgLat int64 = 0
			if globalSuccess > 0 {
				globalAvgLat = globalTotalLat / globalSuccess
			}

			report := "\n════════════ 🏆 全局战报汇总 ════════════\n"
			report += fmt.Sprintf(" ⏱️ 总耗时: %v\n", duration.Round(time.Second))
			report += fmt.Sprintf(" 📊 样本统计: 有效节点 %d 个\n", len(results))
			report += fmt.Sprintf(" 📈 性能指标: 全局平均延迟 %dms\n", globalAvgLat)
			report += " ------------------------------------------\n"
			report += "  排名   IP地址          延迟    抖动    丢包\n"

			topN := 10
			if len(results) < 10 {
				topN = len(results)
			}

			for i := 0; i < topN; i++ {
				r := results[i]
				report += fmt.Sprintf("  #%-2d   %-15s %4dms  %3dms   %-3.0f%%\n",
					i+1, r.IP, r.AvgLatency, r.Jitter, r.LossRate*100)
			}
			report += "═══════════════════════════════════════════\n"
			appendLog(report)

			// 修复点：强制刷新 UI 确保最终报告可见
			// 因为 Ticker 可能已经停止，这里必须在主线程手动设置一次 Text
			myWindow.Canvas().Refresh(logEntry)
			logLock.Lock()
			finalLines := logBuffer
			if len(logBuffer) > 100 {
				finalLines = logBuffer[len(logBuffer)-100:]
			}
			finalText := strings.Join(finalLines, "")
			logLock.Unlock()

			// 使用 Fyne 的主线程调用防止并发 UI 操作错误
			startBtn.Enable()
			smartBtn.Enable()
			importBtn.Enable()
			cancelBtn.Disable()
			copyIPBtn.Enable()
			copyLinkBtn.Enable()
			progressBar.Hide()
			statusLabel.SetText("测试完成")
			logEntry.SetText(finalText) // 强制写入最后一次
		}()
	}

	startBtn.OnTapped = func() {
		if !preCheck(linkEntry, memoryTasks, statusLabel) {
			return
		}
		wc, _ := strconv.Atoi(threadEntry.Text)
		if wc < 1 {
			wc = DefaultWorkers
		}
		loops, _ := strconv.Atoi(loopEntry.Text)
		if loops < 1 {
			loops = 1
		}
		runTask(wc, loops, false)
	}

	smartBtn.OnTapped = func() {
		if !preCheck(linkEntry, memoryTasks, statusLabel) {
			return
		}
		wc, _ := strconv.Atoi(threadEntry.Text)
		if wc < 1 {
			wc = DefaultWorkers
		}
		runTask(wc, 0, true)
	}

	// --- 布局 ---
	cfgGrid := container.NewGridWithColumns(4,
		container.NewBorder(nil, nil, widget.NewLabel("并发:"), nil, threadEntry),
		container.NewBorder(nil, nil, widget.NewLabel("循环:"), nil, loopEntry),
		container.NewBorder(nil, nil, widget.NewLabel("导出:"), nil, limitEntry),
		importBtn,
	)
	btnGrid := container.NewGridWithColumns(5, startBtn, smartBtn, cancelBtn, copyIPBtn, copyLinkBtn)

	topArea := container.NewVBox(
		widget.NewLabelWithStyle("VLESS 配置:", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		linkBox,
		widget.NewLabel("控制台:"),
		cfgGrid,
		btnGrid,
		widget.NewSeparator(),
		ipCountLabel,
	)
	content := container.NewBorder(topArea, container.NewVBox(statusLabel), nil, nil,
		container.NewPadded(container.NewBorder(container.NewVBox(dashboard, progressBar), nil, nil, nil, logEntry)))

	myWindow.SetContent(content)
	myWindow.ShowAndRun()
}

// ================= 5. 核心逻辑实现 =================

func loadIPsFromClipboard(w fyne.Window, label *widget.Label) {
	content := w.Clipboard().Content()
	if content == "" {
		label.SetText("剪贴板为空")
		return
	}
	content = strings.ReplaceAll(content, "\r\n", "\n")
	lines := strings.Split(content, "\n")
	uniqueMap := make(map[string]bool)
	newTasks := make([]Task, 0, len(lines))
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}
		ip := l
		port := 443
		if strings.Contains(l, ":") && !strings.Contains(l, "]") {
			parts := strings.Split(l, ":")
			if len(parts) == 2 {
				ip = parts[0]
				if pt, err := strconv.Atoi(parts[1]); err == nil {
					port = pt
				}
			}
		}
		if !isValidTarget(ip) {
			continue
		}
		key := fmt.Sprintf("%s:%d", ip, port)
		if _, exists := uniqueMap[key]; !exists {
			uniqueMap[key] = true
			newTasks = append(newTasks, Task{IP: ip, Port: port})
		}
	}
	memoryTasks = newTasks
	label.SetText(fmt.Sprintf("待测 IP: %d", len(memoryTasks)))
	appendLog(fmt.Sprintf(">>> 已加载 %d 个 IP 地址。\n", len(memoryTasks)))
}

// 修复点：runBatch 现在包含详细的统计计算
func runBatch(ctx context.Context, workers int, tasks []Task, baseOutboundBytes []byte, timeout time.Duration, title string) {
	var wg sync.WaitGroup
	taskChan := make(chan Task, len(tasks))

	// 批次局部统计
	var localProcessed int64
	var localSuccess int64
	var localLatencySum int64
	var localMinLat int64 = 99999
	var localMaxLat int64 = 0
	var localLock sync.Mutex

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case task, ok := <-taskChan:
					if !ok {
						return
					}

					lat, _, err := testNodeLogic(ctx, task, baseOutboundBytes, timeout)
					atomic.AddInt64(&atomicProcessed, 1)

					resultLock.Lock()
					key := fmt.Sprintf("%s:%d", task.IP, task.Port)
					if _, ok := resultMap[key]; !ok {
						resultMap[key] = &Result{IP: task.IP, Port: task.Port, IsOfficial: CheckIsCF(task.IP)}
					}
					item := resultMap[key]
					item.TotalCount++ // 只要测了就算 Total
					if err == nil && lat > 0 {
						item.SuccessCount++ // 只有真实有效且连通的才算 Success
						item.TotalLatency += lat
						item.LatencyList = append(item.LatencyList, lat)
					}
					resultLock.Unlock()

					// 实时计算本轮数据
					localLock.Lock()
					localProcessed++
					if err == nil && lat > 0 {
						localSuccess++
						localLatencySum += lat
						if lat < localMinLat {
							localMinLat = lat
						}
						if lat > localMaxLat {
							localMaxLat = lat
						}
					}
					localLock.Unlock()
				}
			}
		}()
	}

	for _, t := range tasks {
		select {
		case <-ctx.Done():
			break
		case taskChan <- t:
		}
	}
	close(taskChan)
	wg.Wait()

	// 打印本轮详细统计
	if localProcessed > 0 {
		avgLat := int64(0)
		if localSuccess > 0 {
			avgLat = localLatencySum / localSuccess
		} else {
			localMinLat = 0
		}
		successRate := float64(localSuccess) / float64(localProcessed) * 100

		statMsg := fmt.Sprintf("\n--- [%s] 统计报告 ---\n", title)
		statMsg += fmt.Sprintf(" 样本总量: %d  |  有效存活: %d (%.1f%%)\n", localProcessed, localSuccess, successRate)
		if localSuccess > 0 {
			statMsg += fmt.Sprintf(" 延迟统计: 平均 %dms | 最快 %dms | 最慢 %dms\n", avgLat, localMinLat, localMaxLat)
		} else {
			statMsg += " 延迟统计: 无有效数据 (全灭)\n"
		}
		statMsg += "----------------------------\n"
		appendLog(statMsg)
	}
}

func testNodeLogic(ctx context.Context, task Task, baseOutboundBytes []byte, timeout time.Duration) (int64, bool, error) {
	select {
	case <-ctx.Done():
		return 0, false, errors.New("cancelled")
	default:
	}

	xrayPath := getXrayPath()
	if _, err := os.Stat(xrayPath); os.IsNotExist(err) {
		return 0, false, errors.New("xray missing")
	}

	var currentOutbound Outbound
	if err := json.Unmarshal(baseOutboundBytes, &currentOutbound); err != nil {
		return 0, false, err
	}

	// 动态替换 IP/Port
	if currentOutbound.Protocol == "vless" && currentOutbound.Settings != nil {
		if vnext, ok := currentOutbound.Settings["vnext"].([]interface{}); ok && len(vnext) > 0 {
			if vnext0, ok := vnext[0].(map[string]interface{}); ok {
				vnext0["address"] = task.IP
				vnext0["port"] = task.Port
			} else {
				return 0, false, errors.New("invalid vnext")
			}
		} else {
			return 0, false, errors.New("missing vnext")
		}
	} else {
		return 0, false, errors.New("invalid protocol")
	}

	freePort, err := GetFreePort()
	if err != nil {
		return 0, false, err
	}

	fullConfig := XrayConfig{
		Log: LogConfig{Loglevel: "none"},
		Inbounds: []Inbound{{Port: freePort, Protocol: "socks", Settings: struct {
			Auth string `json:"auth"`
			UDP  bool   `json:"udp"`
		}{"noauth", true}}},
		Outbounds: []Outbound{currentOutbound},
	}
	configBytes, _ := json.Marshal(fullConfig)

	cmd := exec.CommandContext(ctx, xrayPath, "-c", "stdin:")
	cmd.Stdin = bytes.NewReader(configBytes)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x08000000}

	if err := cmd.Start(); err != nil {
		return 0, false, err
	}
	defer func() {
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
	}()

	if !waitForXrayReady(freePort, 1500*time.Millisecond) {
		return 0, false, errors.New("timeout")
	}

	dialer, err := proxy.SOCKS5("tcp", fmt.Sprintf("127.0.0.1:%d", freePort), nil, proxy.Direct)
	if err != nil {
		return 0, false, err
	}

	tr := &http.Transport{
		Dial:                dialer.Dial,
		DisableKeepAlives:   true,
		TLSHandshakeTimeout: timeout,
	}
	client := &http.Client{Transport: tr, Timeout: timeout}

	req, _ := http.NewRequestWithContext(ctx, "GET", TestURL, nil)
	start := time.Now()
	resp, err := client.Do(req)
	duration := time.Since(start)

	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 204 {
		return 0, false, fmt.Errorf("stat %d", resp.StatusCode)
	}

	// 修复点：强制检查假墙。如果 CheckFakeProxy 返回 false (即遇到假墙/CF拦截)，
	// 即使 latency 有值，也判定为错误。这样 SuccessCount 就不会增加。
	isReal := CheckFakeProxy(task.IP, task.Port, globalSNI)
	if !isReal {
		return 0, false, fmt.Errorf("fake/blocked node")
	}

	return duration.Milliseconds(), true, nil
}

func getSortedResults() []*Result {
	resultLock.Lock()
	defer resultLock.Unlock()
	list := make([]*Result, 0)
	for _, v := range resultMap {
		// 只有 SuccessCount > 0 的才会进入列表
		// 由于我们在 testNodeLogic 过滤了 fake node，所以这里的全是有效节点
		if v.SuccessCount > 0 {
			v.AvgLatency = v.TotalLatency / int64(v.SuccessCount)
			v.LossRate = 1.0 - (float64(v.SuccessCount) / float64(v.TotalCount))
			if len(v.LatencyList) > 1 {
				var totalDiff int64 = 0
				for k := 1; k < len(v.LatencyList); k++ {
					diff := v.LatencyList[k] - v.LatencyList[k-1]
					if diff < 0 {
						diff = -diff
					}
					totalDiff += diff
				}
				v.Jitter = totalDiff / int64(len(v.LatencyList)-1)
			} else {
				v.Jitter = 0
			}
			v.Score = float64(v.AvgLatency) + (float64(v.Jitter) * 5) + (v.LossRate * 100000)
			list = append(list, v)
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Score < list[j].Score })
	return list
}

func appendLog(msg string) {
	logLock.Lock()
	logBuffer = append(logBuffer, msg)
	logLock.Unlock()
}

func preCheck(linkEntry *widget.Entry, tasks []Task, status *widget.Label) bool {
	if isRunning {
		return false
	}
	if len(tasks) == 0 {
		status.SetText("请先粘贴 IP")
		return false
	}
	if strings.TrimSpace(linkEntry.Text) == "" {
		status.SetText("链接为空")
		return false
	}
	return true
}

func generateCopyContent(fullLink bool, limitStr string) string {
	list := getSortedResults()
	if len(list) == 0 {
		return ""
	}
	limit := 0
	if val, err := strconv.Atoi(limitStr); err == nil && val > 0 {
		limit = val
	}
	if limit > 0 && limit < len(list) {
		list = list[:limit]
	}

	var buf bytes.Buffer
	u, _ := url.Parse(currentRawLink)
	for _, res := range list {
		if !fullLink {
			buf.WriteString(fmt.Sprintf("%s:%d\n", res.IP, res.Port))
		} else {
			newLink := *u
			newLink.Host = fmt.Sprintf("%s:%d", res.IP, res.Port)
			q := newLink.Query()
			q.Set("sni", globalSNI)
			q.Set("host", globalSNI)
			newLink.RawQuery = q.Encode()
			tag := "官方"
			if !res.IsOfficial {
				tag = "反代"
			}
			lossStr := ""
			if res.LossRate > 0 {
				lossStr = fmt.Sprintf("_loss%.0f%%", res.LossRate*100)
			}
			newLink.Fragment = fmt.Sprintf("优选_%s_%dms_jit%d%s_%s", res.IP, res.AvgLatency, res.Jitter, lossStr, tag)
			buf.WriteString(newLink.String() + "\n")
		}
	}
	return buf.String()
}

func CheckFakeProxy(ip string, port int, sni string) bool {
	tr := &http.Transport{
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true, ServerName: sni},
		DialContext:       (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		DisableKeepAlives: true,
	}
	client := &http.Client{Transport: tr, Timeout: 3 * time.Second}
	req, _ := http.NewRequest("GET", fmt.Sprintf("https://%s:%d/cdn-cgi/trace", ip, port), nil)
	req.Host = sni
	req.Header.Set("User-Agent", "Mozilla/5.0")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return false
	}
	b, _ := io.ReadAll(resp.Body)
	s := string(b)
	return strings.Contains(s, "visit_scheme=") && strings.Contains(s, "fl=")
}

func CheckIsCF(ipStr string) bool {
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	for _, network := range cfIPNets {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

func createStatCard(title string, valLabel *widget.Label, color color.Color) *fyne.Container {
	t := widget.NewLabel(title)
	t.Alignment = fyne.TextAlignCenter
	valLabel.Alignment = fyne.TextAlignCenter
	rect := canvas.NewRectangle(color)
	rect.SetMinSize(fyne.NewSize(10, 3))
	return container.NewVBox(t, valLabel, rect)
}

func GetFreePort() (int, error) {
	addr, err := net.ResolveTCPAddr("tcp", "localhost:0")
	if err != nil {
		return 0, err
	}
	l, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func isValidTarget(addr string) bool {
	if _, ok := blackListIPs[addr]; ok {
		return false
	}
	if len(addr) < 3 || strings.ContainsAny(addr, "%/\\=,") {
		return false
	}
	if _, err := strconv.Atoi(addr); err == nil {
		return false
	}
	lower := strings.ToLower(addr)
	if strings.Contains(lower, "mb/s") || strings.Contains(lower, "ms") {
		return false
	}
	if net.ParseIP(addr) != nil {
		return true
	}
	return domainRegex.MatchString(addr)
}

func loadConfig() AppConfig {
	d, _ := os.ReadFile(ConfigFileName)
	var c AppConfig
	json.Unmarshal(d, &c)
	return c
}

func saveConfig(c AppConfig) {
	d, _ := json.MarshalIndent(c, "", "  ")
	os.WriteFile(ConfigFileName, d, 0644)
}

func getXrayPath() string {
	ex, _ := os.Executable()
	cwd := filepath.Dir(ex)
	if _, err := os.Stat(filepath.Join(cwd, XrayFileName)); err == nil {
		return filepath.Join(cwd, XrayFileName)
	}
	cwd, _ = os.Getwd()
	return filepath.Join(cwd, XrayFileName)
}

func parseLink(link string) (Outbound, string, error) {
	u, err := url.Parse(link)
	if err != nil {
		return Outbound{}, "", err
	}
	decode := func(s string) string {
		if r, e := url.QueryUnescape(s); e == nil {
			return r
		}
		return s
	}
	if strings.ToLower(u.Scheme) != "vless" {
		return Outbound{}, "", errors.New("只支持VLESS")
	}
	q := u.Query()
	sni := q.Get("sni")
	if sni == "" {
		sni = u.Hostname()
	}
	wsHost := q.Get("host")
	if wsHost == "" {
		wsHost = sni
	}
	wsPath := decode(q.Get("path"))
	if wsPath == "" {
		wsPath = "/"
	}
	fp := q.Get("fp")
	if fp == "" {
		fp = "chrome"
	}

	outbound := Outbound{
		Protocol: "vless",
		Settings: map[string]interface{}{
			"vnext": []map[string]interface{}{{
				"address": "IP", "port": 443,
				"users": []map[string]string{{"id": u.User.Username(), "encryption": "none"}},
			}},
		},
		Stream: &StreamSettings{Network: q.Get("type"), Security: q.Get("security")},
	}
	if outbound.Stream.Security == "tls" {
		outbound.Stream.TLSSettings = &TLSSettings{ServerName: sni, AllowInsecure: true, Fingerprint: fp}
	}
	if outbound.Stream.Network == "ws" {
		outbound.Stream.WSSettings = &WSSettings{Path: wsPath, Headers: map[string]string{"Host": wsHost}}
	}
	return outbound, sni, nil
}

func waitForXrayReady(port int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	target := fmt.Sprintf("127.0.0.1:%d", port)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", target, 50*time.Millisecond)
		if err == nil {
			conn.Close()
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}
