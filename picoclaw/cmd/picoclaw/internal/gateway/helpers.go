package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"

	"github.com/sipeed/picoclaw/cmd/picoclaw/internal"
	"github.com/sipeed/picoclaw/pkg/agent"
	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/channels"
	_ "github.com/sipeed/picoclaw/pkg/channels/dingtalk"
	_ "github.com/sipeed/picoclaw/pkg/channels/discord"
	_ "github.com/sipeed/picoclaw/pkg/channels/feishu"
	"github.com/sipeed/picoclaw/pkg/channels/httpapi"
	_ "github.com/sipeed/picoclaw/pkg/channels/line"
	_ "github.com/sipeed/picoclaw/pkg/channels/maixcam"
	_ "github.com/sipeed/picoclaw/pkg/channels/onebot"
	_ "github.com/sipeed/picoclaw/pkg/channels/pico"
	_ "github.com/sipeed/picoclaw/pkg/channels/qq"
	_ "github.com/sipeed/picoclaw/pkg/channels/slack"
	_ "github.com/sipeed/picoclaw/pkg/channels/telegram"
	_ "github.com/sipeed/picoclaw/pkg/channels/wecom"
	_ "github.com/sipeed/picoclaw/pkg/channels/whatsapp"
	_ "github.com/sipeed/picoclaw/pkg/channels/whatsapp_native"
	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/cron"
	"github.com/sipeed/picoclaw/pkg/devices"
	"github.com/sipeed/picoclaw/pkg/health"
	"github.com/sipeed/picoclaw/pkg/heartbeat"
	"github.com/sipeed/picoclaw/pkg/logger"
	"github.com/sipeed/picoclaw/pkg/media"
	"github.com/sipeed/picoclaw/pkg/providers"
	"github.com/sipeed/picoclaw/pkg/state"
	"github.com/sipeed/picoclaw/pkg/tools"
	"github.com/sipeed/picoclaw/pkg/utils"
)

func gatewayCmd(debug bool) error {
	if debug {
		logger.SetLevel(logger.DEBUG)
		fmt.Println("🔍 Debug mode enabled")
	}

	cfg, err := internal.LoadConfig()
	if err != nil {
		return fmt.Errorf("error loading config: %w", err)
	}

	provider, modelID, err := providers.CreateProvider(cfg)
	if err != nil {
		return fmt.Errorf("error creating provider: %w", err)
	}

	// Use the resolved model ID from provider creation
	if modelID != "" {
		cfg.Agents.Defaults.ModelName = modelID
	}

	msgBus := bus.NewMessageBus()
	agentLoop := agent.NewAgentLoop(cfg, msgBus, provider)

	// Print agent startup info
	fmt.Println("\n📦 Agent Status:")
	startupInfo := agentLoop.GetStartupInfo()
	toolsInfo := startupInfo["tools"].(map[string]any)
	skillsInfo := startupInfo["skills"].(map[string]any)
	fmt.Printf("  • Tools: %d loaded\n", toolsInfo["count"])
	fmt.Printf("  • Skills: %d/%d available\n",
		skillsInfo["available"],
		skillsInfo["total"])

	// Log to file as well
	logger.InfoCF("agent", "Agent initialized",
		map[string]any{
			"tools_count":      toolsInfo["count"],
			"skills_total":     skillsInfo["total"],
			"skills_available": skillsInfo["available"],
		})

	// Setup cron tool and service
	execTimeout := time.Duration(cfg.Tools.Cron.ExecTimeoutMinutes) * time.Minute
	cronService := setupCronTool(
		agentLoop,
		msgBus,
		cfg.WorkspacePath(),
		cfg.Agents.Defaults.RestrictToWorkspace,
		execTimeout,
		cfg,
	)

	heartbeatService := heartbeat.NewHeartbeatService(
		cfg.WorkspacePath(),
		cfg.Heartbeat.Interval,
		cfg.Heartbeat.Enabled,
	)
	heartbeatService.SetBus(msgBus)
	heartbeatService.SetHandler(func(prompt, channel, chatID string) *tools.ToolResult {
		// Use cli:direct as fallback if no valid channel
		if channel == "" || chatID == "" {
			channel, chatID = "cli", "direct"
		}
		// Use ProcessHeartbeat - no session history, each heartbeat is independent
		var response string
		response, err = agentLoop.ProcessHeartbeat(context.Background(), prompt, channel, chatID)
		if err != nil {
			return tools.ErrorResult(fmt.Sprintf("Heartbeat error: %v", err))
		}
		if response == "HEARTBEAT_OK" {
			return tools.SilentResult("Heartbeat OK")
		}
		// For heartbeat, always return silent - the subagent result will be
		// sent to user via processSystemMessage when the async task completes
		return tools.SilentResult(response)
	})

	// Create media store for file lifecycle management with TTL cleanup
	mediaStore := media.NewFileMediaStoreWithCleanup(media.MediaCleanerConfig{
		Enabled:  cfg.Tools.MediaCleanup.Enabled,
		MaxAge:   time.Duration(cfg.Tools.MediaCleanup.MaxAge) * time.Minute,
		Interval: time.Duration(cfg.Tools.MediaCleanup.Interval) * time.Minute,
	})
	mediaStore.Start()

	channelManager, err := channels.NewManager(cfg, msgBus, mediaStore)
	if err != nil {
		mediaStore.Stop()
		return fmt.Errorf("error creating channel manager: %w", err)
	}

	// Inject channel manager and media store into agent loop
	agentLoop.SetChannelManager(channelManager)
	agentLoop.SetMediaStore(mediaStore)

	enabledChannels := channelManager.GetEnabledChannels()
	if len(enabledChannels) > 0 {
		fmt.Printf("✓ Channels enabled: %s\n", enabledChannels)
	} else {
		fmt.Println("⚠ Warning: No channels enabled")
	}

	fmt.Printf("✓ Gateway started on %s:%d\n", cfg.Gateway.Host, cfg.Gateway.Port)
	fmt.Println("Press Ctrl+C to stop")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := cronService.Start(); err != nil {
		fmt.Printf("Error starting cron service: %v\n", err)
	}
	fmt.Println("✓ Cron service started")

	if err := heartbeatService.Start(); err != nil {
		fmt.Printf("Error starting heartbeat service: %v\n", err)
	}
	fmt.Println("✓ Heartbeat service started")

	stateManager := state.NewManager(cfg.WorkspacePath())
	deviceService := devices.NewService(devices.Config{
		Enabled:    cfg.Devices.Enabled,
		MonitorUSB: cfg.Devices.MonitorUSB,
	}, stateManager)
	deviceService.SetBus(msgBus)
	if err := deviceService.Start(ctx); err != nil {
		fmt.Printf("Error starting device service: %v\n", err)
	} else if cfg.Devices.Enabled {
		fmt.Println("✓ Device event service started")
	}

	// Setup shared HTTP server with health endpoints and webhook handlers
	healthServer := health.NewServer(cfg.Gateway.Host, cfg.Gateway.Port)
	addr := fmt.Sprintf("%s:%d", cfg.Gateway.Host, cfg.Gateway.Port)
	channelManager.SetupHTTPServer(addr, healthServer)

	// Register built-in HTTP API endpoint for direct chat:
	// POST /api/message
	registerHTTPAPIHandler(channelManager, agentLoop, mediaStore)
	// WebSocket chat: GET /ws
	registerWebSocketHandler(channelManager, agentLoop, mediaStore)
	// File upload: POST /api/upload
	registerUploadHandler(channelManager, mediaStore)

	if err := channelManager.StartAll(ctx); err != nil {
		fmt.Printf("Error starting channels: %v\n", err)
		return err
	}

	fmt.Printf("✓ Health endpoints available at http://%s:%d/health and /ready\n", cfg.Gateway.Host, cfg.Gateway.Port)

	go agentLoop.Run(ctx)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)
	<-sigChan

	fmt.Println("\nShutting down...")
	if cp, ok := provider.(providers.StatefulProvider); ok {
		cp.Close()
	}
	cancel()
	msgBus.Close()

	// Use a fresh context with timeout for graceful shutdown,
	// since the original ctx is already canceled.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	channelManager.StopAll(shutdownCtx)
	deviceService.Stop()
	heartbeatService.Stop()
	cronService.Stop()
	mediaStore.Stop()
	agentLoop.Stop()
	fmt.Println("✓ Gateway stopped")

	return nil
}

type httpMessageRequest struct {
	Text      string   `json:"text"`
	SessionID string   `json:"session_id,omitempty"`
	Channel   string   `json:"channel,omitempty"`
	ChatID    string   `json:"chat_id,omitempty"`
	Media     []string `json:"media,omitempty"`
}

type httpMessageResponse struct {
	Answer    string `json:"answer"`
	SessionID string `json:"session_id"`
	Channel   string `json:"channel"`
	ChatID    string `json:"chat_id"`
}

// registerHTTPAPIHandler mounts a simple JSON HTTP API on the shared gateway server:
//
//	POST /api/message
//
// 请求示例:
//
//	{
//	  "text": "你好",
//	  "session_id": "sess1",   // 可选，不传则使用 "http:default"
//	  "channel": "httpapi",    // 可选，默认 "httpapi"
//	  "chat_id": "default"     // 可选，默认 "default"
//	}
//
// 响应示例:
//
//	{
//	  "answer": "...",         // Agent 回复
//	  "session_id": "sess1",
//	  "channel": "httpapi",
//	  "chat_id": "default"
//	}
func registerHTTPAPIHandler(mgr *channels.Manager, agentLoop *agent.AgentLoop, mediaStore media.MediaStore) {
	mux := mgr.HTTPMux()
	if mux == nil {
		// Shared HTTP server not configured; nothing to do.
		log.Println("gateway: HTTP mux is nil, /api/message will not be available")
		return
	}

	mux.HandleFunc("/api/message", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req httpMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "invalid JSON body",
			})
			return
		}

		text := strings.TrimSpace(req.Text)
		if text == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "field 'text' is required",
			})
			return
		}

		channel := strings.TrimSpace(req.Channel)
		if channel == "" {
			channel = "httpapi"
		}

		chatID := strings.TrimSpace(req.ChatID)
		if chatID == "" {
			chatID = "default"
		}

		sessionID := strings.TrimSpace(req.SessionID)
		if sessionID == "" {
			sessionID = fmt.Sprintf("%s:%s", channel, chatID)
		}

		// 使用请求上下文，增加一个安全的超时时间，避免长时间占用连接。
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()

		answer, err := agentLoop.ProcessDirectWithChannel(ctx, text, sessionID, channel, chatID, req.Media)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": err.Error(),
			})
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(httpMessageResponse{
			Answer:    answer,
			SessionID: sessionID,
			Channel:   channel,
			ChatID:    chatID,
		})
	})
}

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// wsMessageIn: client -> server
type wsMessageIn struct {
	Text      string   `json:"text"`
	SessionID string   `json:"session_id,omitempty"`
	Channel   string   `json:"channel,omitempty"`
	ChatID    string   `json:"chat_id,omitempty"`
	Media     []string `json:"media,omitempty"`
}

// wsMessageOut: server -> client
type wsMessageOut struct {
	Answer    string `json:"answer,omitempty"`
	Error     string `json:"error,omitempty"`
	SessionID string `json:"session_id"`
}

// registerWebSocketHandler mounts GET /ws. Client sends JSON { "text", "session_id?" },
// server replies with { "answer", "session_id" } or { "error", "session_id" }.
func registerWebSocketHandler(mgr *channels.Manager, agentLoop *agent.AgentLoop, mediaStore media.MediaStore) {
	mux := mgr.HTTPMux()
	if mux == nil {
		return
	}
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		defer httpapi.UnbindConn(conn)

		for {
			var req wsMessageIn
			if err := conn.ReadJSON(&req); err != nil {
				break
			}
			text := strings.TrimSpace(req.Text)
			if text == "" {
				_ = conn.WriteJSON(wsMessageOut{Error: "field 'text' is required", SessionID: req.SessionID})
				continue
			}
			channel := strings.TrimSpace(req.Channel)
			if channel == "" {
				channel = "httpapi"
			}
			chatID := strings.TrimSpace(req.ChatID)
			if chatID == "" {
				// Prefer session_id as chat_id so outbound callbacks can route correctly.
				if strings.TrimSpace(req.SessionID) != "" {
					chatID = strings.TrimSpace(req.SessionID)
				} else {
					chatID = "default"
				}
			}
			sessionID := strings.TrimSpace(req.SessionID)
			if sessionID == "" {
				sessionID = fmt.Sprintf("%s:%s", channel, chatID)
			}

			// Bind this WS to the chat_id so cron/tool callbacks can be delivered.
			httpapi.BindConnToChatID(conn, chatID)

			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
			answer, err := agentLoop.ProcessDirectWithChannel(ctx, text, sessionID, channel, chatID, req.Media)
			cancel()

			if err != nil {
				_ = conn.WriteJSON(wsMessageOut{Error: err.Error(), SessionID: sessionID})
				continue
			}
			_ = conn.WriteJSON(wsMessageOut{Answer: answer, SessionID: sessionID})
		}
	})
}

// maxUploadSize limits the total multipart body to 20 MB.
const maxUploadSize = 20 << 20

// registerUploadHandler mounts POST /api/upload.
// Accepts multipart/form-data with one or more file parts named "file".
// Returns JSON { "refs": ["media://...", ...] }.
func registerUploadHandler(mgr *channels.Manager, mediaStore media.MediaStore) {
	mux := mgr.HTTPMux()
	if mux == nil {
		return
	}

	mux.HandleFunc("/api/upload", func(w http.ResponseWriter, r *http.Request) {
		// CORS headers for browser uploads
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST, OPTIONS")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, maxUploadSize)
		if err := r.ParseMultipartForm(maxUploadSize); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "file too large or invalid multipart form",
			})
			return
		}

		files := r.MultipartForm.File["file"]
		if len(files) == 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "no files provided (use field name 'file')",
			})
			return
		}

		mediaDir := filepath.Join(os.TempDir(), "picoclaw_media")
		if err := os.MkdirAll(mediaDir, 0o700); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "failed to create media directory",
			})
			return
		}

		scope := "httpapi:upload:" + uuid.New().String()[:8]
		var refs []string

		for _, fh := range files {
			ref, err := saveUploadedFile(fh, mediaDir, scope, mediaStore)
			if err != nil {
				logger.ErrorCF("gateway", "Failed to save uploaded file", map[string]any{
					"filename": fh.Filename,
					"error":    err.Error(),
				})
				continue
			}
			refs = append(refs, ref)
		}

		if len(refs) == 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "failed to save any files",
			})
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string][]string{
			"refs": refs,
		})
	})
}

// saveUploadedFile saves a single multipart file to disk and registers it in the media store.
func saveUploadedFile(
	fh *multipart.FileHeader,
	mediaDir, scope string,
	store media.MediaStore,
) (string, error) {
	src, err := fh.Open()
	if err != nil {
		return "", fmt.Errorf("open upload: %w", err)
	}
	defer src.Close()

	safeName := utils.SanitizeFilename(fh.Filename)
	localPath := filepath.Join(mediaDir, uuid.New().String()[:8]+"_"+safeName)

	dst, err := os.Create(localPath)
	if err != nil {
		return "", fmt.Errorf("create file: %w", err)
	}
	defer dst.Close()

	if _, err := io.Copy(dst, src); err != nil {
		os.Remove(localPath)
		return "", fmt.Errorf("write file: %w", err)
	}

	// Close dst before Store so the file is fully flushed
	dst.Close()

	contentType := fh.Header.Get("Content-Type")
	ref, err := store.Store(localPath, media.MediaMeta{
		Filename:    fh.Filename,
		ContentType: contentType,
		Source:      "httpapi:upload",
	}, scope)
	if err != nil {
		os.Remove(localPath)
		return "", fmt.Errorf("store media: %w", err)
	}

	logger.InfoCF("gateway", "File uploaded", map[string]any{
		"filename": fh.Filename,
		"size":     fh.Size,
		"ref":      ref,
	})

	return ref, nil
}

func setupCronTool(
	agentLoop *agent.AgentLoop,
	msgBus *bus.MessageBus,
	workspace string,
	restrict bool,
	execTimeout time.Duration,
	cfg *config.Config,
) *cron.CronService {
	cronStorePath := filepath.Join(workspace, "cron", "jobs.json")

	// Create cron service
	cronService := cron.NewCronService(cronStorePath, nil)

	// Create and register CronTool
	cronTool, err := tools.NewCronTool(cronService, agentLoop, msgBus, workspace, restrict, execTimeout, cfg)
	if err != nil {
		log.Fatalf("Critical error during CronTool initialization: %v", err)
	}

	agentLoop.RegisterTool(cronTool)

	// Set the onJob handler
	cronService.SetOnJob(func(job *cron.CronJob) (string, error) {
		result := cronTool.ExecuteJob(context.Background(), job)
		return result, nil
	})

	return cronService
}
