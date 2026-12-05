package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/smartcuc/openccu.sharegy/internal/bridge"
	"github.com/smartcuc/openccu.sharegy/internal/config"
	"github.com/smartcuc/openccu.sharegy/internal/webui"
)

func main() {
	cfgPath := flag.String("config", "/usr/local/addons/sharegy/config/config.json", "Path to Sharegy OpenCCU JSON config file")
	showVersion := flag.Bool("version", false, "Print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("sharegy-openccu v%s\n", config.Version)
		return
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("[Sharegy-OpenCCU] Failed to load config: %v", err)
	}
	// Persist normalized defaults on first boot so users can inspect/edit the file immediately.
	if _, statErr := os.Stat(*cfgPath); errors.Is(statErr, os.ErrNotExist) {
		_ = cfg.Save(*cfgPath)
	}

	br, err := bridge.New(cfg, *cfgPath)
	if err != nil {
		log.Fatalf("[Sharegy-OpenCCU] Bridge init error: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var webSrv *webui.Server
	if cfg.WebUIEnabled {
		webSrv = webui.New(br, cfg.WebUIListen)
		go func() {
			log.Printf("[Sharegy-OpenCCU] WebUI listening on http://%s", cfg.WebUIListen)
			if err := webSrv.Start(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("[Sharegy-OpenCCU] WebUI server stopped with error: %v", err)
			}
		}()
	}

	go br.Run(ctx)

	<-ctx.Done()
	log.Println("[Sharegy-OpenCCU] Shutdown signal received, stopping gracefully...")

	if webSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = webSrv.Shutdown(shutCtx)
		cancel()
	}
}
