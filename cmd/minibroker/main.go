package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/metrics"
	"github.com/BilalWarraich/minibroker/internal/server"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

func main() {
	addr := flag.String("addr", ":50051", "listen address")
	buf := flag.Int("buffer", 64, "per-subscriber buffer size")
	maxDrops := flag.Int("max-drops", 100, "kick a subscriber after this many dropped messages in a row")
	replaySize := flag.Int("replay-size", 0, "keep this many recent messages per subject for replay (0 = off)")
	metricsAddr := flag.String("metrics-addr", ":9090", "serve prometheus /metrics here (empty = off)")
	flag.Parse()

	// cloud run (and most hosts) tell us the port through env
	if port := os.Getenv("PORT"); port != "" {
		*addr = ":" + port
	}

	token := os.Getenv("MINIBROKER_TOKEN")

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}

	b := broker.New(broker.Options{BufferSize: *buf, MaxDrops: *maxDrops, ReplaySize: *replaySize})
	auth := server.Auth{Token: token}

	gs := grpc.NewServer(
		grpc.ChainUnaryInterceptor(server.LoggingUnary, auth.Unary),
		grpc.ChainStreamInterceptor(server.LoggingStream, auth.Stream),
	)
	brokerpb.RegisterBrokerServer(gs, server.New(b))

	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	reflection.Register(gs) // so grpcurl works

	go func() {
		if token == "" {
			log.Println("warning: MINIBROKER_TOKEN not set, auth disabled")
		}
		log.Printf("listening on %s", *addr)
		if err := gs.Serve(lis); err != nil {
			log.Fatal(err)
		}
	}()

	// metrics on their own port, plain http, so they can stay internal while
	// the grpc port is the public one
	var metricsSrv *http.Server
	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(metrics.NewRegistry(b), promhttp.HandlerOpts{}))
		metricsSrv = &http.Server{Addr: *metricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			log.Printf("metrics on %s/metrics", *metricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("metrics server: %v", err)
			}
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	log.Println("shutting down")
	hs.Shutdown()
	// closing the broker ends all Subscribe streams, otherwise GracefulStop
	// would wait on them forever
	b.Close()

	done := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		log.Println("graceful stop timed out, forcing")
		gs.Stop()
	}

	if metricsSrv != nil {
		mctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = metricsSrv.Shutdown(mctx)
	}
}
