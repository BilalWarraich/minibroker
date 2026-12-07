package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"github.com/BilalWarraich/minibroker/internal/acks"
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/BilalWarraich/minibroker/internal/commitlog"
	"github.com/BilalWarraich/minibroker/internal/metrics"
	"github.com/BilalWarraich/minibroker/internal/offsets"
	"github.com/BilalWarraich/minibroker/internal/replication"
	"github.com/BilalWarraich/minibroker/internal/server"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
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
	dataDir := flag.String("data-dir", "", "persist every subject to a commit log in this directory (empty = in memory only)")
	syncFlag := flag.String("sync", "interval", "with -data-dir: when to fsync, always | interval | never")
	segmentBytes := flag.Int64("segment-bytes", 16<<20, "with -data-dir: start a new segment file past this size")
	retentionBytes := flag.Int64("retention-bytes", 0, "with -data-dir: per subject, delete oldest segments past this size (0 = keep all)")
	follow := flag.String("follow", "", "leader address: run as a follower and copy its subject logs (needs -data-dir)")
	followTopics := flag.String("follow-topics", "", "with -follow: comma separated subjects to copy (empty = every subject the leader has)")
	followTLS := flag.Bool("follow-tls", false, "with -follow: use tls to reach the leader")
	followerID := flag.String("follower-id", "", "with -follow: name this follower reports to the leader as (default: random)")
	acksMode := flag.String("acks", "leader", "leader: ack a publish once the leader has it | all: once every connected follower has it too")
	acksTimeout := flag.Duration("acks-timeout", 5*time.Second, "with -acks all: how long a publish waits for followers before failing")
	flag.Parse()

	if *follow != "" && *dataDir == "" {
		log.Fatal("-follow needs -data-dir")
	}
	if *acksMode != "leader" && *acksMode != "all" {
		log.Fatal("-acks is leader or all")
	}
	if *acksMode == "all" && *dataDir == "" {
		log.Fatal("-acks all needs -data-dir")
	}

	syncPolicy, err := commitlog.ParseSyncPolicy(*syncFlag)
	if err != nil {
		log.Fatal(err)
	}

	// cloud run (and most hosts) tell us the port through env
	if port := os.Getenv("PORT"); port != "" {
		*addr = ":" + port
	}

	token := os.Getenv("MINIBROKER_TOKEN")

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}

	b := broker.New(broker.Options{
		BufferSize: *buf, MaxDrops: *maxDrops, ReplaySize: *replaySize,
		DataDir:            *dataDir,
		Log:                commitlog.Options{Sync: syncPolicy, SegmentBytes: *segmentBytes, RetentionBytes: *retentionBytes},
		ReadOnlyFollowerOf: *follow,
	})

	// the follower is set up here so its lag can go into the metrics, it
	// starts copying further down once everything is listening
	var follower *replication.Follower
	if *follow != "" {
		creds := insecure.NewCredentials()
		if *followTLS {
			creds = credentials.NewTLS(&tls.Config{})
		}
		conn, err := grpc.NewClient(*follow, grpc.WithTransportCredentials(creds))
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		follower = &replication.Follower{
			Leader: brokerpb.NewBrokerClient(conn),
			Broker: b,
			Token:  os.Getenv("MINIBROKER_TOKEN"), // same shared token as clients use
			ID:     *followerID,
		}
		if *followTopics != "" {
			follower.Topics = strings.Split(*followTopics, ",")
		}
	}
	if *dataDir != "" {
		log.Printf("persisting to %s (sync=%s)", *dataDir, syncPolicy)
	}
	auth := server.Auth{Token: token}

	gs := grpc.NewServer(
		grpc.ChainUnaryInterceptor(server.LoggingUnary, auth.Unary),
		grpc.ChainStreamInterceptor(server.LoggingStream, auth.Stream),
	)
	srv := server.New(b)
	srv.Acks = acks.New(*acksTimeout)
	srv.AcksAll = *acksMode == "all"
	if srv.AcksAll {
		log.Printf("acks=all: publishes wait for every connected follower (timeout %v), and fail if none is connected", *acksTimeout)
	}
	if *dataDir != "" {
		store, err := offsets.Open(filepath.Join(*dataDir, "consumers"), broker.ValidSubject)
		if err != nil {
			log.Fatal(err)
		}
		srv.Offsets = store
	}
	brokerpb.RegisterBrokerServer(gs, srv)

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
		reg := metrics.NewRegistry(b)
		if follower != nil {
			reg.MustRegister(metrics.FollowerCollector(follower))
		}
		mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		metricsSrv = &http.Server{Addr: *metricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			log.Printf("metrics on %s/metrics", *metricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("metrics server: %v", err)
			}
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	followerDone := make(chan struct{})
	if follower != nil {
		what := *followTopics
		if what == "" {
			what = "every subject"
		}
		log.Printf("read-only follower of %s, copying %s", *follow, what)
		go func() {
			follower.Run(ctx)
			close(followerDone)
		}()
	} else {
		close(followerDone)
	}
	defer stop()
	<-ctx.Done()
	// stop copying before the broker (and its logs) close
	<-followerDone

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
