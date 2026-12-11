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
	"github.com/BilalWarraich/minibroker/internal/epoch"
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
	promote := flag.Bool("promote", false, "with -data-dir: make this (follower) data dir the new leader, bumping the epoch. Manual failover, see README")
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
	if *promote && (*dataDir == "" || *follow != "") {
		log.Fatal("-promote needs -data-dir and no -follow")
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

	// with acks=all, subscribers only get what every follower has too
	tracker := acks.New(*acksTimeout)
	var commitLimit func(string) uint64
	if *acksMode == "all" {
		commitLimit = tracker.CommittedNext
	}

	b := broker.New(broker.Options{
		BufferSize: *buf, MaxDrops: *maxDrops, ReplaySize: *replaySize,
		DataDir:            *dataDir,
		Log:                commitlog.Options{Sync: syncPolicy, SegmentBytes: *segmentBytes, RetentionBytes: *retentionBytes},
		ReadOnlyFollowerOf: *follow,
		CommitLimit:        commitLimit,
	})

	var ep *epoch.Store
	var leaderEpoch uint64
	if *dataDir != "" {
		ep, leaderEpoch = setupEpoch(b, *dataDir, *follow != "", *promote)
	}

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
			Epoch:  ep,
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
	srv.Acks = tracker
	srv.AcksAll = *acksMode == "all"
	srv.Epoch = leaderEpoch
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

// setupEpoch works out this data dir's epoch and role, and refuses the two
// ways an operator can fork a log by accident:
//   - starting a follower's data dir as a leader without -promote
//   - starting an old leader's data dir as a follower: it can have records
//     at the end that the new leader never got, and following on top of them
//     would mix two histories. There's no truncation (that's what raft does),
//     so the fix is to start that follower on an empty data dir.
//
// Returns the epoch to serve as leader (0 for a follower).
func setupEpoch(b *broker.Broker, dir string, following, promote bool) (*epoch.Store, uint64) {
	ep, err := epoch.Open(dir)
	if err != nil {
		log.Fatal(err)
	}
	logs, err := b.Logs()
	if err != nil {
		log.Fatal(err)
	}
	hasData := len(logs) > 0
	st := ep.Get()

	switch {
	case promote:
		// at least 2: even a follower that never got to see the old leader's
		// epoch (1) must end up newer than it
		st = epoch.State{Epoch: max(st.Epoch, 1) + 1, Role: epoch.Leader}
		if err := ep.Set(st); err != nil {
			log.Fatal(err)
		}
		log.Printf("promoted to leader: %s", st)
		return ep, st.Epoch

	case following:
		if st.Role == epoch.Leader && hasData {
			log.Fatalf("%s was a leader's data dir (%s). It may have records the current leader never got, "+
				"so it can't follow without forking the log: start the follower on an empty -data-dir", dir, st)
		}
		if st.Role != epoch.Follower {
			st.Role = epoch.Follower
			if err := ep.Set(st); err != nil {
				log.Fatal(err)
			}
		}
		return ep, 0

	default:
		if st.Role == epoch.Follower && hasData {
			log.Fatalf("%s is a follower's data dir (%s): run it with -follow, or with -promote to make it the new leader", dir, st)
		}
		if st.Epoch == 0 {
			st.Epoch = 1
		}
		st.Role = epoch.Leader
		if err := ep.Set(st); err != nil {
			log.Fatal(err)
		}
		log.Printf("leader at %s", st)
		return ep, st.Epoch
	}
}
