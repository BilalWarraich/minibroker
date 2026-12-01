// mbctl is a small cli for poking at minibroker.
//
//	mbctl pub <topic> <message>
//	mbctl sub <topic>
//	mbctl topics
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/BilalWarraich/minibroker/gen/brokerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func main() {
	addr := flag.String("addr", "localhost:50051", "broker address")
	useTLS := flag.Bool("tls", false, "use tls for hosted brokers, e.g. something.run.app:443")
	replay := flag.Uint("replay", 0, "sub: start with up to N recent messages")
	from := flag.Int64("from", -1, "sub: read the subject's log from this offset, then live (broker needs -data-dir)")
	group := flag.String("group", "", "sub: consumer group, resumes where the group last acked and acks each message after printing it")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: mbctl [-addr host:port] pub <topic> <msg> | [-replay N | -from OFFSET | -group NAME] sub <topic> | topics")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}

	creds := insecure.NewCredentials()
	if *useTLS {
		creds = credentials.NewTLS(&tls.Config{})
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := brokerpb.NewBrokerClient(conn)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if tok := os.Getenv("MINIBROKER_TOKEN"); tok != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
	}

	switch args[0] {
	case "pub":
		if len(args) < 3 {
			flag.Usage()
			os.Exit(2)
		}
		resp, err := client.Publish(ctx, &brokerpb.PublishRequest{
			Topic: args[1],
			Data:  []byte(strings.Join(args[2:], " ")),
		})
		if err != nil {
			log.Fatal(err)
		}
		if resp.Persisted {
			fmt.Printf("published at offset %d (delivered=%d dropped=%d)\n", resp.Offset, resp.Delivered, resp.Dropped)
		} else {
			fmt.Printf("published #%d (delivered=%d dropped=%d)\n", resp.Id, resp.Delivered, resp.Dropped)
		}

	case "sub":
		if len(args) < 2 {
			flag.Usage()
			os.Exit(2)
		}
		req := &brokerpb.SubscribeRequest{Topic: args[1], ReplayLast: uint32(*replay), Group: *group}
		if *from >= 0 {
			off := uint64(*from)
			req.FromOffset = &off
		}
		stream, err := client.Subscribe(ctx, req)
		if err != nil {
			log.Fatal(err)
		}
		for {
			m, err := stream.Recv()
			if err == io.EOF || ctx.Err() != nil {
				return
			}
			if err != nil {
				log.Fatal(err)
			}
			ts := time.UnixMilli(m.PublishedAtUnixMs).Format("15:04:05.000")
			tag := ""
			if m.Replayed {
				tag = " (replay)"
			}
			id := fmt.Sprintf("#%d", m.Id)
			if m.Persisted {
				id = fmt.Sprintf("@%d", m.Offset)
			}
			fmt.Printf("[%s] %s %s: %s%s\n", ts, id, m.Topic, m.Data, tag)
			// "processing" here is printing it; only ack after that's done, so a
			// crash in between means redelivery, not a lost message (at-least-once)
			if *group != "" && m.Persisted {
				if _, err := client.Ack(ctx, &brokerpb.AckRequest{Group: *group, Topic: m.Topic, Offset: m.Offset}); err != nil {
					log.Fatal(err)
				}
			}
		}

	case "topics":
		resp, err := client.ListTopics(ctx, &brokerpb.ListTopicsRequest{})
		if err != nil {
			log.Fatal(err)
		}
		if len(resp.Topics) == 0 {
			fmt.Println("no active topics")
		}
		for _, t := range resp.Topics {
			fmt.Printf("%-20s %d subscribers\n", t.Name, t.Subscribers)
		}

	default:
		flag.Usage()
		os.Exit(2)
	}
}
