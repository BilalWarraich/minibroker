package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestMetrics(t *testing.T) {
	b := broker.New(broker.Options{})
	s, _ := b.Subscribe("orders.created")
	b.Publish("orders.created", []byte("x"))
	<-s.C()

	srv := httptest.NewServer(promhttp.HandlerFor(NewRegistry(b), promhttp.HandlerOpts{}))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	body := string(raw)

	for _, want := range []string{
		"minibroker_messages_published_total 1",
		"minibroker_messages_delivered_total 1",
		"minibroker_messages_dropped_total 0",
		"minibroker_subscribers 1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(body, "orders.created") {
		t.Error("topic name ended up in a label")
	}
}
