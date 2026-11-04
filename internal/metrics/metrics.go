// Package metrics exposes broker.Stats() to prometheus.
//
// Nothing here is labelled by topic. Topic names come from clients, so one client
// publishing to "orders.<uuid>" would create a new time series per message and
// blow up prometheus. If per-topic numbers are ever needed, use a fixed allow-list.
package metrics

import (
	"github.com/BilalWarraich/minibroker/internal/broker"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

var (
	publishedDesc = prometheus.NewDesc("minibroker_messages_published_total", "messages published", nil, nil)
	deliveredDesc = prometheus.NewDesc("minibroker_messages_delivered_total", "message deliveries (one per subscriber)", nil, nil)
	droppedDesc   = prometheus.NewDesc("minibroker_messages_dropped_total", "deliveries dropped because a subscriber's buffer was full", nil, nil)
	kickedDesc    = prometheus.NewDesc("minibroker_subscribers_kicked_total", "subscribers disconnected for being too slow", nil, nil)
	subsDesc      = prometheus.NewDesc("minibroker_subscribers", "active subscriptions", nil, nil)
)

// collector calls Stats() once per scrape instead of once per metric
type collector struct {
	b *broker.Broker
}

func (c collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- publishedDesc
	ch <- deliveredDesc
	ch <- droppedDesc
	ch <- kickedDesc
	ch <- subsDesc
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	st := c.b.Stats()
	ch <- prometheus.MustNewConstMetric(publishedDesc, prometheus.CounterValue, float64(st.Published))
	ch <- prometheus.MustNewConstMetric(deliveredDesc, prometheus.CounterValue, float64(st.Delivered))
	ch <- prometheus.MustNewConstMetric(droppedDesc, prometheus.CounterValue, float64(st.Dropped))
	ch <- prometheus.MustNewConstMetric(kickedDesc, prometheus.CounterValue, float64(st.Kicked))
	ch <- prometheus.MustNewConstMetric(subsDesc, prometheus.GaugeValue, float64(st.Subscribers))
}

// NewRegistry is its own registry (not the global one) so tests can make as
// many as they like without "duplicate registration" panics.
func NewRegistry(b *broker.Broker) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collector{b},
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}
