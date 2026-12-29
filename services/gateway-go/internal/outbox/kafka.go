package outbox

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type KafkaPublisher struct {
	client *kgo.Client
}

// NewKafkaPublisher creates an idempotent, all-ISR-acked producer. Connecting
// is lazy, so the gateway starts (and keeps buffering in the outbox table)
// even while the broker is unavailable.
func NewKafkaPublisher(brokers []string, deliveryTimeout time.Duration) (*KafkaPublisher, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("aegis-gateway-outbox"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
		kgo.ProducerLinger(2*time.Millisecond),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return &KafkaPublisher{client: cl}, nil
}

func (p *KafkaPublisher) Publish(ctx context.Context, events []Event) []error {
	errs := make([]error, len(events))
	var wg sync.WaitGroup
	wg.Add(len(events))
	for i, e := range events {
		rec := &kgo.Record{
			Topic: e.Topic,
			Key:   []byte(e.AggregateID),
			Value: e.Payload,
			Headers: []kgo.RecordHeader{
				{Key: "outbox-id", Value: []byte(strconv.FormatInt(e.ID, 10))},
			},
		}
		p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
			errs[i] = err
			wg.Done()
		})
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
	case <-ctx.Done():
		// franz-go keeps retrying buffered records while the broker is down and
		// ignores ctx once they are queued. Purge them so they fail now instead
		// of being delivered later, after the relay has already recorded the
		// failure and retried (which would publish duplicates).
		topics := make([]string, 0, 2)
		seen := map[string]bool{}
		for _, e := range events {
			if !seen[e.Topic] {
				seen[e.Topic] = true
				topics = append(topics, e.Topic)
			}
		}
		p.client.PurgeTopicsFromProducing(topics...)
		<-done
	}
	return errs
}

func (p *KafkaPublisher) Ping(ctx context.Context) error { return p.client.Ping(ctx) }

func (p *KafkaPublisher) Close() { p.client.Close() }
