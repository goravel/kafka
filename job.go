package kafka

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	contractsqueue "github.com/goravel/framework/contracts/queue"
	"github.com/twmb/franz-go/pkg/kgo"
)

const attemptsHeaderKey = "X-Attempts"

var _ contractsqueue.ReservedJob = &ReservedJob{}

type ReservedJob struct {
	record   *kgo.Record
	task     contractsqueue.Task
	attempts int
	producer *kgo.Client
	topicKey *TopicKey
	queue    string
	consumer *consumerState
	finished atomic.Bool
}

func newReservedJob(record *kgo.Record, task contractsqueue.Task, attempts int, producer *kgo.Client, topicKey *TopicKey, queue string, consumer *consumerState) *ReservedJob {
	return &ReservedJob{
		record:   record,
		task:     task,
		attempts: attempts,
		producer: producer,
		topicKey: topicKey,
		queue:    queue,
		consumer: consumer,
	}
}

func (r *ReservedJob) Attempts() int {
	return r.attempts
}

func (r *ReservedJob) Task() contractsqueue.Task {
	return r.task
}

func attemptsFromRecord(record *kgo.Record) int {
	for _, header := range record.Headers {
		if header.Key != attemptsHeaderKey {
			continue
		}

		attempts, err := strconv.Atoi(string(header.Value))
		if err != nil || attempts < 0 {
			return 1
		}

		return attempts + 1
	}

	return 1
}

func recordHeaders(record *kgo.Record, attempts int) []kgo.RecordHeader {
	headers := copyHeaders(record.Headers, attemptsHeaderKey, delayHeaderKey)
	return append(headers, kgo.RecordHeader{
		Key:   attemptsHeaderKey,
		Value: []byte(strconv.Itoa(attempts)),
	})
}

func copyHeaders(headers []kgo.RecordHeader, skip ...string) []kgo.RecordHeader {
	copied := make([]kgo.RecordHeader, 0, len(headers))
	for _, header := range headers {
		if slices.Contains(skip, header.Key) {
			continue
		}
		copied = append(copied, header)
	}

	return copied
}

func (r *ReservedJob) Delete() error {
	if !r.finished.CompareAndSwap(false, true) {
		return nil
	}
	if r.consumer == nil || r.consumer.client == nil {
		r.finished.Store(false)
		return errors.New("kafka consumer is not connected")
	}

	ctx := context.Background()
	err := commitOffset(ctx, r.consumer.client, r.record.Topic, r.record.Partition, r.record.LeaderEpoch, r.record.Offset+1, "")
	if err != nil {
		r.finished.Store(false)
		r.consumer.rewind(r.record)
	}
	r.consumer.releasePartition(topicPartition{topic: r.record.Topic, partition: r.record.Partition})

	return err
}

func (r *ReservedJob) Release(delay time.Duration) error {
	if !r.finished.CompareAndSwap(false, true) {
		return nil
	}

	fail := func(err error) error {
		r.finished.Store(false)
		if r.consumer != nil {
			r.consumer.rewind(r.record)
			r.consumer.releasePartition(topicPartition{topic: r.record.Topic, partition: r.record.Partition})
		}
		return err
	}

	if r.consumer == nil || r.consumer.client == nil {
		return fail(errors.New("kafka consumer is not connected"))
	}
	if r.producer == nil {
		return fail(errors.New("kafka producer is not connected"))
	}

	topic := r.topicKey.Topic(r.queue)
	headers := recordHeaders(r.record, r.attempts)
	if delay > 0 {
		topic = r.topicKey.DelayTopic(r.queue)
		headers = append(headers, kgo.RecordHeader{
			Key:   delayHeaderKey,
			Value: []byte(strconv.FormatInt(time.Now().Add(delay).UnixMilli(), 10)),
		})
	}

	retry := &kgo.Record{
		Topic:   topic,
		Key:     r.record.Key,
		Value:   r.record.Value,
		Headers: headers,
	}

	ctx := context.Background()
	if err := r.producer.ProduceSync(ctx, retry).FirstErr(); err != nil {
		return fail(err)
	}

	if err := commitOffset(ctx, r.consumer.client, r.record.Topic, r.record.Partition, r.record.LeaderEpoch, r.record.Offset+1, ""); err != nil {
		return fail(err)
	}

	r.consumer.releasePartition(topicPartition{topic: r.record.Topic, partition: r.record.Partition})
	return nil
}
