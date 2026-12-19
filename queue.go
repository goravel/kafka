package kafka

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/goravel/framework/contracts/config"
	contractsfoundation "github.com/goravel/framework/contracts/foundation"
	contractsqueue "github.com/goravel/framework/contracts/queue"
	"github.com/goravel/framework/errors"
	"github.com/goravel/framework/queue/utils"
	"github.com/goravel/framework/support/color"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	_ contractsqueue.Driver            = &Queue{}
	_ contractsqueue.DriverWithReceive = &Queue{}
)

type Queue struct {
	ctx       context.Context
	cancel    context.CancelFunc
	producer  *kgo.Client
	jobStorer contractsqueue.JobStorer
	json      contractsfoundation.Json
	topicKey  *TopicKey
	baseOpts  []kgo.Opt

	consumers sync.Map // map[string]*consumerState
}

type topicPartition struct {
	topic     string
	partition int32
}

type consumerState struct {
	client   *kgo.Client
	migrator *delayMigrator
	groupID  string

	pollMu   sync.Mutex
	stateMu  sync.Mutex
	pending  map[topicPartition][]*kgo.Record
	inFlight map[topicPartition]bool
}

func NewQueue(ctx context.Context, config config.Config, queue contractsqueue.Queue, json contractsfoundation.Json, connection string) (*Queue, error) {
	clientConnection := config.GetString(fmt.Sprintf("queue.connections.%s.connection", connection), "default")

	producer, err := GetProducer(config, clientConnection)
	if err != nil {
		return nil, fmt.Errorf("failed to init kafka producer: %w", err)
	}

	baseOpts, err := BuildBaseOpts(config, clientConnection)
	if err != nil {
		return nil, fmt.Errorf("failed to build kafka opts: %w", err)
	}

	ctx, cancel := context.WithCancel(ctx)

	return &Queue{
		ctx:       ctx,
		cancel:    cancel,
		producer:  producer,
		jobStorer: queue.JobStorer(),
		json:      json,
		topicKey:  NewTopicKey(config.GetString("app.name", "goravel"), connection),
		baseOpts:  baseOpts,
	}, nil
}

func (q *Queue) Driver() string {
	return contractsqueue.DriverCustom
}

func (q *Queue) Push(task contractsqueue.Task, queue string) error {
	if q.producer == nil {
		return fmt.Errorf("kafka producer is not connected")
	}

	if !task.Delay.IsZero() {
		return q.later(task.Delay, task, queue)
	}

	payload, err := utils.TaskToJson(task, q.json)
	if err != nil {
		return err
	}

	record := &kgo.Record{
		Topic: q.topicKey.Topic(queue),
		Key:   []byte(task.UUID),
		Value: []byte(payload),
	}

	return q.producer.ProduceSync(q.ctx, record).FirstErr()
}

func (q *Queue) Pop(queue string) (contractsqueue.ReservedJob, error) {
	ctx, cancel := context.WithTimeout(q.ctx, 5*time.Second)
	defer cancel()

	jobs, err := q.Receive(ctx, queue, 1)
	if err != nil {
		return nil, err
	}
	if len(jobs) == 0 {
		return nil, errors.QueueDriverNoJobFound.Args(q.topicKey.Topic(queue))
	}

	return jobs[0], nil
}

func (q *Queue) Receive(ctx context.Context, queue string, count int) ([]contractsqueue.ReservedJob, error) {
	cs := q.getOrCreateConsumer(queue)
	if cs.client == nil {
		return nil, nil
	}

	cs.migrator.start()

	cs.pollMu.Lock()
	defer cs.pollMu.Unlock()

	jobs, err := q.receivePending(ctx, cs, queue, count)
	if err != nil || len(jobs) > 0 {
		return jobs, err
	}

	fetches := cs.client.PollRecords(ctx, count)
	cs.client.AllowRebalance()

	for _, fetchErr := range fetches.Errors() {
		if !errors.Is(fetchErr.Err, context.DeadlineExceeded) && !errors.Is(fetchErr.Err, context.Canceled) {
			return nil, fetchErr.Err
		}
	}

	records := fetches.Records()
	if len(records) == 0 {
		return nil, nil
	}

	jobs = make([]contractsqueue.ReservedJob, 0, len(records))
	for _, record := range records {
		tp := topicPartition{topic: record.Topic, partition: record.Partition}
		if !cs.tryAcquire(tp) {
			cs.addPending(tp, record)
			continue
		}

		rj, err := q.reserveRecord(ctx, cs, queue, record)
		if err != nil {
			cs.requeue(tp, record)
			q.releaseReserved(cs, jobs)
			return nil, err
		}
		if rj == nil {
			cs.releasePartition(tp)
			continue
		}

		jobs = append(jobs, rj)
	}

	return jobs, nil
}

func (q *Queue) receivePending(ctx context.Context, cs *consumerState, queue string, count int) ([]contractsqueue.ReservedJob, error) {
	jobs := make([]contractsqueue.ReservedJob, 0, count)

	for len(jobs) < count {
		tp, record, ok := cs.nextPending()
		if !ok {
			break
		}

		rj, err := q.reserveRecord(ctx, cs, queue, record)
		if err != nil {
			q.releaseReserved(cs, jobs)
			return nil, err
		}

		cs.removePending(tp)
		if rj == nil {
			cs.releasePartition(tp)
			continue
		}

		cs.stateMu.Lock()
		cs.inFlight[tp] = true
		cs.client.PauseFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
		cs.stateMu.Unlock()

		jobs = append(jobs, rj)
	}

	return jobs, nil
}

func (q *Queue) reserveRecord(ctx context.Context, cs *consumerState, queue string, record *kgo.Record) (contractsqueue.ReservedJob, error) {
	task, err := utils.JsonToTask(string(record.Value), q.jobStorer, q.json)
	if err != nil {
		q.sendToDLQ(ctx, record, err)
		if commitErr := commitOffset(ctx, cs.client, record.Topic, record.Partition, record.LeaderEpoch, record.Offset+1, ""); commitErr != nil {
			color.Warningf("Failed to commit skipped record: %s\n", commitErr)
		}
		return nil, nil
	}

	ledger, err := fetchLedger(ctx, cs.client, q.json, cs.groupID, record.Topic, record.Partition)
	if err != nil {
		return nil, err
	}

	attempts := attemptsFromRecord(record)
	if ledger != nil && ledger.Offset == record.Offset {
		attempts = ledger.Attempts + 1
	}

	metadata, err := q.json.MarshalString(attemptLedger{Offset: record.Offset, Attempts: attempts})
	if err != nil {
		return nil, err
	}

	if err := commitOffset(ctx, cs.client, record.Topic, record.Partition, record.LeaderEpoch, record.Offset, metadata); err != nil {
		return nil, err
	}

	return newReservedJob(record, task, attempts, q.producer, q.topicKey, queue, cs), nil
}

func (q *Queue) releaseReserved(cs *consumerState, jobs []contractsqueue.ReservedJob) {
	for _, job := range jobs {
		rj, ok := job.(*ReservedJob)
		if !ok || rj == nil || rj.record == nil {
			continue
		}
		if cs.client != nil {
			_ = commitOffset(context.Background(), cs.client, rj.record.Topic, rj.record.Partition, rj.record.LeaderEpoch, rj.record.Offset, "")
		}
		cs.rewindLocked(rj.record)
		cs.releasePartition(topicPartition{topic: rj.record.Topic, partition: rj.record.Partition})
	}
}

func (q *Queue) Close() error {
	q.cancel()

	q.consumers.Range(func(key, value any) bool {
		cs := value.(*consumerState)
		if cs.migrator != nil {
			cs.migrator.stop()
		}
		if cs.client != nil {
			cs.client.Close()
		}
		return true
	})

	return nil
}

func (q *Queue) later(delay time.Time, task contractsqueue.Task, queue string) error {
	task.Delay = time.Time{}
	payload, err := utils.TaskToJson(task, q.json)
	if err != nil {
		return err
	}

	record := &kgo.Record{
		Topic: q.topicKey.DelayTopic(queue),
		Key:   []byte(task.UUID),
		Value: []byte(payload),
		Headers: []kgo.RecordHeader{
			{Key: delayHeaderKey, Value: []byte(strconv.FormatInt(delay.UnixMilli(), 10))},
		},
	}

	return q.producer.ProduceSync(q.ctx, record).FirstErr()
}

func (q *Queue) getOrCreateConsumer(queueName string) *consumerState {
	if cs, ok := q.consumers.Load(queueName); ok {
		return cs.(*consumerState)
	}

	cs := &consumerState{
		groupID:  q.topicKey.GroupID(queueName),
		pending:  make(map[topicPartition][]*kgo.Record),
		inFlight: make(map[topicPartition]bool),
	}

	opts := make([]kgo.Opt, len(q.baseOpts))
	copy(opts, q.baseOpts)
	opts = append(opts,
		kgo.ConsumerGroup(cs.groupID),
		kgo.ConsumeTopics(q.topicKey.Topic(queueName)),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			cs.dropPartitions(revoked)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			cs.dropPartitions(lost)
		}),
	)

	client, err := kgo.NewClient(opts...)
	if err != nil {
		color.Warningf("Failed to create kafka consumer for queue [%s]: %s\n", queueName, err)
		q.consumers.Store(queueName, cs)
		return cs
	}

	cs.client = client
	cs.migrator = newDelayMigrator(q.ctx, q.producer, q.topicKey, queueName, q.baseOpts)
	q.consumers.Store(queueName, cs)

	return cs
}

func (q *Queue) sendToDLQ(ctx context.Context, record *kgo.Record, reason error) {
	dlqRecord := &kgo.Record{
		Topic: q.topicKey.DLQTopic(record.Topic),
		Key:   record.Key,
		Value: record.Value,
		Headers: append(record.Headers,
			kgo.RecordHeader{Key: "x-dlq-reason", Value: []byte(reason.Error())},
			kgo.RecordHeader{Key: "x-original-topic", Value: []byte(record.Topic)},
		),
	}
	if err := q.producer.ProduceSync(ctx, dlqRecord).FirstErr(); err != nil {
		color.Warningf("Failed to send to DLQ: %s\n", err)
	}
}

func (cs *consumerState) tryAcquire(tp topicPartition) bool {
	cs.stateMu.Lock()
	defer cs.stateMu.Unlock()

	if cs.inFlight[tp] {
		return false
	}
	cs.inFlight[tp] = true
	cs.client.PauseFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
	return true
}

func (cs *consumerState) releasePartition(tp topicPartition) {
	cs.stateMu.Lock()
	defer cs.stateMu.Unlock()

	delete(cs.inFlight, tp)
	if cs.client != nil {
		cs.client.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
	}
}

func (cs *consumerState) addPending(tp topicPartition, record *kgo.Record) {
	cs.stateMu.Lock()
	defer cs.stateMu.Unlock()
	cs.pending[tp] = append(cs.pending[tp], record)
}

func (cs *consumerState) nextPending() (topicPartition, *kgo.Record, bool) {
	cs.stateMu.Lock()
	defer cs.stateMu.Unlock()

	for tp, records := range cs.pending {
		if cs.inFlight[tp] || len(records) == 0 {
			continue
		}
		return tp, records[0], true
	}

	return topicPartition{}, nil, false
}

func (cs *consumerState) removePending(tp topicPartition) {
	cs.stateMu.Lock()
	defer cs.stateMu.Unlock()

	records := cs.pending[tp]
	if len(records) <= 1 {
		delete(cs.pending, tp)
		return
	}
	cs.pending[tp] = records[1:]
}

func (cs *consumerState) requeue(tp topicPartition, record *kgo.Record) {
	cs.stateMu.Lock()
	defer cs.stateMu.Unlock()

	cs.pending[tp] = append([]*kgo.Record{record}, cs.pending[tp]...)
	delete(cs.inFlight, tp)
	if cs.client != nil {
		cs.client.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
	}
}

func (cs *consumerState) dropPartitions(partitions map[string][]int32) {
	cs.stateMu.Lock()
	defer cs.stateMu.Unlock()

	for topic, parts := range partitions {
		for _, partition := range parts {
			tp := topicPartition{topic: topic, partition: partition}
			delete(cs.pending, tp)
			delete(cs.inFlight, tp)
			if cs.client != nil {
				cs.client.ResumeFetchPartitions(map[string][]int32{topic: {partition}})
			}
		}
	}
}

func (cs *consumerState) rewind(record *kgo.Record) {
	if cs == nil || cs.client == nil {
		return
	}

	cs.pollMu.Lock()
	defer cs.pollMu.Unlock()

	cs.rewindLocked(record)
}

func (cs *consumerState) rewindLocked(record *kgo.Record) {
	if cs == nil || cs.client == nil {
		return
	}

	cs.stateMu.Lock()
	delete(cs.pending, topicPartition{topic: record.Topic, partition: record.Partition})
	cs.stateMu.Unlock()

	cs.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
		record.Topic: {
			record.Partition: {Epoch: record.LeaderEpoch, Offset: record.Offset},
		},
	})
}

// TopicKey manages Kafka topic naming conventions.
type TopicKey struct {
	appName    string
	connection string
}

func NewTopicKey(appName string, connection string) *TopicKey {
	return &TopicKey{
		appName:    appName,
		connection: connection,
	}
}

func (t *TopicKey) Topic(queue string) string {
	return fmt.Sprintf("%s_queues_%s_%s", t.appName, t.connection, queue)
}

func (t *TopicKey) DelayTopic(queue string) string {
	return fmt.Sprintf("%s_delayed", t.Topic(queue))
}

func (t *TopicKey) DLQTopic(originalTopic string) string {
	return fmt.Sprintf("%s_dlq", originalTopic)
}

func (t *TopicKey) GroupID(queue string) string {
	return fmt.Sprintf("%s_%s_%s", t.appName, t.connection, queue)
}
