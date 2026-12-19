package kafka

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	contractsfoundation "github.com/goravel/framework/contracts/foundation"
	contractsqueue "github.com/goravel/framework/contracts/queue"
	"github.com/goravel/framework/errors"
	"github.com/goravel/framework/foundation/json"
	mocksconfig "github.com/goravel/framework/mocks/config"
	mocksqueue "github.com/goravel/framework/mocks/queue"
	"github.com/goravel/framework/queue/utils"
	"github.com/goravel/framework/support/env"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type QueueTestSuite struct {
	suite.Suite
	mockJobStorer *mocksqueue.JobStorer
	ctx           context.Context
	queue         *Queue
	docker        *Docker
}

func TestQueueTestSuite(t *testing.T) {
	if env.IsWindows() {
		t.Skip("Skipping tests of using docker")
	}

	suite.Run(t, &QueueTestSuite{})
}

func (s *QueueTestSuite) SetupSuite() {
	producers.Clear()

	mockConfig := mocksconfig.NewConfig(s.T())
	docker := initDocker(mockConfig)

	// Mock for BuildBaseOpts (called by NewQueue -> GetProducer)
	mockGetProducer(mockConfig, docker)

	// Mock for NewQueue
	mockConfig.EXPECT().GetString("app.name", "goravel").Return("test").Once()
	mockConfig.EXPECT().GetString(fmt.Sprintf("queue.connections.%s.connection", testConnection), "default").Return(testConnection).Once()

	// Mock for BuildBaseOpts (called by NewQueue for baseOpts)
	brokers := fmt.Sprintf("%s:%d", docker.host, docker.port)
	mockBuildBaseOpts(mockConfig, testConnection, brokers, "")

	mockQueue := mocksqueue.NewQueue(s.T())
	s.mockJobStorer = mocksqueue.NewJobStorer(s.T())
	mockQueue.EXPECT().JobStorer().Return(s.mockJobStorer).Once()

	s.ctx = context.Background()

	queue, err := NewQueue(s.ctx, mockConfig, mockQueue, json.New(), testConnection)
	s.Require().NoError(err)

	s.docker = docker
	s.queue = queue
}

func (s *QueueTestSuite) TearDownSuite() {
	if s.queue != nil {
		s.NoError(s.queue.Close())
	}
	if s.docker != nil {
		s.NoError(s.docker.Shutdown())
	}
}

func (s *QueueTestSuite) SetupTest() {
	producers.Clear()
}

func (s *QueueTestSuite) TestDriver() {
	s.Equal("custom", s.queue.Driver())
}

func (s *QueueTestSuite) TestPush() {
	s.Run("no delay", func() {
		queue := "push-no-delay"
		task := contractsqueue.Task{
			UUID: "push-no-delay-uuid",
			ChainJob: contractsqueue.ChainJob{
				Job:  &MockJob{},
				Args: testArgs,
			},
		}

		s.NoError(s.queue.Push(task, queue))

		s.mockJobStorer.EXPECT().Get(task.Job.Signature()).Return(&MockJob{}, nil).Once()

		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		defer cancel()

		jobs, err := s.queue.Receive(ctx, queue, 1)
		s.NoError(err)
		s.Len(jobs, 1)
		s.Equal(task.Job.Signature(), jobs[0].Task().Job.Signature())
		s.Equal(task.UUID, jobs[0].Task().UUID)

		s.NoError(jobs[0].Delete())
	})

	s.Run("delay", func() {
		queue := "push-delay"
		task := contractsqueue.Task{
			UUID: "push-delay-uuid",
			ChainJob: contractsqueue.ChainJob{
				Job:   &MockJob{},
				Args:  testArgs,
				Delay: time.Now().Add(3 * time.Second),
			},
		}

		s.NoError(s.queue.Push(task, queue))

		// Should not be available immediately on main topic
		ctx1, cancel1 := context.WithTimeout(s.ctx, 1*time.Second)
		defer cancel1()
		jobs, err := s.queue.Receive(ctx1, queue, 1)
		s.NoError(err)
		s.Empty(jobs)

		// Wait for delay to pass + migration
		time.Sleep(4 * time.Second)

		s.mockJobStorer.EXPECT().Get(task.Job.Signature()).Return(&MockJob{}, nil).Once()

		ctx2, cancel2 := context.WithTimeout(s.ctx, 10*time.Second)
		defer cancel2()
		jobs, err = s.queue.Receive(ctx2, queue, 1)
		s.NoError(err)
		s.Len(jobs, 1)
		s.Equal(task.UUID, jobs[0].Task().UUID)

		s.NoError(jobs[0].Delete())
	})
}

func (s *QueueTestSuite) TestPop() {
	s.Run("no job", func() {
		queue := "pop-no-job"
		job, err := s.queue.Pop(queue)

		s.NotNil(err)
		s.True(errors.Is(err, errors.QueueDriverNoJobFound))
		s.Nil(job)
	})

	s.Run("success", func() {
		queue := "pop-success"
		task := contractsqueue.Task{
			UUID: "pop-success-uuid",
			ChainJob: contractsqueue.ChainJob{
				Job:  &MockJob{},
				Args: testArgs,
			},
			Chain: []contractsqueue.ChainJob{
				{
					Job:  &MockJob{},
					Args: testArgs,
				},
			},
		}

		s.NoError(s.queue.Push(task, queue))
		time.Sleep(2 * time.Second)

		s.mockJobStorer.EXPECT().Get(task.Job.Signature()).Return(&MockJob{}, nil).Twice()

		job, err := s.queue.Pop(queue)
		s.NoError(err)
		s.NotNil(job)
		s.Equal(task.Job.Signature(), job.Task().Job.Signature())
		s.Equal(len(task.Args), len(job.Task().Args))
		s.Len(job.Task().Chain, 1)
		s.Equal(task.Chain[0].Job.Signature(), job.Task().Chain[0].Job.Signature())

		s.NoError(job.Delete())
	})
}

func (s *QueueTestSuite) TestReceive() {
	s.Run("no messages", func() {
		queue := "receive-empty"
		ctx, cancel := context.WithTimeout(s.ctx, 1*time.Second)
		defer cancel()

		jobs, err := s.queue.Receive(ctx, queue, 5)
		s.NoError(err)
		s.Empty(jobs)
	})

	s.Run("single message", func() {
		queue := "receive-single"
		task := contractsqueue.Task{
			UUID: "receive-single-uuid",
			ChainJob: contractsqueue.ChainJob{
				Job:  &MockJob{},
				Args: testArgs,
			},
		}

		s.NoError(s.queue.Push(task, queue))
		time.Sleep(2 * time.Second)

		s.mockJobStorer.EXPECT().Get(task.Job.Signature()).Return(&MockJob{}, nil).Once()

		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		defer cancel()

		jobs, err := s.queue.Receive(ctx, queue, 5)
		s.NoError(err)
		s.Len(jobs, 1)
		s.Equal(task.UUID, jobs[0].Task().UUID)

		s.NoError(jobs[0].Delete())
	})

	s.Run("multiple messages", func() {
		queue := "receive-multiple"
		tasks := make([]contractsqueue.Task, 3)
		for i := 0; i < 3; i++ {
			tasks[i] = contractsqueue.Task{
				UUID: fmt.Sprintf("receive-multi-uuid-%d", i),
				ChainJob: contractsqueue.ChainJob{
					Job:  &MockJob{},
					Args: testArgs,
				},
			}
			s.NoError(s.queue.Push(tasks[i], queue))
		}

		time.Sleep(2 * time.Second)

		s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Times(3)

		for i := 0; i < 3; i++ {
			ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			jobs, err := s.queue.Receive(ctx, queue, 5)
			cancel()
			s.NoError(err)
			s.Require().Len(jobs, 1)
			s.NoError(jobs[0].Delete())
		}
	})
}

func (s *QueueTestSuite) TestReceiveCommitPreventsRedelivery() {
	queue := "receive-commit"
	task := contractsqueue.Task{
		UUID: "commit-test-uuid",
		ChainJob: contractsqueue.ChainJob{
			Job:  &MockJob{},
			Args: testArgs,
		},
	}

	s.NoError(s.queue.Push(task, queue))
	time.Sleep(2 * time.Second)

	s.mockJobStorer.EXPECT().Get(task.Job.Signature()).Return(&MockJob{}, nil).Once()

	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()

	jobs, err := s.queue.Receive(ctx, queue, 1)
	s.NoError(err)
	s.Len(jobs, 1)

	// Commit (Delete)
	s.NoError(jobs[0].Delete())

	// Subsequent receive should return nothing
	ctx2, cancel2 := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel2()

	jobs2, err := s.queue.Receive(ctx2, queue, 1)
	s.NoError(err)
	s.Empty(jobs2)
}

func (s *QueueTestSuite) TestFirstDeliveryAttempts() {
	queue := "first-delivery-attempts"
	uuid := "first-delivery-uuid"
	s.pushTask(s.queue, queue, uuid)
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Once()

	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	jobs, err := s.queue.Receive(ctx, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(1, jobs[0].Attempts())
	s.Equal(uuid, jobs[0].Task().UUID)
	s.NoError(jobs[0].Delete())
}

func (s *QueueTestSuite) TestCrashRedeliveryIncrementsAttempts() {
	queue := "crash-redelivery"
	uuid := "crash-redelivery-uuid"
	first := s.newQueue()
	s.pushTask(first, queue, uuid)
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Twice()

	ctx1, cancel1 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel1()
	jobs, err := first.Receive(ctx1, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(1, jobs[0].Attempts())
	s.NoError(first.Close())

	fresh := s.newQueue()
	defer func() { s.NoError(fresh.Close()) }()

	ctx2, cancel2 := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel2()
	jobs, err = fresh.Receive(ctx2, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(2, jobs[0].Attempts())
	s.Equal(uuid, jobs[0].Task().UUID)
	s.NoError(jobs[0].Delete())
}

func (s *QueueTestSuite) TestDeleteIsFinal() {
	queue := "delete-final"
	uuid := "delete-final-uuid"
	first := s.newQueue()
	s.pushTask(first, queue, uuid)
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Once()

	ctx1, cancel1 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel1()
	jobs, err := first.Receive(ctx1, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(1, jobs[0].Attempts())
	s.NoError(jobs[0].Delete())
	s.NoError(first.Close())

	fresh := s.newQueue()
	defer func() { s.NoError(fresh.Close()) }()

	ctx2, cancel2 := context.WithTimeout(s.ctx, 3*time.Second)
	defer cancel2()
	jobs, err = fresh.Receive(ctx2, queue, 1)
	s.NoError(err)
	s.Empty(jobs)
}

func (s *QueueTestSuite) TestFailedDeleteKeepsRecordRedeliverable() {
	queue := "failed-delete"
	uuid := "failed-delete-uuid"
	first := s.newQueue()
	s.pushTask(first, queue, uuid)
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Twice()

	ctx1, cancel1 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel1()
	jobs, err := first.Receive(ctx1, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	job := jobs[0]
	s.Equal(1, job.Attempts())

	s.NoError(first.Close())
	s.Error(job.Delete())
	s.False(job.(*ReservedJob).finished.Load())

	fresh := s.newQueue()
	defer func() { s.NoError(fresh.Close()) }()

	ctx2, cancel2 := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel2()
	jobs, err = fresh.Receive(ctx2, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(2, jobs[0].Attempts())
	s.Equal(uuid, jobs[0].Task().UUID)
	s.NoError(jobs[0].Delete())
}

func (s *QueueTestSuite) TestFailedReleaseKeepsRecordRedeliverable() {
	queue := "failed-release"
	uuid := "failed-release-uuid"
	first := s.newQueue()
	s.pushTask(first, queue, uuid)
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Twice()

	ctx1, cancel1 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel1()
	jobs, err := first.Receive(ctx1, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	job := jobs[0]
	s.Equal(1, job.Attempts())

	s.NoError(first.Close())
	s.Error(job.Release(0))
	s.False(job.(*ReservedJob).finished.Load())

	fresh := s.newQueue()
	defer func() { s.NoError(fresh.Close()) }()

	ctx2, cancel2 := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel2()
	jobs, err = fresh.Receive(ctx2, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(2, jobs[0].Attempts())
	s.Equal(uuid, jobs[0].Task().UUID)
}

func (s *QueueTestSuite) TestRewindClearsPending() {
	queue := "rewind-pending"
	first := s.newQueue()
	for i := 0; i < 3; i++ {
		s.pushTask(first, queue, fmt.Sprintf("rewind-pending-uuid-%d", i))
	}
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Once()

	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	jobs, err := first.Receive(ctx, queue, 3)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	rj := jobs[0].(*ReservedJob)
	tp := topicPartition{topic: rj.record.Topic, partition: rj.record.Partition}

	cs := rj.consumer
	cs.stateMu.Lock()
	pendingBefore := len(cs.pending[tp])
	cs.stateMu.Unlock()
	s.Require().Greater(pendingBefore, 0)

	cs.rewind(rj.record)
	cs.stateMu.Lock()
	pendingAfter := len(cs.pending[tp])
	cs.stateMu.Unlock()
	s.Zero(pendingAfter)

	s.NoError(first.Close())
}

func (s *QueueTestSuite) TestReleaseImmediate() {
	queue := "release-immediate"
	uuid := "release-immediate-uuid"
	s.pushTask(s.queue, queue, uuid)
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Twice()

	ctx1, cancel1 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel1()
	jobs, err := s.queue.Receive(ctx1, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(1, jobs[0].Attempts())
	s.Equal(uuid, jobs[0].Task().UUID)
	s.NoError(jobs[0].Release(0))

	ctx2, cancel2 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel2()
	jobs, err = s.queue.Receive(ctx2, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(2, jobs[0].Attempts())
	s.Equal(uuid, jobs[0].Task().UUID)
	s.NoError(jobs[0].Delete())

	ctx3, cancel3 := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel3()
	jobs, err = s.queue.Receive(ctx3, queue, 1)
	s.NoError(err)
	s.Empty(jobs)
}

func (s *QueueTestSuite) TestReleaseDelayed() {
	queue := "release-delayed"
	uuid := "release-delayed-uuid"
	s.pushTask(s.queue, queue, uuid)
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Twice()

	ctx1, cancel1 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel1()
	jobs, err := s.queue.Receive(ctx1, queue, 1)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(1, jobs[0].Attempts())
	s.NoError(jobs[0].Release(3 * time.Second))

	ctx2, cancel2 := context.WithTimeout(s.ctx, 1*time.Second)
	defer cancel2()
	jobs, err = s.queue.Receive(ctx2, queue, 1)
	s.NoError(err)
	s.Empty(jobs)

	var retry contractsqueue.ReservedJob
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		wait := time.Until(deadline)
		if wait > time.Second {
			wait = time.Second
		}
		pollCtx, pollCancel := context.WithTimeout(s.ctx, wait)
		jobs, err = s.queue.Receive(pollCtx, queue, 1)
		pollCancel()
		s.NoError(err)
		if len(jobs) > 0 {
			retry = jobs[0]
			break
		}
	}
	s.Require().NotNil(retry)
	s.Equal(2, retry.Attempts())
	s.Equal(uuid, retry.Task().UUID)
	s.NoError(retry.Delete())
}

func (s *QueueTestSuite) TestBatchReceiveAndDelete() {
	queue := "batch-receive"
	for i := 0; i < 3; i++ {
		s.pushTask(s.queue, queue, fmt.Sprintf("batch-receive-uuid-%d", i))
	}
	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Times(3)

	ctx1, cancel1 := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel1()
	jobs, err := s.queue.Receive(ctx1, queue, 3)
	s.Require().NoError(err)
	s.Require().Len(jobs, 1)
	s.Equal(1, jobs[0].Attempts())
	firstJob := jobs[0]
	seen := map[string]bool{firstJob.Task().UUID: true}

	ctx2, cancel2 := context.WithTimeout(s.ctx, 1*time.Second)
	defer cancel2()
	jobs, err = s.queue.Receive(ctx2, queue, 1)
	s.NoError(err)
	s.Empty(jobs)

	s.NoError(firstJob.Delete())

	for len(seen) < 3 {
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		jobs, err := s.queue.Receive(ctx, queue, 1)
		cancel()
		s.Require().NoError(err)
		s.Require().Len(jobs, 1)
		s.Equal(1, jobs[0].Attempts())
		seen[jobs[0].Task().UUID] = true
		s.NoError(jobs[0].Delete())
	}

	ctx3, cancel3 := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel3()
	jobs, err = s.queue.Receive(ctx3, queue, 1)
	s.NoError(err)
	s.Empty(jobs)
}

func (s *QueueTestSuite) TestMultiPartitionReceive() {
	queue := "multi-partition"
	topic := s.queue.topicKey.Topic(queue)
	s.createTopic(topic, 2)

	for i := 0; i < 2; i++ {
		task := contractsqueue.Task{
			UUID: fmt.Sprintf("multi-partition-uuid-%d", i),
			ChainJob: contractsqueue.ChainJob{
				Job:  &MockJob{},
				Args: testArgs,
			},
		}
		payload, err := utils.TaskToJson(task, json.New())
		s.Require().NoError(err)
		record := &kgo.Record{
			Topic:     topic,
			Partition: int32(i),
			Key:       []byte(task.UUID),
			Value:     []byte(payload),
		}
		s.Require().NoError(s.queue.producer.ProduceSync(s.ctx, record).FirstErr())
	}

	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Times(2)

	var jobs []contractsqueue.ReservedJob
	deadline := time.Now().Add(15 * time.Second)
	for len(jobs) < 2 && time.Now().Before(deadline) {
		wait := time.Until(deadline)
		if wait > 2*time.Second {
			wait = 2 * time.Second
		}
		ctx, cancel := context.WithTimeout(s.ctx, wait)
		received, err := s.queue.Receive(ctx, queue, 2)
		cancel()
		s.Require().NoError(err)
		jobs = append(jobs, received...)
	}
	s.Require().Len(jobs, 2)

	partitions := map[int32]bool{}
	for _, job := range jobs {
		s.Equal(1, job.Attempts())
		partitions[job.(*ReservedJob).record.Partition] = true
	}
	s.Len(partitions, 2)

	for _, job := range jobs {
		s.NoError(job.Delete())
	}

	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel()
	jobs, err := s.queue.Receive(ctx, queue, 2)
	s.NoError(err)
	s.Empty(jobs)
}

func (s *QueueTestSuite) TestReserveErrorRewindsEarlierJobs() {
	queue := "reserve-error-rollback"
	topic := s.queue.topicKey.Topic(queue)
	s.createTopic(topic, 2)

	uuids := []string{"reserve-error-uuid-0", "reserve-error-uuid-1"}
	for i, uuid := range uuids {
		task := contractsqueue.Task{
			UUID: uuid,
			ChainJob: contractsqueue.ChainJob{
				Job:  &MockJob{},
				Args: testArgs,
			},
		}
		payload, err := utils.TaskToJson(task, json.New())
		s.Require().NoError(err)
		record := &kgo.Record{
			Topic:     topic,
			Partition: int32(i),
			Key:       []byte(uuid),
			Value:     []byte(payload),
		}
		s.Require().NoError(s.queue.producer.ProduceSync(s.ctx, record).FirstErr())
	}

	s.mockJobStorer.EXPECT().Get("mock").Return(&MockJob{}, nil).Times(4)

	realJSON := s.queue.json
	s.queue.json = &failingMarshalJson{json: realJSON, failFrom: 2}
	defer func() { s.queue.json = realJSON }()

	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	jobs, err := s.queue.Receive(ctx, queue, 2)
	cancel()
	s.Error(err)
	s.Empty(jobs)

	s.queue.json = realJSON

	seen := map[string]int{}
	for len(seen) < 2 {
		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		jobs, err = s.queue.Receive(ctx, queue, 2)
		cancel()
		s.Require().NoError(err)
		s.Require().NotEmpty(jobs)
		for _, job := range jobs {
			seen[job.Task().UUID] = job.Attempts()
			s.NoError(job.Delete())
		}
	}
	s.Equal(map[string]int{uuids[0]: 1, uuids[1]: 1}, seen)
}

func (s *QueueTestSuite) createTopic(topic string, partitions int32) {
	admin, err := kgo.NewClient(kgo.SeedBrokers(fmt.Sprintf("%s:%d", s.docker.host, s.docker.port)))
	s.Require().NoError(err)
	defer admin.Close()

	req := kmsg.NewPtrCreateTopicsRequest()
	reqTopic := kmsg.NewCreateTopicsRequestTopic()
	reqTopic.Topic = topic
	reqTopic.NumPartitions = partitions
	reqTopic.ReplicationFactor = 1
	req.Topics = append(req.Topics, reqTopic)
	resp, err := req.RequestWith(s.ctx, admin)
	s.Require().NoError(err)
	for _, t := range resp.Topics {
		s.Require().NoError(kerr.ErrorForCode(t.ErrorCode))
	}
}

func (s *QueueTestSuite) newQueue() *Queue {
	producers.Clear()

	mockConfig := mocksconfig.NewConfig(s.T())
	mockConfig.EXPECT().GetString(fmt.Sprintf("queue.connections.%s.connection", testConnection), "default").Return(testConnection).Once()
	mockGetProducer(mockConfig, s.docker)
	mockBuildBaseOpts(mockConfig, testConnection, fmt.Sprintf("%s:%d", s.docker.host, s.docker.port), "")
	mockConfig.EXPECT().GetString("app.name", "goravel").Return("test").Once()

	mockQueue := mocksqueue.NewQueue(s.T())
	mockQueue.EXPECT().JobStorer().Return(s.mockJobStorer).Once()

	queue, err := NewQueue(s.ctx, mockConfig, mockQueue, json.New(), testConnection)
	s.Require().NoError(err)

	return queue
}

func (s *QueueTestSuite) pushTask(target *Queue, queue, uuid string) {
	task := contractsqueue.Task{
		UUID: uuid,
		ChainJob: contractsqueue.ChainJob{
			Job:  &MockJob{},
			Args: testArgs,
		},
	}
	s.Require().NoError(target.Push(task, queue))
}

func TestTopicKey(t *testing.T) {
	topicKey := NewTopicKey("test-app", "test-conn")

	t.Run("Topic", func(t *testing.T) {
		assert.Equal(t, "test-app_queues_test-conn_test-queue", topicKey.Topic("test-queue"))
	})

	t.Run("DelayTopic", func(t *testing.T) {
		assert.Equal(t, "test-app_queues_test-conn_test-queue_delayed", topicKey.DelayTopic("test-queue"))
	})

	t.Run("DLQTopic", func(t *testing.T) {
		assert.Equal(t, "test-app_queues_test-conn_test-queue_dlq", topicKey.DLQTopic("test-app_queues_test-conn_test-queue"))
	})

	t.Run("GroupID", func(t *testing.T) {
		assert.Equal(t, "test-app_test-conn_test-queue", topicKey.GroupID("test-queue"))
	})
}

var testArgs = []contractsqueue.Arg{
	{Type: "bool", Value: true},
	{Type: "int", Value: 1},
	{Type: "string", Value: "test"},
	{Type: "[]string", Value: []string{"test", "test2"}},
}

type failingMarshalJson struct {
	json     contractsfoundation.Json
	mu       sync.Mutex
	calls    int
	failFrom int
}

func (f *failingMarshalJson) Marshal(v any) ([]byte, error) {
	return f.json.Marshal(v)
}

func (f *failingMarshalJson) Unmarshal(b []byte, v any) error {
	return f.json.Unmarshal(b, v)
}

func (f *failingMarshalJson) MarshalString(v any) (string, error) {
	f.mu.Lock()
	f.calls++
	calls := f.calls
	f.mu.Unlock()
	if calls >= f.failFrom {
		return "", fmt.Errorf("marshal failed")
	}
	return f.json.MarshalString(v)
}

func (f *failingMarshalJson) UnmarshalString(s string, v any) error {
	return f.json.UnmarshalString(s, v)
}

type MockJob struct{}

func (m *MockJob) Signature() string {
	return "mock"
}

func (m *MockJob) Handle(args ...any) error {
	return nil
}
