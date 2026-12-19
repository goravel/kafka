package kafka

import (
	"slices"
	"testing"

	contractsqueue "github.com/goravel/framework/contracts/queue"
	"github.com/goravel/framework/foundation/json"
	"github.com/goravel/framework/queue/utils"
	"github.com/stretchr/testify/assert"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestAttemptsFromRecord(t *testing.T) {
	tests := []struct {
		name    string
		headers []kgo.RecordHeader
		want    int
	}{
		{name: "no header returns 1", headers: nil, want: 1},
		{
			name:    "header 1 returns 2",
			headers: []kgo.RecordHeader{{Key: attemptsHeaderKey, Value: []byte("1")}},
			want:    2,
		},
		{
			name:    "invalid header returns 1",
			headers: []kgo.RecordHeader{{Key: attemptsHeaderKey, Value: []byte("invalid")}},
			want:    1,
		},
		{
			name:    "negative header returns 1",
			headers: []kgo.RecordHeader{{Key: attemptsHeaderKey, Value: []byte("-1")}},
			want:    1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, attemptsFromRecord(&kgo.Record{Headers: tt.headers}))
		})
	}
}

func TestRecordHeaders(t *testing.T) {
	tests := []struct {
		name     string
		headers  []kgo.RecordHeader
		attempts int
		want     []kgo.RecordHeader
	}{
		{
			name:     "replaces existing attempts header",
			headers:  []kgo.RecordHeader{{Key: attemptsHeaderKey, Value: []byte("1")}},
			attempts: 2,
			want:     []kgo.RecordHeader{{Key: attemptsHeaderKey, Value: []byte("2")}},
		},
		{
			name:     "removes delay header",
			headers:  []kgo.RecordHeader{{Key: delayHeaderKey, Value: []byte("100")}},
			attempts: 1,
			want:     []kgo.RecordHeader{{Key: attemptsHeaderKey, Value: []byte("1")}},
		},
		{
			name:     "keeps custom header",
			headers:  []kgo.RecordHeader{{Key: "X-Custom", Value: []byte("value")}},
			attempts: 3,
			want: []kgo.RecordHeader{
				{Key: "X-Custom", Value: []byte("value")},
				{Key: attemptsHeaderKey, Value: []byte("3")},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := recordHeaders(&kgo.Record{Headers: tt.headers}, tt.attempts)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestRecordHeaders_DoesNotMutateInput(t *testing.T) {
	headers := []kgo.RecordHeader{
		{Key: attemptsHeaderKey, Value: []byte("1")},
		{Key: delayHeaderKey, Value: []byte("100")},
	}
	original := slices.Clone(headers)

	recordHeaders(&kgo.Record{Headers: headers}, 2)

	assert.Equal(t, original, headers)
}

func TestReservedJob_Task(t *testing.T) {
	task := contractsqueue.Task{
		UUID: "task-test",
		ChainJob: contractsqueue.ChainJob{
			Job:  &MockJob{},
			Args: []contractsqueue.Arg{{Type: "string", Value: "hello"}},
		},
	}

	reservedJob := newReservedJob(&kgo.Record{}, task, 1, nil, nil, "default", nil)

	assert.Equal(t, 1, reservedJob.Attempts())
	assert.Equal(t, task, reservedJob.Task())
}

func TestTaskToJson(t *testing.T) {
	task := contractsqueue.Task{
		UUID: "test-uuid",
		ChainJob: contractsqueue.ChainJob{
			Job: &MockJob{},
		},
	}

	result, err := utils.TaskToJson(task, json.New())

	assert.NoError(t, err)
	assert.Contains(t, result, `"uuid":"test-uuid"`)
	assert.Contains(t, result, `"signature":"mock"`)
}
