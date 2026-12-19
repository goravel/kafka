package kafka

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestParseDelayHeader(t *testing.T) {
	deadline := time.UnixMilli(1_700_000_000_500)
	legacy := time.Unix(1_700_000_000, 0)

	tests := []struct {
		name    string
		headers []kgo.RecordHeader
		want    time.Time
		wantNow bool
	}{
		{
			name: "millisecond deadline keeps its exact instant",
			headers: []kgo.RecordHeader{
				{Key: delayHeaderKey, Value: []byte(strconv.FormatInt(deadline.UnixMilli(), 10))},
			},
			want: deadline,
		},
		{
			name: "second-sized value is read as legacy seconds",
			headers: []kgo.RecordHeader{
				{Key: delayHeaderKey, Value: []byte(strconv.FormatInt(legacy.Unix(), 10))},
			},
			want: legacy,
		},
		{
			name:    "missing header returns the current time",
			wantNow: true,
		},
		{
			name: "malformed header returns the current time",
			headers: []kgo.RecordHeader{
				{Key: delayHeaderKey, Value: []byte("not-a-number")},
			},
			wantNow: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseDelayHeader(&kgo.Record{Headers: tt.headers})
			if tt.wantNow {
				assert.WithinDuration(t, time.Now(), got, time.Second)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}
