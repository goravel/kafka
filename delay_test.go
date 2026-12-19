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
			name: "value just below cutoff is read as seconds",
			headers: []kgo.RecordHeader{
				{Key: delayHeaderKey, Value: []byte("999999999999")},
			},
			want: time.Unix(999_999_999_999, 0),
		},
		{
			name: "value at cutoff is read as milliseconds",
			headers: []kgo.RecordHeader{
				{Key: delayHeaderKey, Value: []byte("1000000000000")},
			},
			want: time.UnixMilli(1_000_000_000_000),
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

func TestFormatDelayHeader(t *testing.T) {
	tests := []struct {
		name  string
		delay time.Time
		want  string
	}{
		{
			name:  "keeps sub-second milliseconds",
			delay: time.UnixMilli(1_700_000_000_500),
			want:  "1700000000500",
		},
		{
			name:  "whole second still encodes as milliseconds",
			delay: time.Unix(1_700_000_000, 0),
			want:  "1700000000000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, string(formatDelayHeader(tt.delay)))
		})
	}
}
