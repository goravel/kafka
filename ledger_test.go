package kafka

import (
	"testing"

	"github.com/goravel/framework/foundation/json"
	"github.com/stretchr/testify/assert"
)

func TestParseLedger_MetadataFallback(t *testing.T) {
	metadata := func(s string) *string { return &s }

	tests := []struct {
		name     string
		metadata *string
		offset   int64
		want     *attemptLedger
	}{
		{name: "nil metadata returns nil", metadata: nil, offset: 1, want: nil},
		{name: "empty metadata returns nil", metadata: metadata(""), offset: 1, want: nil},
		{name: "malformed JSON returns nil", metadata: metadata("{invalid"), offset: 1, want: nil},
		{
			name:     "offset mismatch returns nil",
			metadata: metadata(`{"offset":1,"attempts":2}`),
			offset:   2,
			want:     nil,
		},
		{
			name:     "negative attempts returns nil",
			metadata: metadata(`{"offset":1,"attempts":-1}`),
			offset:   1,
			want:     nil,
		},
		{
			name:     "valid metadata returns ledger",
			metadata: metadata(`{"offset":1,"attempts":2}`),
			offset:   1,
			want:     &attemptLedger{Offset: 1, Attempts: 2},
		},
		{
			name:     "zero attempts returns ledger",
			metadata: metadata(`{"offset":1,"attempts":0}`),
			offset:   1,
			want:     &attemptLedger{Offset: 1, Attempts: 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, parseLedger(tt.metadata, tt.offset, json.New()))
		})
	}
}
