package kafka

import (
	"context"

	contractsfoundation "github.com/goravel/framework/contracts/foundation"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type attemptLedger struct {
	Offset   int64 `json:"offset"`
	Attempts int   `json:"attempts"`
}

func fetchLedger(ctx context.Context, cl *kgo.Client, json contractsfoundation.Json, group, topic string, partition int32) (*attemptLedger, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	req.RequireStable = true

	reqGroup := kmsg.NewOffsetFetchRequestGroup()
	reqGroup.Group = group
	if memberID, generation := cl.GroupMetadata(); memberID != "" {
		reqGroup.MemberID = &memberID
		reqGroup.MemberEpoch = generation
	}

	reqTopic := kmsg.NewOffsetFetchRequestGroupTopic()
	reqTopic.Topic = topic
	reqTopic.Partitions = []int32{partition}
	reqGroup.Topics = append(reqGroup.Topics, reqTopic)
	req.Groups = append(req.Groups, reqGroup)

	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return nil, err
	}
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return nil, err
	}

	for _, rg := range resp.Groups {
		if err := kerr.ErrorForCode(rg.ErrorCode); err != nil {
			return nil, err
		}
		for _, rt := range rg.Topics {
			for _, rp := range rt.Partitions {
				if err := kerr.ErrorForCode(rp.ErrorCode); err != nil {
					return nil, err
				}
				return parseLedger(rp.Metadata, rp.Offset, json), nil
			}
		}
	}

	return nil, nil
}

func parseLedger(metadata *string, offset int64, json contractsfoundation.Json) *attemptLedger {
	if metadata == nil || *metadata == "" {
		return nil
	}

	var ledger attemptLedger
	if err := json.UnmarshalString(*metadata, &ledger); err != nil {
		return nil
	}
	if offset != ledger.Offset || ledger.Attempts < 0 {
		return nil
	}

	return &ledger
}

func commitOffset(ctx context.Context, cl *kgo.Client, topic string, partition int32, leaderEpoch int32, offset int64, metadata string) error {
	meta := metadata
	ctx = kgo.PreCommitFnContext(ctx, func(req *kmsg.OffsetCommitRequest) error {
		for i := range req.Topics {
			if req.Topics[i].Topic != topic {
				continue
			}
			for j := range req.Topics[i].Partitions {
				if req.Topics[i].Partitions[j].Partition == partition {
					req.Topics[i].Partitions[j].Metadata = &meta
				}
			}
		}
		return nil
	})

	var commitErr error
	cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{
		topic: {partition: {Epoch: leaderEpoch, Offset: offset}},
	}, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			commitErr = err
			return
		}
		if resp == nil {
			return
		}
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					commitErr = err
					return
				}
			}
		}
	})

	return commitErr
}
