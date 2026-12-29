package ingest

import (
	"context"

	"go.kenn.io/agentsview/internal/db"
)

// MiniMax keeps stable message IDs across compaction. Its separate usage
// ledger remains authoritative even when the transcript loses rows.
func reconcileMiniMaxHistory(
	ctx context.Context, result HistoryResult, prior PriorSession, options ContentOptions,
) (HistoryResult, error) {
	candidate := &result.Candidate
	fresh := candidate.Messages
	last := lastCompactBoundary(fresh)
	if last < 0 || options.ArchiveContent.UsageOnly() {
		return result, ctx.Err()
	}
	if err := prior.loadMessages(ctx); err != nil {
		return HistoryResult{}, err
	}
	present := make(map[string]bool, len(fresh))
	for _, m := range fresh {
		present[m.SourceUUID] = true
	}
	// Both streams are in producer timestamp order. Stop at the marker
	// so edits and removals in the live tail still take effect.
	var merged []db.Message
	next := 0
	for _, old := range prior.Messages {
		if err := ctx.Err(); err != nil {
			return HistoryResult{}, err
		}
		if old.SourceUUID == "" || present[old.SourceUUID] {
			continue
		}
		stamp, err := db.ParseTimestamp(old.Timestamp)
		if err != nil {
			return HistoryResult{}, err
		}
		for next <= last {
			current, err := db.ParseTimestamp(fresh[next].Timestamp)
			if err != nil {
				return HistoryResult{}, err
			}
			if !current.Before(stamp) {
				break
			}
			merged = append(merged, fresh[next])
			next++
		}
		if next > last {
			break
		}
		merged = append(merged, old)
		result.PriorContributed = true
	}
	if !result.PriorContributed {
		return result, ctx.Err()
	}
	merged = append(merged, fresh[next:]...)
	for i := range merged {
		merged[i].Ordinal = i
	}
	candidate.Messages, _ = ApplyBlockedResultCategories(merged, options.BlockedResultCategories)
	if prior.Session.FirstMessage != nil {
		candidate.Session.FirstMessage = cloneStringPtr(prior.Session.FirstMessage)
	}
	result.Action = HistoryMerge
	err := ApplySessionMessageDerivedFieldsContext(ctx, &candidate.Session, candidate.Messages, false)
	return result, err
}
