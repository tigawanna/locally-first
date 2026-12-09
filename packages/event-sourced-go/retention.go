package eventsourced

import (
	"context"
	"fmt"
)

// RowVersionPruneResult counts the watermarks PruneRowVersions removed.
type RowVersionPruneResult struct {
	Removed int `json:"removed"`
	Kept    int `json:"kept"`
}

// PruneRowVersions removes row watermarks (es_rowversions) that can no longer
// protect anything. Without it the table keeps one entry for every key ever
// touched, including rows deleted long ago.
//
// A watermark exists so an older replayed event cannot overwrite newer state.
// It is dropped only when all of these hold:
//
//   - the row no longer exists (live rows keep theirs: it is the baseVersion
//     sent for conflict detection);
//   - its globalSeq is at or below the pull cursor minus PullOverlap, so no
//     pull can return an older event for it again;
//   - no unsynced outbox event and no unresolved inbox event names the row.
//
// After a backend reset the engine pulls from zero, but in server order: an
// old insert for a pruned row is followed by its delete in the same pull, so
// the row ends deleted.
func (e *Engine) PruneRowVersions(ctx context.Context) (RowVersionPruneResult, error) {
	var result RowVersionPruneResult
	if e.isClosed() {
		return result, ErrClosed
	}
	cursor, err := e.readPullCursor(ctx)
	if err != nil {
		return result, err
	}
	safe := cursor - int64(e.cfg.PullOverlap)
	if safe <= 0 {
		return result, nil
	}

	rowVersions := quoteIdent(e.schema.RowVersions())
	outbox := quoteIdent(e.schema.Outbox())
	inbox := quoteIdent(e.schema.Inbox())
	err = e.db.Write(ctx, func(tx Executor) error {
		candidates, err := scanRows(ctx, tx,
			"SELECT rv.collection_id, rv.key FROM "+rowVersions+" rv"+
				" WHERE rv.global_seq IS NOT NULL AND rv.global_seq <= ?"+
				" AND NOT EXISTS (SELECT 1 FROM "+outbox+" o WHERE o.collection_id = rv.collection_id"+
				" AND o.key = rv.key AND o.is_synced = 0)"+
				" AND NOT EXISTS (SELECT 1 FROM "+inbox+" i WHERE i.collection_id = rv.collection_id"+
				" AND i.key = rv.key AND i.is_synced = 0)"+
				" ORDER BY rv.global_seq", safe)
		if err != nil {
			return err
		}
		for _, candidate := range candidates {
			collection := textValue(candidate, "collection_id")
			key := textValue(candidate, "key")
			store, ok := e.stores[collection]
			if !ok {
				// Unknown to this build: keep it, a newer build may need it.
				result.Kept++
				continue
			}
			row, err := store.Get(ctx, tx, key)
			if err != nil {
				return fmt.Errorf("es: prune rowversions read %s/%s: %w", collection, key, err)
			}
			if row != nil {
				result.Kept++
				continue
			}
			if _, err := tx.ExecContext(ctx,
				"DELETE FROM "+rowVersions+" WHERE collection_id = ? AND key = ?", collection, key); err != nil {
				return err
			}
			result.Removed++
		}
		return nil
	})
	if err != nil {
		return RowVersionPruneResult{}, err
	}
	return result, nil
}
