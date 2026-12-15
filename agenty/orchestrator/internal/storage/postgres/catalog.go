package postgres

import (
	"context"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func (s *Store) Summary(ctx context.Context, id string) (_ session.Summary, opErr error) {
	defer s.measure("summary", time.Now(), &opErr)
	return readSummary(s.db.QueryRowContext(ctx, selectSummaries+" WHERE s.id=$1", id))
}

func (s *Store) ListOwned(ctx context.Context, issuer, subject string) (_ []session.Summary, opErr error) {
	defer s.measure("list_owned", time.Now(), &opErr)
	rows, err := s.db.QueryContext(ctx, selectSummaries+
		" WHERE s.owner_issuer=$1 AND s.owner_subject=$2 ORDER BY s.created_at::timestamptz DESC, s.id", issuer, subject)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []session.Summary{}
	for rows.Next() {
		sess, err := readSummary(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, sess)
	}
	return items, rows.Err()
}

// Population avoids materializing run metadata and queued prompts on every scrape.
func (s *Store) Population(ctx context.Context) (_ []session.Population, opErr error) {
	defer s.measure("population", time.Now(), &opErr)
	rows, err := s.db.QueryContext(ctx, `SELECT provider,mode,state,count(*) FROM sessions GROUP BY provider,mode,state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var counts []session.Population
	for rows.Next() {
		var count session.Population
		if err := rows.Scan(&count.Provider, &count.Mode, &count.State, &count.Count); err != nil {
			return nil, err
		}
		counts = append(counts, count)
	}
	return counts, rows.Err()
}
