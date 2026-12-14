package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lib/pq"
	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
)

func (s *Store) SaveFlow(ctx context.Context, key string, f auth.Flow) error {
	_, err := s.db.ExecContext(ctx, `WITH expired AS (DELETE FROM oidc_flows WHERE expires_at<=now())
 INSERT INTO oidc_flows(digest,verifier,nonce,expires_at) VALUES($1,$2,$3,now()+interval '5 minutes')`, key, f.Verifier, f.Nonce)
	return err
}

func (s *Store) TakeFlow(ctx context.Context, key string) (auth.Flow, error) {
	var f auth.Flow
	err := s.db.QueryRowContext(ctx, `DELETE FROM oidc_flows WHERE digest=$1 AND expires_at>now() RETURNING verifier,nonce`, key).Scan(&f.Verifier, &f.Nonce)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.Flow{}, nil
	}
	return f, err
}

func (s *Store) SaveLogin(ctx context.Context, key string, u auth.User) error {
	_, err := s.db.ExecContext(ctx, `WITH expired AS (DELETE FROM browser_sessions WHERE expires_at<=now())
 INSERT INTO browser_sessions(digest,issuer,subject,display_name,groups,expires_at) VALUES($1,$2,$3,$4,COALESCE($5,'{}'::text[]),$6)`, key, u.Issuer, u.Subject, u.Name, pq.Array(u.Groups), u.Expires)
	return err
}

func (s *Store) Login(ctx context.Context, key string) (auth.User, error) {
	var u auth.User
	err := s.db.QueryRowContext(ctx, `SELECT issuer,subject,display_name,groups,expires_at FROM browser_sessions WHERE digest=$1 AND expires_at>now()`, key).Scan(&u.Issuer, &u.Subject, &u.Name, pq.Array(&u.Groups), &u.Expires)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.User{}, nil
	}
	return u, err
}

func (s *Store) Logout(ctx context.Context, key string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM browser_sessions WHERE digest=$1`, key)
	return err
}
