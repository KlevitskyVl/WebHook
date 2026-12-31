package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/KlevitskyVl/WebHook/internal/domain"
)

func (r *Repository) CreateEndpoint(ctx context.Context, url, secret string) (domain.Endpoint, error) {
	const query = `
		INSERT INTO endpoints (url, secret)
		VALUES ($1, $2)
		RETURNING id, url, secret, is_active, created_at
	`

	var ep domain.Endpoint
	err := r.pool.QueryRow(ctx, query, url, secret).Scan(
		&ep.ID,
		&ep.URL,
		&ep.Secret,
		&ep.IsActive,
		&ep.CreatedAt,
	)
	if err != nil {
		return domain.Endpoint{}, fmt.Errorf("insert endpoint: %w", err)
	}

	return ep, nil
}

func (r *Repository) UpdateEndpointStatus(ctx context.Context, id uuid.UUID, isActive bool) (domain.Endpoint, error) {
	const query = `
		UPDATE endpoints
		SET is_active = $2
		WHERE id = $1
		RETURNING id, url, secret, is_active, created_at
	`

	var ep domain.Endpoint
	err := r.pool.QueryRow(ctx, query, id, isActive).Scan(
		&ep.ID,
		&ep.URL,
		&ep.Secret,
		&ep.IsActive,
		&ep.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Endpoint{}, domain.ErrNotFound
		}
		return domain.Endpoint{}, fmt.Errorf("update endpoint status: %w", err)
	}

	return ep, nil
}
