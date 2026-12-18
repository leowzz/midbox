package postgres

import (
	"context"
	"fmt"
)

const seedDDL = `
CREATE TABLE IF NOT EXISTS public.users (
	id BIGSERIAL PRIMARY KEY,
	email VARCHAR(255) NOT NULL UNIQUE,
	full_name VARCHAR(120) NOT NULL,
	role VARCHAR(32) NOT NULL DEFAULT 'member',
	active BOOLEAN NOT NULL DEFAULT true,
	metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_role ON public.users (role);

CREATE TABLE IF NOT EXISTS public.orders (
	id BIGSERIAL PRIMARY KEY,
	user_id BIGINT NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
	order_no VARCHAR(40) NOT NULL UNIQUE,
	status VARCHAR(24) NOT NULL DEFAULT 'pending',
	amount NUMERIC(10, 2) NOT NULL,
	currency CHAR(3) NOT NULL DEFAULT 'USD',
	notes TEXT,
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_user_id ON public.orders (user_id);
CREATE INDEX IF NOT EXISTS idx_orders_status ON public.orders (status);
`

const seedDataSQL = `
INSERT INTO public.users (email, full_name, role, active, metadata) VALUES
	('alice@midbox.dev',   'Alice Chen',   'admin',  true,  '{"team":"platform","region":"us-west","beta":true}'::jsonb),
	('bob@midbox.dev',     'Bob Martinez', 'member', true,  '{"team":"checkout","region":"eu-central"}'::jsonb),
	('carol@midbox.dev',   'Carol Wu',     'member', true,  '{"team":"analytics","region":"ap-east"}'::jsonb),
	('dave@midbox.dev',    'Dave Patel',   'viewer', false, '{"team":"support","last_login_days":42}'::jsonb),
	('eve@midbox.dev',     'Eve Lindqvist','admin',  true,  '{"team":"infra","oncall":true}'::jsonb)
ON CONFLICT (email) DO NOTHING;

INSERT INTO public.orders (user_id, order_no, status, amount, currency, notes)
SELECT u.id, v.order_no, v.status, v.amount, v.currency, v.notes
FROM (VALUES
	('alice@midbox.dev', 'ORD-2026-0001', 'paid',      149.00, 'USD', 'Annual workspace plan'),
	('alice@midbox.dev', 'ORD-2026-0002', 'paid',       39.50, 'USD', 'Add-on snapshot storage'),
	('bob@midbox.dev',   'ORD-2026-0003', 'pending',   299.99, 'EUR', 'Team seats upgrade'),
	('carol@midbox.dev', 'ORD-2026-0004', 'shipped',    84.25, 'USD', NULL),
	('dave@midbox.dev',  'ORD-2026-0005', 'refunded',   19.00, 'USD', 'Duplicate test charge'),
	('eve@midbox.dev',   'ORD-2026-0006', 'paid',      520.00, 'USD', 'Enterprise dev cluster')
) AS v(email, order_no, status, amount, currency, notes)
JOIN public.users u ON u.email = v.email
ON CONFLICT (order_no) DO NOTHING;
`

func (s *Service) inspectSeed(ctx context.Context, database string) (map[string]any, error) {
	if database == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}

	client, err := Dial(ctx, s.wireConfig(database))
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	defer client.Close()
	s.totalOps.Add(1)

	if _, err := client.Query(ctx, seedDDL); err != nil {
		s.errorCount.Add(1)
		return nil, fmt.Errorf("create seed tables: %w", err)
	}
	if _, err := client.Query(ctx, seedDataSQL); err != nil {
		s.errorCount.Add(1)
		return nil, fmt.Errorf("insert seed rows: %w", err)
	}
	// Run ANALYZE so pg_class.reltuples row_estimate reflects seeded rows right away.
	_, _ = client.Query(ctx, "ANALYZE public.users; ANALYZE public.orders;")

	return map[string]any{
		"seeded":   true,
		"database": database,
		"tables":   []string{"users", "orders"},
	}, nil
}
