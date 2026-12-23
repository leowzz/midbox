package mysql

import (
	"context"
	"fmt"
)

const seedDDL = `
CREATE TABLE IF NOT EXISTS users (
	id BIGINT AUTO_INCREMENT PRIMARY KEY,
	email VARCHAR(255) NOT NULL UNIQUE,
	full_name VARCHAR(120) NOT NULL,
	role VARCHAR(32) NOT NULL DEFAULT 'member',
	active TINYINT(1) NOT NULL DEFAULT 1,
	metadata JSON NOT NULL,
	created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
	INDEX idx_users_role (role)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS orders (
	id BIGINT AUTO_INCREMENT PRIMARY KEY,
	user_id BIGINT NOT NULL,
	order_no VARCHAR(40) NOT NULL UNIQUE,
	status VARCHAR(24) NOT NULL DEFAULT 'pending',
	amount DECIMAL(10, 2) NOT NULL,
	currency CHAR(3) NOT NULL DEFAULT 'USD',
	notes TEXT NULL,
	created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
	INDEX idx_orders_user_id (user_id),
	INDEX idx_orders_status (status),
	CONSTRAINT fk_orders_user_id FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
`

const seedDataSQL = `
INSERT IGNORE INTO users (email, full_name, role, active, metadata) VALUES
	('alice@midbox.dev',   'Alice Chen',   'admin',  1, '{"team":"platform","region":"us-west","beta":true}'),
	('bob@midbox.dev',     'Bob Martinez', 'member', 1, '{"team":"checkout","region":"eu-central"}'),
	('carol@midbox.dev',   'Carol Wu',     'member', 1, '{"team":"analytics","region":"ap-east"}'),
	('dave@midbox.dev',    'Dave Patel',   'viewer', 0, '{"team":"support","last_login_days":42}'),
	('eve@midbox.dev',     'Eve Lindqvist','admin',  1, '{"team":"infra","oncall":true}');

INSERT IGNORE INTO orders (user_id, order_no, status, amount, currency, notes)
SELECT u.id, v.order_no, v.status, v.amount, v.currency, v.notes
FROM (
	SELECT 'alice@midbox.dev' AS email, 'ORD-2026-0001' AS order_no, 'paid' AS status, 149.00 AS amount, 'USD' AS currency, 'Annual workspace plan' AS notes
	UNION ALL SELECT 'alice@midbox.dev', 'ORD-2026-0002', 'paid',      39.50, 'USD', 'Add-on snapshot storage'
	UNION ALL SELECT 'bob@midbox.dev',   'ORD-2026-0003', 'pending',  299.99, 'EUR', 'Team seats upgrade'
	UNION ALL SELECT 'carol@midbox.dev', 'ORD-2026-0004', 'shipped',   84.25, 'USD', NULL
	UNION ALL SELECT 'dave@midbox.dev',  'ORD-2026-0005', 'refunded',  19.00, 'USD', 'Duplicate test charge'
	UNION ALL SELECT 'eve@midbox.dev',   'ORD-2026-0006', 'paid',     520.00, 'USD', 'Enterprise dev cluster'
) AS v
JOIN users u ON u.email = v.email;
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
	// Refresh InnoDB statistics so information_schema.TABLES.TABLE_ROWS reflects seeded rows immediately.
	_, _ = client.Query(ctx, "ANALYZE TABLE users, orders;")

	return map[string]any{
		"seeded":   true,
		"database": database,
		"tables":   []string{"users", "orders"},
	}, nil
}
