INSERT INTO accounts (id, account_number, customer_name, email, status, kyc_checked, transfer_limit, created_at)
VALUES
    ('a0000000-0000-4000-8000-000000000001', 'DEMO-0001', 'Alice Demo', 'alice@example.com', 'ACTIVE', TRUE, 5000, '2026-01-01T00:00:00Z'),
    ('a0000000-0000-4000-8000-000000000002', 'DEMO-0002', 'Bob Demo', 'bob@example.com', 'ACTIVE', TRUE, 5000, '2026-01-01T00:00:00Z'),
    ('a0000000-0000-4000-8000-000000000003', 'DEMO-0003', 'Carol Demo', 'carol@example.com', 'ACTIVE', TRUE, 5000, '2026-01-01T00:00:00Z')
ON CONFLICT DO NOTHING;

INSERT INTO outbox_messages (id, aggregate_type, aggregate_id, event_type, payload, created_at)
SELECT seed.event_id,
       'Account',
       accounts.id::TEXT,
       'AccountCreated',
       jsonb_build_object('accountId', accounts.id, 'email', accounts.email, 'name', accounts.customer_name),
       accounts.created_at
FROM (VALUES
    ('a0000000-0000-4000-8000-000000000001'::UUID, 'a1000000-0000-4000-8000-000000000001'::UUID),
    ('a0000000-0000-4000-8000-000000000002'::UUID, 'a1000000-0000-4000-8000-000000000002'::UUID),
    ('a0000000-0000-4000-8000-000000000003'::UUID, 'a1000000-0000-4000-8000-000000000003'::UUID)
) AS seed (account_id, event_id)
JOIN accounts ON accounts.id = seed.account_id
ON CONFLICT DO NOTHING;
