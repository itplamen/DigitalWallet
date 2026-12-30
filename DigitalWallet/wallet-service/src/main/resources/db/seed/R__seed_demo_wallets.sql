WITH seed (wallet_id, account_id, wallet_event_id, outbox_id) AS (VALUES
    ('b0000000-0000-4000-8000-000000000001'::UUID, 'a0000000-0000-4000-8000-000000000001'::UUID,
     'b1000000-0000-4000-8000-000000000001'::UUID, 'b2000000-0000-4000-8000-000000000001'::UUID),
    ('b0000000-0000-4000-8000-000000000002'::UUID, 'a0000000-0000-4000-8000-000000000002'::UUID,
     'b1000000-0000-4000-8000-000000000002'::UUID, 'b2000000-0000-4000-8000-000000000002'::UUID),
    ('b0000000-0000-4000-8000-000000000003'::UUID, 'a0000000-0000-4000-8000-000000000003'::UUID,
     'b1000000-0000-4000-8000-000000000003'::UUID, 'b2000000-0000-4000-8000-000000000003'::UUID)
),
opening AS (
    SELECT seed.*,
           10000::NUMERIC(19, 8) AS amount,
           'EUR' AS currency,
           '2026-01-01T00:00:00Z'::TIMESTAMPTZ AS occurred_at
    FROM seed
),
new_wallets AS (
    INSERT INTO wallets (id, account_id, balance, currency, created_at, version)
    SELECT wallet_id, account_id, amount, currency, occurred_at, 1
    FROM opening
    ON CONFLICT DO NOTHING
    RETURNING id
),
credits AS (
    SELECT opening.*,
           jsonb_build_object(
               'walletId', wallet_id,
               'accountId', account_id,
               'amount', amount,
               'currency', currency,
               'walletVersion', 1,
               'balanceAfter', amount,
               'occurredAt', '2026-01-01T00:00:00Z') AS payload
    FROM opening
    JOIN new_wallets ON new_wallets.id = opening.wallet_id
),
new_wallet_events AS (
    INSERT INTO wallet_events (wallet_id, version, event_id, event_type, payload, occurred_at)
    SELECT wallet_id, 1, wallet_event_id, 'WalletCredited', payload, occurred_at
    FROM credits
)
INSERT INTO outbox_messages (id, aggregate_type, aggregate_id, event_type, payload, created_at)
SELECT outbox_id, 'Wallet', wallet_id::TEXT, 'WalletCredited', payload, occurred_at
FROM credits;
