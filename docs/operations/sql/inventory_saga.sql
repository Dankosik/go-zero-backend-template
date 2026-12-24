-- Read-only Inventory Saga diagnostics (Inventory database).
-- Correlate open (held) reservations with Payments DB rows by (tenant_id, reservation_id, order_id).
--
-- Minimum privileges (compatible with inventory_worker or a dedicated read-only role):
--   SELECT (tenant_id, sku, available) ON app.stock_item
--   SELECT (tenant_id, reservation_id, order_id, sku, quantity, created_at) ON app.stock_reservation
--   SELECT (tenant_id, reservation_id, outcome, reason, evidence_ref, decided_at)
--     ON app.stock_reservation_decision.
-- Never selects principal_id or request_key from app.stock_reservation.
SELECT
    r.tenant_id,
    r.reservation_id,
    r.order_id,
    r.sku,
    r.quantity,
    i.available AS sku_available,
    r.created_at,
    now() - r.created_at AS held_for
FROM app.stock_reservation AS r
INNER JOIN app.stock_item AS i
    ON i.tenant_id = r.tenant_id
    AND i.sku = r.sku
LEFT JOIN app.stock_reservation_decision AS d
    ON d.tenant_id = r.tenant_id
    AND d.reservation_id = r.reservation_id
WHERE d.reservation_id IS NULL
ORDER BY r.created_at ASC;
