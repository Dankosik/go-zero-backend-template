-- Read with SELECT * FROM diagnostics.inventory_saga
-- WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3.
-- Independently check diagnostics.inbox_receipts by logical_consumer and event_id.
-- The view owner needs SELECT on these app columns:
--   stock_item(tenant_id, sku, available)
--   stock_reservation(tenant_id, reservation_id, order_id, sku, quantity, created_at)
--   stock_reservation_decision(tenant_id, reservation_id, request_key, outcome, reason, decided_at)
--   inbox(logical_consumer, event_id, ce_subject)
CREATE OR REPLACE VIEW diagnostics.inventory_saga WITH (security_barrier = true) AS
SELECT
    r.tenant_id,
    r.reservation_id,
    r.order_id,
    r.sku,
    r.quantity,
    i.available AS sku_available,
    r.created_at,
    CASE WHEN d.reservation_id IS NULL THEN now() - r.created_at END AS held_for,
    d.outcome AS decision_outcome,
    CASE
        WHEN d.reason IN ('payment_settled', 'payment_declined', 'cancelled_before_payment')
            THEN d.reason
    END AS decision_reason,
    d.decided_at,
    b.event_id AS decision_event_id
FROM app.stock_reservation AS r
JOIN app.stock_item AS i ON i.tenant_id = r.tenant_id AND i.sku = r.sku
LEFT JOIN app.stock_reservation_decision AS d
    ON d.tenant_id = r.tenant_id AND d.reservation_id = r.reservation_id
LEFT JOIN app.inbox AS b
    ON b.logical_consumer = 'inventory.payment_outcome'
    AND b.event_id = d.request_key AND b.ce_subject = r.reservation_id::text;
