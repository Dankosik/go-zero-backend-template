-- +goose Up
REVOKE INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
    ON app.mail_deliveries FROM invitations_worker;
