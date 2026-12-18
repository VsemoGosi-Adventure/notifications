-- +goose Up
ALTER TABLE notify.notifications
 ADD COLUMN source text,
 ADD COLUMN request_id uuid,
 ADD COLUMN request_hash bytea,
 ADD COLUMN occurred_at timestamptz;
CREATE UNIQUE INDEX notifications_request_idx ON notify.notifications(source,request_id) WHERE source IS NOT NULL AND request_id IS NOT NULL;
CREATE INDEX notifications_list_idx ON notify.notifications(user_id,created_at DESC,id DESC);
-- +goose Down
DROP INDEX notify.notifications_list_idx;
DROP INDEX notify.notifications_request_idx;
ALTER TABLE notify.notifications DROP COLUMN source,DROP COLUMN request_id,DROP COLUMN request_hash,DROP COLUMN occurred_at;
