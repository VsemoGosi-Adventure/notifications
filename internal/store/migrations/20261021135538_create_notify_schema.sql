-- +goose Up
CREATE SCHEMA IF NOT EXISTS notify;
CREATE TABLE IF NOT EXISTS notify.notifications (
  id uuid PRIMARY KEY,
  user_id uuid NOT NULL,
  type varchar(50) NOT NULL,
  title varchar(255) NOT NULL,
  body text NOT NULL,
  payload jsonb NOT NULL,
  is_read boolean NOT NULL DEFAULT false,
  read_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS notifications_unread_idx ON notify.notifications(user_id) WHERE is_read=false;
-- +goose Down
DROP TABLE notify.notifications;
