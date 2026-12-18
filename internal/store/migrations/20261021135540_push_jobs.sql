-- +goose Up
CREATE TABLE notify.devices (
 id uuid PRIMARY KEY,
 user_id uuid NOT NULL,
 installation_id uuid NOT NULL,
 platform text NOT NULL CHECK(platform IN ('android','ios')),
 expo_push_token text NOT NULL,
 active boolean NOT NULL DEFAULT true,
 generation bigint NOT NULL DEFAULT 1,
 created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(user_id,installation_id)
);
CREATE UNIQUE INDEX devices_active_token ON notify.devices(expo_push_token) WHERE active;
CREATE INDEX devices_active_user ON notify.devices(user_id) WHERE active;
CREATE TABLE notify.dispatch_jobs (
 notification_id uuid PRIMARY KEY REFERENCES notify.notifications(id) ON DELETE CASCADE,
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','done')),
 attempts integer NOT NULL DEFAULT 0,
 next_at timestamptz NOT NULL DEFAULT now(),
 lease_id uuid,
 lease_until timestamptz
);
CREATE INDEX dispatch_jobs_pending ON notify.dispatch_jobs(next_at,notification_id) WHERE status='pending';
CREATE TABLE notify.push_jobs (
 notification_id uuid NOT NULL REFERENCES notify.notifications(id) ON DELETE CASCADE,
 device_id uuid NOT NULL REFERENCES notify.devices(id) ON DELETE CASCADE,
 registration_generation bigint NOT NULL,
 status text NOT NULL DEFAULT 'send' CHECK(status IN ('send','receipt','done','failed','cancelled')),
 send_attempts integer NOT NULL DEFAULT 0,
 receipt_attempts integer NOT NULL DEFAULT 0,
 next_at timestamptz NOT NULL DEFAULT now(),
 lease_id uuid,
 lease_until timestamptz,
 expo_ticket text,
 accepted_at timestamptz,
 reason text,
 PRIMARY KEY(notification_id,device_id)
);
CREATE INDEX push_jobs_pending ON notify.push_jobs(next_at,notification_id,device_id) WHERE status IN ('send','receipt');
-- +goose Down
DROP TABLE notify.push_jobs;
DROP TABLE notify.dispatch_jobs;
DROP TABLE notify.devices;
