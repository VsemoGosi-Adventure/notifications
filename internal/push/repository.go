package push

import (
	"context"
	"errors"
	"regexp"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/notification"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var InvalidDevice = errors.New("invalid device")
var TokenConflict = errors.New("push token already registered")
var format = regexp.MustCompile(`^(ExpoPushToken|ExponentPushToken)\[[A-Za-z0-9_-]{1,200}\]$`)

type Repository struct{ Pool *pgxpool.Pool }

func (r Repository) Register(ctx context.Context, user, installation uuid.UUID, platform, token string) error {
	if (platform != "android" && platform != "ios") || !format.MatchString(token) {
		return InvalidDevice
	}
	_, e := r.Pool.Exec(ctx, `INSERT INTO notify.devices(id,user_id,installation_id,platform,expo_push_token)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(user_id,installation_id) DO UPDATE SET
 platform=excluded.platform,expo_push_token=excluded.expo_push_token,active=true,updated_at=now(),
 generation=devices.generation+CASE WHEN devices.active AND devices.expo_push_token=excluded.expo_push_token THEN 0 ELSE 1 END`, uuid.New(), user, installation, platform, token)
	var p *pgconn.PgError
	if errors.As(e, &p) && p.Code == "23505" && p.ConstraintName == "devices_active_token" {
		return TokenConflict
	}
	return e
}
func (r Repository) Revoke(ctx context.Context, user, installation uuid.UUID) error {
	_, e := r.Pool.Exec(ctx, `UPDATE notify.devices SET active=false,generation=generation+1,updated_at=now()
 WHERE user_id=$1 AND installation_id=$2 AND active`, user, installation)
	return e
}

type dispatch struct {
	N           notification.Item
	User, Lease uuid.UUID
	Attempts    int
}

func (r Repository) takeDispatch(ctx context.Context) (dispatch, error) {
	d := dispatch{Lease: uuid.New()}
	e := r.Pool.QueryRow(ctx, `WITH available AS (SELECT notification_id FROM notify.dispatch_jobs
  WHERE status='pending' AND next_at<=now() AND (lease_until IS NULL OR lease_until<=now())
  ORDER BY next_at,notification_id FOR UPDATE SKIP LOCKED LIMIT 1),
 claimed AS (UPDATE notify.dispatch_jobs j SET lease_id=$1,lease_until=now()+interval '30 seconds',attempts=attempts+1
 FROM available a WHERE j.notification_id=a.notification_id RETURNING j.notification_id,j.attempts)
 SELECT n.id,n.type,n.title,n.body,n.payload,n.is_read,n.read_at,n.created_at,n.user_id,c.attempts FROM claimed c JOIN notify.notifications n ON n.id=c.notification_id`, d.Lease).
		Scan(&d.N.ID, &d.N.Type, &d.N.Title, &d.N.Body, &d.N.Payload, &d.N.IsRead, &d.N.ReadAt, &d.N.CreatedAt, &d.User, &d.Attempts)
	d.N.CreatedAt = d.N.CreatedAt.UTC()
	if d.N.ReadAt != nil {
		t := d.N.ReadAt.UTC()
		d.N.ReadAt = &t
	}
	return d, e
}
func (r Repository) finishDispatch(ctx context.Context, d dispatch, send bool) error {
	tx, e := r.Pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(ctx)
	n, e := tx.Exec(ctx, `UPDATE notify.dispatch_jobs SET status='done',lease_id=NULL,lease_until=NULL
 WHERE notification_id=$1 AND status='pending' AND lease_id=$2 AND lease_until>now()`, d.N.ID, d.Lease)
	if e != nil {
		return e
	}
	if n.RowsAffected() == 0 {
		return nil
	}
	if send {
		_, e = tx.Exec(ctx, `INSERT INTO notify.push_jobs(notification_id,device_id,registration_generation)
   SELECT $1,d.id,d.generation FROM notify.devices d WHERE d.user_id=$2 AND d.active ON CONFLICT DO NOTHING`, d.N.ID, d.User)
		if e != nil {
			return e
		}
	}
	return tx.Commit(ctx)
}

type job struct {
	ID, Device, Lease                 uuid.UUID
	Status, Type, Title, Body, Ticket string
	Payload                           []byte
	SendAttempts, ReceiptAttempts     int
	AcceptedAt                        *time.Time
	Generation                        int64
}

func (r Repository) claim(ctx context.Context) (job, error) {
	j := job{Lease: uuid.New()}
	e := r.Pool.QueryRow(ctx, `WITH available AS (SELECT notification_id,device_id FROM notify.push_jobs
 WHERE status IN ('send','receipt') AND next_at<=now() AND (lease_until IS NULL OR lease_until<=now())
 ORDER BY next_at,notification_id,device_id FOR UPDATE SKIP LOCKED LIMIT 1),
 claimed AS (UPDATE notify.push_jobs j SET lease_id=$1,lease_until=now()+interval '30 seconds',
 send_attempts=j.send_attempts+(CASE WHEN j.status='send' THEN 1 ELSE 0 END),
 receipt_attempts=j.receipt_attempts+(CASE WHEN j.status='receipt' THEN 1 ELSE 0 END)
 FROM available a WHERE j.notification_id=a.notification_id AND j.device_id=a.device_id RETURNING j.*)
 SELECT c.notification_id,c.device_id,c.status,c.send_attempts,c.receipt_attempts,
 coalesce(c.expo_ticket,''),c.accepted_at,c.registration_generation,n.type,n.title,n.body,n.payload
 FROM claimed c JOIN notify.notifications n ON n.id=c.notification_id`, j.Lease).
		Scan(&j.ID, &j.Device, &j.Status, &j.SendAttempts, &j.ReceiptAttempts, &j.Ticket, &j.AcceptedAt, &j.Generation, &j.Type, &j.Title, &j.Body, &j.Payload)
	return j, e
}
func (r Repository) current(ctx context.Context, j job) (string, int64, error) {
	var token string
	var gen int64
	e := r.Pool.QueryRow(ctx, `SELECT d.expo_push_token,d.generation FROM notify.devices d
 JOIN notify.notifications n ON n.id=$1 AND n.user_id=d.user_id
 JOIN notify.push_jobs p ON p.notification_id=n.id AND p.device_id=d.id
 WHERE d.id=$2 AND d.active AND p.lease_id=$3 AND p.lease_until>now()`, j.ID, j.Device, j.Lease).Scan(&token, &gen)
	return token, gen, e
}

type outcome struct {
	status, reason, ticket string
	after                  time.Duration
	gen                    int64
	disable                bool
}

func (r Repository) finish(ctx context.Context, j job, o outcome) error {
	tx, e := r.Pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(ctx)
	v, e := tx.Exec(ctx, `UPDATE notify.push_jobs SET status=$4,reason=NULLIF($5,''),
 next_at=now()+($6::bigint*interval '1 millisecond'),lease_id=NULL,lease_until=NULL,
 expo_ticket=COALESCE(NULLIF($7,''),expo_ticket),accepted_at=CASE WHEN $7='' THEN accepted_at ELSE now() END,
 registration_generation=$8 WHERE notification_id=$1 AND device_id=$2 AND lease_id=$3 AND lease_until>now()`,
		j.ID, j.Device, j.Lease, o.status, o.reason, o.after.Milliseconds(), o.ticket, o.gen)
	if e != nil {
		return e
	}
	if v.RowsAffected() != 0 && o.disable {
		_, e = tx.Exec(ctx, "UPDATE notify.devices SET active=false,generation=generation+1,updated_at=now() WHERE id=$1 AND generation=$2 AND active", j.Device, o.gen)
		if e != nil {
			return e
		}
	}
	return tx.Commit(ctx)
}
