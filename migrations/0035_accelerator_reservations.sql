CREATE TABLE IF NOT EXISTS accelerator_reservations (
    accelerator_id text PRIMARY KEY,
    reserved_for text NOT NULL CHECK (reserved_for IN ('none', 'comfy', 'llm')),
    set_by text NOT NULL,
    set_at timestamptz NOT NULL,
    idempotency_key text NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS accelerator_reservation_idempotency (
    idempotency_key text PRIMARY KEY,
    accelerator_id text NOT NULL,
    reserved_for text NOT NULL CHECK (reserved_for IN ('none', 'comfy', 'llm')),
    set_by text NOT NULL,
    set_at timestamptz NOT NULL
);
