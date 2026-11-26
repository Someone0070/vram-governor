SET lock_timeout = '5s';

ALTER TABLE accelerator_reservations
    ADD COLUMN IF NOT EXISTS uses text[] NOT NULL DEFAULT '{}';
ALTER TABLE accelerator_reservation_idempotency
    ADD COLUMN IF NOT EXISTS uses text[] NOT NULL DEFAULT '{}';

UPDATE accelerator_reservations
SET uses = CASE reserved_for
    WHEN 'comfy' THEN ARRAY['comfy']::text[]
    WHEN 'llm' THEN ARRAY['llm']::text[]
    WHEN 'mining' THEN ARRAY['mining']::text[]
    ELSE '{}'::text[]
END;
UPDATE accelerator_reservation_idempotency
SET uses = CASE reserved_for
    WHEN 'comfy' THEN ARRAY['comfy']::text[]
    WHEN 'llm' THEN ARRAY['llm']::text[]
    WHEN 'mining' THEN ARRAY['mining']::text[]
    ELSE '{}'::text[]
END;
