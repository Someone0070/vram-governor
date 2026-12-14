SET lock_timeout = '5s';

-- 0045 widened accelerator_reservations but not its idempotency table, so every
-- "mining" PUT failed with 400 (2026-11-20).
ALTER TABLE accelerator_reservation_idempotency DROP CONSTRAINT IF EXISTS accelerator_reservation_idempotency_reserved_for_check;
ALTER TABLE accelerator_reservation_idempotency ADD CONSTRAINT accelerator_reservation_idempotency_reserved_for_check
    CHECK (reserved_for IN ('none', 'comfy', 'llm', 'mining'));
