SET lock_timeout = '5s';

-- A card can be reserved for mining: the LB sends it no work of any kind, so
-- its yielding miner keeps it (2026-11-20).
ALTER TABLE accelerator_reservations DROP CONSTRAINT IF EXISTS accelerator_reservations_reserved_for_check;
ALTER TABLE accelerator_reservations ADD CONSTRAINT accelerator_reservations_reserved_for_check
    CHECK (reserved_for IN ('none', 'comfy', 'llm', 'mining'));
