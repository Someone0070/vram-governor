BEGIN;

-- Keep reporting timestamps indexed without coupling workload writers to reporting.
ALTER TABLE workloads ADD COLUMN IF NOT EXISTS finished_at timestamptz;
ALTER TABLE workloads ADD COLUMN IF NOT EXISTS trace_facts jsonb NOT NULL DEFAULT '[]'::jsonb;
UPDATE workloads SET finished_at = (body->>'finished_at')::timestamptz WHERE body->>'finished_at' IS NOT NULL;
CREATE OR REPLACE FUNCTION workloads_report_timestamp() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.finished_at := (NEW.body->>'finished_at')::timestamptz;
    RETURN NEW;
END;
$$;
CREATE TRIGGER workloads_report_timestamp BEFORE INSERT OR UPDATE OF body ON workloads
FOR EACH ROW EXECUTE FUNCTION workloads_report_timestamp();
CREATE INDEX workloads_finished_trace_idx ON workloads (finished_at, id) WHERE finished_at IS NOT NULL;
CREATE INDEX workloads_fleet_active_idx ON workloads (status, created_at) WHERE status IN ('queued', 'waiting', 'pending_approval', 'running');
ALTER TABLE residency_transitions ADD COLUMN IF NOT EXISTS finished_at timestamptz;
UPDATE residency_transitions SET finished_at = (body->>'finished_at')::timestamptz WHERE body->>'finished_at' IS NOT NULL;
CREATE TRIGGER residency_report_timestamp BEFORE INSERT OR UPDATE OF body ON residency_transitions
FOR EACH ROW EXECUTE FUNCTION workloads_report_timestamp();
CREATE INDEX residency_fleet_window_idx ON residency_transitions (finished_at, id) WHERE finished_at IS NOT NULL;

-- A small card/completion index supplies one predecessor per card at the window
-- boundary. The facts themselves remain on the authoritative workload row.
CREATE TABLE workload_trace_cards (
    workload_id text NOT NULL REFERENCES workloads(id) ON DELETE CASCADE,
    card_id text NOT NULL,
    finished_at timestamptz,
    PRIMARY KEY (workload_id, card_id)
);
CREATE INDEX workload_trace_card_end_idx ON workload_trace_cards (card_id, finished_at DESC, workload_id) WHERE finished_at IS NOT NULL;
CREATE OR REPLACE FUNCTION workloads_report_cards() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.finished_at IS NOT DISTINCT FROM NEW.finished_at
           AND OLD.trace_facts = NEW.trace_facts
           AND (OLD.body->'plan'->>'accelerator_id') IS NOT DISTINCT FROM (NEW.body->'plan'->>'accelerator_id') THEN
            RETURN NEW;
        END IF;
    END IF;
    DELETE FROM workload_trace_cards WHERE workload_id = NEW.id;
    INSERT INTO workload_trace_cards (workload_id, card_id, finished_at)
    SELECT NEW.id, card_id, NEW.finished_at FROM (
        SELECT NEW.body->'plan'->>'accelerator_id' AS card_id
        UNION
        SELECT jsonb_array_elements_text(fact->'accelerator_ids') FROM jsonb_array_elements(NEW.trace_facts) AS fact
    ) AS cards WHERE card_id IS NOT NULL AND card_id <> '';
    RETURN NEW;
END;
$$;
CREATE TRIGGER workloads_report_cards AFTER INSERT OR UPDATE OF body, trace_facts ON workloads
FOR EACH ROW EXECUTE FUNCTION workloads_report_cards();
INSERT INTO workload_trace_cards (workload_id, card_id, finished_at)
SELECT w.id, cards.card_id, w.finished_at FROM workloads AS w CROSS JOIN LATERAL (
    SELECT w.body->'plan'->>'accelerator_id' AS card_id
    UNION
    SELECT jsonb_array_elements_text(fact->'accelerator_ids') FROM jsonb_array_elements(w.trace_facts) AS fact
) AS cards WHERE cards.card_id IS NOT NULL AND cards.card_id <> '';

COMMIT;
