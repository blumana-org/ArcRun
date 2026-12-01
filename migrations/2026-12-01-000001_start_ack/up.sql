ALTER TYPE status_kind ADD VALUE IF NOT EXISTS 'awaiting_start_ack' AFTER 'claimed';
ALTER TABLE task
    ADD COLUMN require_start_ack boolean NOT NULL DEFAULT false,
    ADD COLUMN start_ack_deadline timestamptz;
ALTER TABLE task_archive
    ADD COLUMN require_start_ack boolean NOT NULL DEFAULT false,
    ADD COLUMN start_ack_deadline timestamptz;
CREATE INDEX idx_task_start_ack_deadline ON task (start_ack_deadline)
    WHERE start_ack_deadline IS NOT NULL;
