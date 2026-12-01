-- Drain ACK-enabled tasks before rolling back. PostgreSQL retains the enum label.
DROP INDEX idx_task_start_ack_deadline;
ALTER TABLE task DROP COLUMN start_ack_deadline, DROP COLUMN require_start_ack;
ALTER TABLE task_archive DROP COLUMN start_ack_deadline, DROP COLUMN require_start_ack;
