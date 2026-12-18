DROP INDEX IF EXISTS
    pi_durable.conversations_by_owner_conversation,
    pi_durable.conversations_by_owner_task,
    pi_durable.entries_by_conversation,
    pi_durable.submissions_by_conversation,
    pi_durable.submissions_by_status,
    pi_durable.document_revisions_by_kind;

CREATE INDEX conversations_by_owner_conversation
    ON pi_durable.conversations (session_id, owner_conversation_id, id)
    WHERE owner_conversation_id IS NOT NULL;
CREATE INDEX conversations_by_owner_task
    ON pi_durable.conversations (session_id, owner_task_id, id)
    WHERE owner_task_id IS NOT NULL;
CREATE INDEX entries_by_conversation
    ON pi_durable.entries (session_id, conversation_id, id DESC)
    WHERE conversation_id <> 1;
CREATE INDEX submissions_by_conversation
    ON pi_durable.submissions (session_id, conversation_id, id)
    WHERE conversation_id <> 1;
CREATE INDEX submissions_by_status
    ON pi_durable.submissions (session_id, status, id)
    WHERE status <> 'done';
CREATE INDEX document_revisions_by_kind
    ON pi_durable.document_revisions (session_id, document_id, seq DESC)
    WHERE kind = 'base';
