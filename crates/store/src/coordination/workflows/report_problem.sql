-- The source and the visible owner are locked by the caller. Only the
-- source holds the worker lease. Replays produce no fresh row or events.
WITH eligible AS (
    SELECT application_id,id FROM run
    WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
      AND lease_expires_at>clock_timestamp() AND cancel_requested_at IS NULL
), fresh AS (
    INSERT INTO run_problem_call (application_id,run_id,model_step,call_digest,
                                  report_id,reported_at,category,message,normalized_digest)
    SELECT application_id,id,coalesce((SELECT max(sequence) FROM run_step
        WHERE application_id=$1 AND run_id=$2 AND kind='model_response'),0),
        sha256(convert_to($5,'UTF8')),uuidv7(),clock_timestamp(),
        $6::jsonb->>'category',$6::jsonb->>'message',
        sha256(convert_to(casefold($7::text COLLATE pg_unicode_fast),'UTF8'))
    FROM eligible ON CONFLICT DO NOTHING RETURNING category,message
), report AS (
    -- Stream deduplication still uses the exact message, independently
    -- of the operator list's normalized grouping.
    SELECT category,sha256(convert_to(message,'UTF8')) AS digest FROM fresh
), recipients AS (
    SELECT $2::uuid AS id UNION SELECT $8::uuid
), run_count AS (
    INSERT INTO run_problem_summary (application_id,run_id,category,message_digest)
    SELECT $1,id,category,digest FROM report CROSS JOIN recipients
    ON CONFLICT (application_id,run_id,category,message_digest)
    DO UPDATE SET occurrences=run_problem_summary.occurrences+1,last_at=clock_timestamp()
    RETURNING run_id,occurrences
), allocated AS (
    UPDATE run SET last_event_seq=last_event_seq+1,updated_at=clock_timestamp()
    WHERE application_id=$1 AND id IN (SELECT run_id FROM run_count WHERE occurrences=1)
    RETURNING id,last_event_seq
), published AS (
    INSERT INTO run_event(application_id,run_id,seq,type,payload)
    SELECT $1,id,last_event_seq,'problem.reported',$6 FROM allocated
), workflow_count AS (
    INSERT INTO workflow_problem_summary (application_id,workflow_id,category,message_digest)
    SELECT $1,$4::uuid,category,digest FROM report WHERE $4 IS NOT NULL
    ON CONFLICT (application_id,workflow_id,category,message_digest)
    DO UPDATE SET occurrences=workflow_problem_summary.occurrences+1,last_at=clock_timestamp()
    RETURNING occurrences
)
SELECT EXISTS(SELECT FROM workflow_count WHERE occurrences=1) FROM eligible
