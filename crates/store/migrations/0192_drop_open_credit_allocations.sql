-- The release that dropped credits can no longer read this dimension, so a root
-- admitted before it cannot return its free balance and never closes.
DELETE FROM execution_allocation a USING execution_root r
WHERE (r.application_id, r.id) = (a.application_id, a.root_id)
  AND r.state <> 'closed' AND a.dimension = 'credit';
