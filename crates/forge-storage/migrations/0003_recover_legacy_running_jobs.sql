-- Jobs claimed before lease support have no expiry and would otherwise remain stuck.
UPDATE jobs
SET lease_expires_at = NOW(),
    updated_at = NOW()
WHERE state = 'running'
  AND lease_expires_at IS NULL;
