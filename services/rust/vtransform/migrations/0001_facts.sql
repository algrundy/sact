-- Service-owned semantic assertion ledger. Definition registration stays in Valled.
CREATE TABLE fact_assertions (
    tenant_id text NOT NULL,
    space_id text NOT NULL,
    scope_key text NOT NULL,
    fact_id text NOT NULL,
    subject text NOT NULL,
    predicate text NOT NULL,
    definition_id text NOT NULL,
    definition_revision integer NOT NULL,
    record jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, space_id, scope_key, fact_id)
);
CREATE INDEX fact_assertions_subject ON fact_assertions (tenant_id,space_id,scope_key,subject,fact_id);
CREATE TABLE fact_execution_receipts (
    deployment_id text NOT NULL,
    binding_id text NOT NULL,
    idempotency_key text NOT NULL,
    fingerprint text NOT NULL,
    result jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (deployment_id,binding_id,idempotency_key)
);
CREATE FUNCTION reject_fact_history_mutation() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'fact assertion and execution history is immutable' USING ERRCODE = 'integrity_constraint_violation';
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER fact_assertions_immutable BEFORE UPDATE OR DELETE ON fact_assertions
FOR EACH ROW EXECUTE FUNCTION reject_fact_history_mutation();
CREATE TRIGGER fact_receipts_immutable BEFORE UPDATE OR DELETE ON fact_execution_receipts
FOR EACH ROW EXECUTE FUNCTION reject_fact_history_mutation();
