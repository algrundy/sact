-- Exact object filters use the scoped fact order, including existing assertions.
CREATE INDEX fact_assertions_object ON fact_assertions
    (tenant_id, space_id, scope_key, md5(record->>'object'), fact_id);
