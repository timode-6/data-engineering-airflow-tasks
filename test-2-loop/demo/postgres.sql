-- Demo only. Use a fresh session in a scratch database.
-- This creates or replaces test_2_demo.test_2 and uses a session-local call log.
CREATE SCHEMA IF NOT EXISTS test_2_demo;
SET search_path TO test_2_demo;

CREATE TEMPORARY TABLE test_2_calls (
    call_no       bigint GENERATED ALWAYS AS IDENTITY,
    run_date      date,
    loaded_at     timestamp,
    previous_date date
);

CREATE OR REPLACE PROCEDURE test_2(run_date date, loaded_at timestamp, previous_date date)
LANGUAGE sql
AS $$
    INSERT INTO test_2_calls (run_date, loaded_at, previous_date)
    VALUES ($1, $2, $3);
$$;

-- psql resolves these paths relative to this file.
\ir ../test_2_loop_postgres.sql
\ir check.sql
RESET search_path;
