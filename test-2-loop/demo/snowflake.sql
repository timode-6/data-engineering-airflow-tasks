-- Demo only. Use a fresh session in a scratch database.
-- This creates or replaces test_2_demo.test_2 and uses a session-local call log.
CREATE SCHEMA IF NOT EXISTS test_2_demo;
USE SCHEMA test_2_demo;

CREATE TEMPORARY TABLE test_2_calls (
    call_no       INTEGER AUTOINCREMENT START 1 INCREMENT 1 ORDER,
    run_date      DATE,
    loaded_at     TIMESTAMP_NTZ,
    previous_date DATE
);

CREATE OR REPLACE PROCEDURE test_2(run_date DATE, loaded_at TIMESTAMP_NTZ, previous_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    INSERT INTO test_2_calls (run_date, loaded_at, previous_date)
    VALUES (:run_date, :loaded_at, :previous_date);
    RETURN 'ok';
END;
$$;

-- In this same session, run ../test_2_loop_snowflake.sql, then check.sql.
