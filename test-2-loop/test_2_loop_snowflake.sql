-- Snowflake Scripting. Select the database and schema containing your real test_2.
-- Definitions only. Use a warehouse and AUTOCOMMIT = TRUE for the demo.
CREATE OR REPLACE PROCEDURE run_test_2(p_start_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    selected_runs RESULTSET DEFAULT (
        WITH schedule AS (
            SELECT column1::DATE AS run_date, column2::TIMESTAMP_NTZ AS loaded_at
            FROM VALUES
                ('2025-02-06', '2025-02-12 09:38:25.999982000'),
                ('2025-02-14', '2025-02-14 16:17:14.095384000'),
                ('2025-02-20', '2025-02-21 08:41:53.643244000'),
                ('2025-02-25', '2025-03-11 15:52:28.575590000'),
                ('2025-03-06', '2025-03-13 15:35:21.729785000'),
                ('2025-03-13', '2025-03-13 16:32:27.178218000'),
                ('2025-03-20', '2025-03-26 08:35:19.585812000'),
                ('2025-03-27', '2025-03-28 07:23:03.611707000'),
                ('2025-04-07', '2025-04-08 18:57:03.804270000'),
                ('2025-04-10', '2025-04-15 11:19:51.275211000'),
                ('2025-04-14', '2025-04-15 14:34:32.097939000'),
                ('2025-04-24', '2025-04-24 14:41:48.705573000'),
                ('2025-05-02', '2025-05-08 11:05:44.640510000'),
                ('2025-05-15', '2025-05-21 10:00:08.361011000'),
                ('2025-05-22', '2025-05-28 08:07:06.096731000'),
                ('2025-05-29', '2025-05-30 10:01:45.906511000'),
                ('2025-06-05', '2025-06-09 09:22:04.668390000'),
                ('2025-06-19', '2025-07-03 08:27:40.115104000'),
                ('2025-06-26', '2025-07-03 09:15:38.292950000'),
                ('2025-07-03', '2025-07-07 10:53:30.915895000')
        ),
        sequenced AS (
            SELECT run_date, loaded_at,
                   LAG(run_date, 1, '2025-01-28'::DATE) OVER (ORDER BY run_date) AS previous_date
            FROM schedule
        )
        SELECT run_date, loaded_at, previous_date
        FROM sequenced
        -- Filter after LAG so a restart retains the original predecessor.
        WHERE :p_start_date IS NULL OR run_date >= :p_start_date
        ORDER BY run_date
    );
    runs CURSOR FOR selected_runs;
    run_date DATE;
    loaded_at TIMESTAMP_NTZ;
    previous_date DATE;
    calls INTEGER DEFAULT 0;
BEGIN
    FOR run IN runs DO
        run_date := run.run_date;
        loaded_at := run.loaded_at;
        previous_date := run.previous_date;
        CALL test_2(:run_date, :loaded_at, :previous_date);
        calls := calls + 1;
    END FOR;
    -- With AUTOCOMMIT = TRUE and no explicit transaction, standalone DML commits
    -- per statement. A multi-statement test_2 can still leave partial work.
    RETURN 'test_2 called ' || calls || ' times';
END;
$$;

-- Preserve the original no-argument entry point.
CREATE OR REPLACE PROCEDURE run_test_2()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    summary VARCHAR;
BEGIN
    CALL run_test_2(NULL::DATE) INTO :summary;
    RETURN summary;
END;
$$;
