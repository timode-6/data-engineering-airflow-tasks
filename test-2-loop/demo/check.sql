-- Demo only. Use a fresh session and run the setup and definitions first.
CALL test_2_demo.run_test_2();
SELECT * FROM test_2_calls ORDER BY call_no;

-- Keep the full run in the log. Calls 21 through 36 belong to the restart.
CALL test_2_demo.run_test_2(DATE '2025-03-06');
WITH numbered AS (
    SELECT ROW_NUMBER() OVER (ORDER BY call_no) AS position_in_log,
           run_date, loaded_at, previous_date
    FROM test_2_calls
)
SELECT COUNT(*) AS resumed_calls,
       MAX(CASE WHEN position_in_log = 21 THEN run_date END) AS first_run,
       MAX(CASE WHEN position_in_log = 21 THEN previous_date END) AS first_predecessor,
       MAX(run_date) AS last_run
FROM numbered
WHERE position_in_log > 20;
