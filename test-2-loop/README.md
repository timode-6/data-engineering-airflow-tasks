# Run the 20 test_2 calls in a loop

Yes. Both procedures reproduce the original 20 calls in date order. The schedule
stores each run date and load timestamp once. `LAG` supplies the preceding run
date, starting with `2025-01-28`. The dates are irregular, so subtracting a fixed
interval would give incorrect results.

## Use an existing test_2

Choose the file for your database. Both files define two overloads of
`run_test_2`. Installing the definitions does not execute the schedule.

| Database | Install | Expected test_2 argument types |
| --- | --- | --- |
| PostgreSQL 11+ | [test_2_loop_postgres.sql](test_2_loop_postgres.sql) | date, timestamp without time zone, date |
| Snowflake | [test_2_loop_snowflake.sql](test_2_loop_snowflake.sql) | DATE, TIMESTAMP_NTZ, DATE |

Select the schema containing your real `test_2` before installing and calling
the wrapper. In PostgreSQL keep that trusted schema first in `search_path` or
qualify the procedure calls explicitly. In Snowflake select a database, schema
and warehouse. Review the signature before executing any calls.

Choose **one** invocation. For all 20 runs, use the original entry point.

```sql
CALL run_test_2();
```

If the fifth call failed and you have verified that the first four completed,
resume at the fifth run date, inclusive.

```sql
CALL run_test_2(DATE '2025-03-06');
```

This executes 16 calls. The first uses `2025-03-06`, `2025-03-13 15:35:21.729785000`
and `2025-02-25`. The outer query filters **after** the window function has
calculated each predecessor across the full schedule.

A date between runs starts at the next scheduled date. A date after July 3
executes zero calls. A typed null (`NULL::DATE`) selects the full schedule.
The caller chooses where to resume. Check partial effects before retrying,
because running a date again repeats its call.

### Transaction boundaries

- **PostgreSQL** runs a `COMMIT` after every successful call. Run the wrapper
  as a top-level statement with client autocommit enabled. An enclosing
  `BEGIN ... COMMIT` or a client wrapping the script in a single transaction
  prevents this transaction control.
- **Snowflake** assumes `AUTOCOMMIT = TRUE` and no enclosing explicit transaction.
  Each standalone DML statement commits independently. If `test_2` performs
  multiple writes, a later failure can leave earlier statements committed.
  Check the session with `SHOW PARAMETERS LIKE 'AUTOCOMMIT' IN SESSION;`.

### When PostgreSQL expects text

If the target signature is `test_2(text, text, text)`, replace the typed
`CALL` inside the loop with the following line.

```sql
CALL test_2(run.run_date::text, run.loaded_at::text, run.previous_date::text);
```

Casts use the session's date formatting and can omit trailing fractional zeros.
If the procedure needs the original ISO strings with exactly nine fractional
digits, use this version for the supplied schedule.

```sql
CALL test_2(
    to_char(run.run_date, 'YYYY-MM-DD'),
    to_char(run.loaded_at, 'YYYY-MM-DD HH24:MI:SS.US') || '000',
    to_char(run.previous_date, 'YYYY-MM-DD')
);
```

PostgreSQL stores microseconds. The last three digits are zero in all 20
original timestamps. In Snowflake use `TO_VARCHAR(:loaded_at, 'YYYY-MM-DD HH24:MI:SS.FF9')`
for nine-digit text if needed.

### Why keep the schedule inline?

The assignment specifies one fixed list. For recurring runs, move the two
schedule columns to a control table with a unique run date. Store completion
status separately and apply any restart or status filter after `LAG`.

## Try the isolated demo

Use a fresh session in a scratch database. The setup creates or replaces
procedures in `test_2_demo` and records calls in a temporary table. Closing the
session removes the log. The demo schema and procedure definitions remain.
Use a separate session when switching back to real data.

**PostgreSQL** — from the repository directory, run the following against a
scratch database. The psql script includes the production definitions and the
shared check with relative paths. Keep the files together.

```sh
psql -X -v ON_ERROR_STOP=1 -d scratch -f demo/postgres.sql
```

For a disposable PostgreSQL 18 instance, from this directory in fish:

```fish
docker run -d --rm --name test2-pg -e POSTGRES_PASSWORD=postgres -v "$PWD:/work:ro" postgres:18
while not docker exec test2-pg pg_isready -q -h 127.0.0.1
    sleep 1
end
docker exec test2-pg psql -X -U postgres -v ON_ERROR_STOP=1 -f /work/demo/postgres.sql
docker stop test2-pg
```

**Snowflake** — in one worksheet session with a scratch database and warehouse
selected, run these files in order with autocommit enabled.

1. [demo/snowflake.sql](demo/snowflake.sql) creates the stand-in and selects the demo schema.
2. [test_2_loop_snowflake.sql](test_2_loop_snowflake.sql) installs the wrappers there.
3. [demo/check.sql](demo/check.sql) runs both examples.

The first query should return the 20 rows below. The second should return:

| resumed_calls | first_run | first_predecessor | last_run |
| ---: | --- | --- | --- |
| 16 | 2025-03-06 | 2025-02-25 | 2025-07-03 |

## Original full-run results

The following output and screenshot are from the original full-run demo.
They provide a reference for checking the revised scripts.

Postgres:

```
 call_no |  run_date  |         loaded_at          | previous_date
---------+------------+----------------------------+---------------
       1 | 2025-02-06 | 2025-02-12 09:38:25.999982 | 2025-01-28
       2 | 2025-02-14 | 2025-02-14 16:17:14.095384 | 2025-02-06
       3 | 2025-02-20 | 2025-02-21 08:41:53.643244 | 2025-02-14
       4 | 2025-02-25 | 2025-03-11 15:52:28.57559  | 2025-02-20
       5 | 2025-03-06 | 2025-03-13 15:35:21.729785 | 2025-02-25
       6 | 2025-03-13 | 2025-03-13 16:32:27.178218 | 2025-03-06
       7 | 2025-03-20 | 2025-03-26 08:35:19.585812 | 2025-03-13
       8 | 2025-03-27 | 2025-03-28 07:23:03.611707 | 2025-03-20
       9 | 2025-04-07 | 2025-04-08 18:57:03.80427  | 2025-03-27
      10 | 2025-04-10 | 2025-04-15 11:19:51.275211 | 2025-04-07
      11 | 2025-04-14 | 2025-04-15 14:34:32.097939 | 2025-04-10
      12 | 2025-04-24 | 2025-04-24 14:41:48.705573 | 2025-04-14
      13 | 2025-05-02 | 2025-05-08 11:05:44.64051  | 2025-04-24
      14 | 2025-05-15 | 2025-05-21 10:00:08.361011 | 2025-05-02
      15 | 2025-05-22 | 2025-05-28 08:07:06.096731 | 2025-05-15
      16 | 2025-05-29 | 2025-05-30 10:01:45.906511 | 2025-05-22
      17 | 2025-06-05 | 2025-06-09 09:22:04.66839  | 2025-05-29
      18 | 2025-06-19 | 2025-07-03 08:27:40.115104 | 2025-06-05
      19 | 2025-06-26 | 2025-07-03 09:15:38.29295  | 2025-06-19
      20 | 2025-07-03 | 2025-07-07 10:53:30.915895 | 2025-06-26
(20 rows)
```

Snowflake (Snowsight shows timestamps with 3 decimals; the stored values have
all 9):

![Snowflake result](img/snowflake_result.png)
