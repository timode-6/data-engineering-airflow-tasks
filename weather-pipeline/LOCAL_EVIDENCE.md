# Local execution evidence

The following observations come from the supplied terminal output and Airflow UI
on 15–16 December 2026. All times below are UTC. They describe the development
checkout before the consolidated changes. Live Google Cloud deployment is pending.

## From Bronze to Gold

The HTTP function wrote the following Bronze objects in weather-local-lake.

- bronze/weather/realtime/minsk/2026/12/15/12/20261215T124422Z.json
- bronze/weather/realtime/minsk/2026/12/15/13/20261215T130208Z.json
- bronze/weather/realtime/minsk/2026/12/15/13/20261215T131000Z.json

The 12:45 run produced silver/weather/realtime/minsk/2026/12/15/12/20261215T124514670092Z.csv.
Gold returned 12:44:00 as the event time and 12:45:14.670092 as ingestion time.
The 13:10 Bronze object also appears in the scheduler success log.
A DNS failure occurred later on 15 December. The next documented success is
16 December at 07:40:04. Capture two adjacent scheduled successes for cadence evidence.

On 16 December the operator restored the first two rows from Silver, restarted
the persistent emulator, and queried both rows again. The historical Airflow run
manual__2026-12-16T07:47:02.611730+00:00 succeeded for the 13 UTC partition.

| Event time on 15 December | Location | Temperature | Humidity | Wind speed |
|---|---|---:|---:|---:|
| 11:57 | Мінск, Беларусь | -4.71 | 95 | 0.9 |
| 12:44 | Мінск, Беларусь | -4.34 | 89 | 0.6 |
| 13:02 | Мінск, Беларусь | -4.34 | 89 | 0.7 |
| 13:10 | Мінск, Беларусь | -4.34 | 94 | 1.4 |

## Recorded SQL checks

```text
Total records [{'total': 4}]
Duplicates []
Invalid metrics []
Missing mandatory fields []
```

The checks grouped by location_name and event_time, checked all five inclusive
ranges, and tested the four required columns for SQL NULL. The 07:32 UTC default
DAG run failed with no 06 UTC files listed. Its task exception was not supplied.

## Test output

```text
3 passed in 10.26s
38 passed, 53 subtests passed in 4.85s
```

The three integration cases are included in the 38 tests. Ruff reported I001
for the import group inside test_ingest_silver_gold_and_replay. The consolidated
file incorporates the indicated import change. Rerun the suite and Ruff after updating.
