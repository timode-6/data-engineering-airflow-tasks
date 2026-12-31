# Snowflake DB Clone Tool

This Streamlit app clones a database for development. It previews the SQL,
checks the target again on execution, transfers ownership of the database,
schemas, ordinary tables and views, and grants a reader access to them.

## Update an existing deployment

Replace the contents of `streamlit_app.py` in the workspace and redeploy
under `CLONE_TOOL`. **Skip setup.sql** if the roles and demo already exist.
The app is still a single file. It needs a Streamlit in Snowflake runtime
that exposes [st.user.user_name](https://docs.snowflake.com/en/developer-guide/streamlit/app-development/personalization).

Choose a **new** target such as `DEV_TIMOFEI_REVIEW` for the first run.
Older clones lack the creator marker. The app refuses to drop them, even if
the owner is `DEVELOPMENT`. Have an administrator review old clones separately.

## First installation in an empty sandbox

1. Check that the demo role and database names are free. Run `setup.sql`
   once as `ACCOUNTADMIN`. It grants the operator the demo roles and sets
   their default warehouse to `COMPUTE_WH`. The DEV creation block stops
   if DEV already exists. Earlier statements may already have committed.
2. In Workspaces, add a Streamlit app and paste `streamlit_app.py`.
3. Under **Settings → Targets**, set the deployed app owner to `CLONE_TOOL`,
   location to `TOOLS.APPS`, compute pool to `SYSTEM_COMPUTE_POOL_CPU` and
   query warehouse to `COMPUTE_WH`. If preview uses another role, uncheck
   the option matching the deployed owner to the preview role.
4. Save, deploy and open the deployed app. Verify the app role and viewer
   in the caption. Share **View only** with trusted developers. Keep
   editing rights and the `CLONE_TOOL` role restricted to administrators.

## Run and recover

Use source `DEV`, target `DEV_TIMOFEI_REVIEW`, owner `DEVELOPMENT` and
reader `READ_ONLY_ROLE`. Review the SQL and click **Execute SQL**.
**Refresh SQL** rebuilds the preview from live metadata.

- Targets must start with `DEV_` and contain a suffix. `DEV`, `TOOLS`,
  `SNOWFLAKE` and `SNOWFLAKE_SAMPLE_DATA` are protected regardless of owner.
  Source and target must differ. The app accepts plain unquoted identifiers.
- Both roles must exist and differ. The app must inherit the owner.
  System roles, `PUBLIC` and `CLONE_TOOL` cannot be chosen for either field.
- A new target uses plain `CREATE DATABASE ... CLONE` without a drop.
  The same statement records a database comment derived from the signed-in
  viewer, target name and selected owner. No raw login goes into the SQL.
- To recreate a clone, the comment must match and its current owner must
  be the selected owner or `CLONE_TOOL`. Review the warning and check the
  box. The app rechecks roles, database creation times and planned revokes
  before executing. A changed plan requires another review.
- If a step fails, inspect the completed SQL and refresh. A matching clone
  still owned by `CLONE_TOOL` can be recreated with confirmation. This starts
  over and discards the partial clone. A failure after the drop can leave
  the target absent. DDL steps commit independently. Avoid concurrent DDL
  on the same name because the checks and drop are separate statements.

The comment protects against accidental replacement through the UI. A
database owner can edit comments or issue DDL directly. Developers sharing
`DEVELOPMENT` still share its privileges outside the app. Use separate owner
roles for isolation. Only give the app access to approved development sources.

## Grants and scope

### Setup

| Grant | Reason |
| --- | --- |
| Demo roles to `SYSADMIN` | Keeps custom roles under administrative control. |
| Demo roles to the setup operator | Lets the operator deploy and switch roles for the sandbox checks. |
| `CREATE DATABASE` to `CLONE_TOOL` | Creates the clone. |
| `DEVELOPMENT` to `CLONE_TOOL` | Inherits access to DEV and ownership rights for recreating eligible clones. |
| `MANAGE GRANTS` to `CLONE_TOOL` | Required for database-level future grants and their removal. This is account-wide and highly privileged. Developers only need to view the app. |
| `USAGE` on `COMPUTE_WH` for all three roles | Runs the app queries and lets the owner and reader query the result. |
| `USAGE` on `TOOLS` and `TOOLS.APPS`, `CREATE STREAMLIT` on the schema | Allows deployment at that location. |
| `USAGE` on the compute pool | Runs the container app. |
| `OWNERSHIP ... COPY CURRENT GRANTS` on DEV and its schemas, tables and views | Gives DEVELOPMENT the sample source and preserves existing grants during setup. |

### Clone

[Snowflake copies future grants when cloning a database](https://docs.snowflake.com/en/user-guide/security-access-control-configure#object-cloning-and-future-grants).
A schema rule can also override the database rule for the same object type.

1. The preview examines database and schema future grants. It generates
   `REVOKE ... ON FUTURE` statements only against the **target**. Unsupported
   rules stop the preview before any drop.
2. After creation, the app checks the copied rules against the preview,
   revokes them for all affected account roles and checks for leftovers.
   A mismatch or error stops execution before the reader is granted access.
3. `GRANT OWNERSHIP ... REVOKE CURRENT GRANTS` transfers existing schemas,
   tables, views and the database while clearing their existing outbound
   grants. Future grants require the separate cleanup above.
4. The reader gets `USAGE` on schemas and `SELECT` on tables and views, both
   existing and future. Database `USAGE` is granted last. Users may still
   have other rights from their role hierarchy or secondary roles.

**Scope.** This demo targets small databases with plain uppercase schema
names, ordinary tables and views. It handles future grants to plain account
roles on schemas, tables and views. Other future grant types, database-role
grantees and potentially truncated listings stop the run. Procedures,
functions, stages, sequences, dynamic tables and other object types can
retain separate ownership and grants. Review those separately before using
a more complex source. Future objects generally belong to their creator.

## Verification

Run the offline regression tests in this directory with Python 3.

```sh
python -m unittest -v test_clone_tool
```

These tests simulate Snowflake metadata and record SQL. For a live check,
run `check.sql` once on a **fresh disposable** `DEV_TIMOFEI_REVIEW` clone
of the demo. Replace that name throughout if you picked another target.
The script creates test objects and runs 14 checks with secondary roles
disabled. Expect reads of the clone to succeed, writes and re-grants to
fail, and DEV to be inaccessible to the demo reader. Check error details,
especially if a role already had other rights. Restore your prior role
and secondary-role setting afterwards.

For a separate future-grant test, use an unused sandbox source name.
Run this block as the sandbox administrator. It stops if the name exists.

```sql
EXECUTE IMMEDIATE $$
BEGIN
    CREATE DATABASE CLONE_TEST_SOURCE CLONE DEV;
    GRANT USAGE ON DATABASE CLONE_TEST_SOURCE TO ROLE DEVELOPMENT;
    GRANT INSERT ON FUTURE TABLES IN DATABASE CLONE_TEST_SOURCE TO ROLE READ_ONLY_ROLE;
    GRANT INSERT ON FUTURE TABLES IN SCHEMA CLONE_TEST_SOURCE.SALES TO ROLE READ_ONLY_ROLE;
END;
$$;
```

Clone `CLONE_TEST_SOURCE` to a new name through the app. Expect two INSERT
revokes targeting the new database. Run `check.sql` with that target.
Checks 13 and 14 must refuse inserts in both a new and a cloned schema.
Compare `SHOW FUTURE GRANTS IN DATABASE` and `SHOW FUTURE GRANTS IN SCHEMA`
on both sides. The source should retain the two INSERT rules. Remove the
disposable test objects only after verifying their names and ownership.

Also try the original regression in the UI. Set the target to `DEV` and
the source to an existing clone. No SQL or execution button should appear.
Repeat with reader `PUBLIC` and a valid target, then try another viewer's
clone. Each request should be refused.

## Original screenshots

These images document the original demo. They predate the creator check
and the additional future-grant tests.

![Original successful clone](img/app_execute.png)

![Original recreate warning](img/app_recreate.png)

![Original check results](img/check_result.png)
