-- Run once against a fresh disposable clone made by the app. DEVELOPMENT owns it and can work in it,
-- READ_ONLY_ROLE can read it and nothing else. Run all; the last result is
-- one table with every check. The clone here is DEV_TIMOFEI_REVIEW: if yours has
-- another name, replace it everywhere
--
-- Each role is checked on its own, with secondary roles off. Snowsight turns
-- on all your roles as secondary ones by default, and then READ_ONLY_ROLE
-- would get DEVELOPMENT's privileges too. Afterwards, restore your previous role
-- and secondary-role setting in a separate statement
--
-- To look at the grants themselves, run these on their own:
--   SHOW GRANTS ON TABLE DEV_TIMOFEI_REVIEW.SALES.ORDERS;
--   SHOW GRANTS TO ROLE READ_ONLY_ROLE;

-- 1. DEVELOPMENT adds a schema and a table after the clone was made,
--    to see that the future grants cover them
USE ROLE DEVELOPMENT;
USE SECONDARY ROLES NONE;
USE WAREHOUSE COMPUTE_WH;
CREATE SCHEMA DEV_TIMOFEI_REVIEW.SCRATCH;
CREATE TABLE DEV_TIMOFEI_REVIEW.SCRATCH.NOTES (id INTEGER, note VARCHAR);
INSERT INTO DEV_TIMOFEI_REVIEW.SCRATCH.NOTES VALUES (1, 'made after the clone');

-- Check schema-specific future grants in a schema copied from the source.
CREATE TABLE DEV_TIMOFEI_REVIEW.SALES.CLONE_TOOL_PROBE (id INTEGER);
CREATE VIEW DEV_TIMOFEI_REVIEW.SALES.CLONE_TOOL_VIEW AS SELECT id FROM CLONE_TOOL_PROBE;

-- 2. READ_ONLY_ROLE tries to read and to change things
USE ROLE READ_ONLY_ROLE;
USE SECONDARY ROLES NONE;
USE WAREHOUSE COMPUTE_WH;

EXECUTE IMMEDIATE $$
DECLARE
    n INTEGER;
    read_table VARCHAR;
    read_view VARCHAR;
    read_new_table VARCHAR;
    read_source VARCHAR;
    read_probe VARCHAR;
    read_new_view VARCHAR;
    insert_new VARCHAR DEFAULT 'allowed';
    insert_probe VARCHAR DEFAULT 'allowed';
    insert_row VARCHAR DEFAULT 'allowed';
    update_rows VARCHAR DEFAULT 'allowed';
    delete_rows VARCHAR DEFAULT 'allowed';
    create_table VARCHAR DEFAULT 'allowed';
    drop_table VARCHAR DEFAULT 'allowed';
    grant_select VARCHAR DEFAULT 'allowed';
    checks RESULTSET;
BEGIN
    BEGIN
        SELECT COUNT(*) INTO :n FROM DEV_TIMOFEI_REVIEW.SALES.ORDERS;
        read_table := 'allowed, rows: ' || n;
    EXCEPTION
        WHEN OTHER THEN read_table := 'refused: ' || SQLERRM;
    END;

    BEGIN
        SELECT COUNT(*) INTO :n FROM DEV_TIMOFEI_REVIEW.SALES.DAILY_REVENUE;
        read_view := 'allowed, rows: ' || n;
    EXCEPTION
        WHEN OTHER THEN read_view := 'refused: ' || SQLERRM;
    END;

    BEGIN
        SELECT COUNT(*) INTO :n FROM DEV_TIMOFEI_REVIEW.SCRATCH.NOTES;
        read_new_table := 'allowed, rows: ' || n;
    EXCEPTION
        WHEN OTHER THEN read_new_table := 'refused: ' || SQLERRM;
    END;

    BEGIN
        SELECT COUNT(*) INTO :n FROM DEV_TIMOFEI_REVIEW.SALES.CLONE_TOOL_PROBE;
        read_probe := 'allowed, rows: ' || n;
    EXCEPTION
        WHEN OTHER THEN read_probe := 'refused: ' || SQLERRM;
    END;

    BEGIN
        SELECT COUNT(*) INTO :n FROM DEV_TIMOFEI_REVIEW.SALES.CLONE_TOOL_VIEW;
        read_new_view := 'allowed, rows: ' || n;
    EXCEPTION
        WHEN OTHER THEN read_new_view := 'refused: ' || SQLERRM;
    END;

    BEGIN
        INSERT INTO DEV_TIMOFEI_REVIEW.SCRATCH.NOTES VALUES (2, 'unexpected write');
    EXCEPTION
        WHEN OTHER THEN insert_new := 'refused: ' || SQLERRM;
    END;

    BEGIN
        INSERT INTO DEV_TIMOFEI_REVIEW.SALES.CLONE_TOOL_PROBE VALUES (1);
    EXCEPTION
        WHEN OTHER THEN insert_probe := 'refused: ' || SQLERRM;
    END;

    BEGIN
        INSERT INTO DEV_TIMOFEI_REVIEW.SALES.ORDERS SELECT 5, '2025-11-04', 'Dave', 10 WHERE FALSE;
    EXCEPTION
        WHEN OTHER THEN insert_row := 'refused: ' || SQLERRM;
    END;

    BEGIN
        UPDATE DEV_TIMOFEI_REVIEW.SALES.ORDERS SET amount = 0 WHERE FALSE;
    EXCEPTION
        WHEN OTHER THEN update_rows := 'refused: ' || SQLERRM;
    END;

    BEGIN
        DELETE FROM DEV_TIMOFEI_REVIEW.SALES.ORDERS WHERE FALSE;
    EXCEPTION
        WHEN OTHER THEN delete_rows := 'refused: ' || SQLERRM;
    END;

    BEGIN
        CREATE TABLE DEV_TIMOFEI_REVIEW.SALES.RO_TEST (id INTEGER);
    EXCEPTION
        WHEN OTHER THEN create_table := 'refused: ' || SQLERRM;
    END;

    BEGIN
        GRANT SELECT ON TABLE DEV_TIMOFEI_REVIEW.SCRATCH.NOTES TO ROLE CLONE_TOOL;
    EXCEPTION
        WHEN OTHER THEN grant_select := 'refused: ' || SQLERRM;
    END;


    BEGIN
        DROP TABLE DEV_TIMOFEI_REVIEW.SCRATCH.NOTES;
    EXCEPTION
        WHEN OTHER THEN drop_table := 'refused: ' || SQLERRM;
    END;

    BEGIN
        SELECT COUNT(*) INTO :n FROM DEV.SALES.ORDERS;
        read_source := 'allowed, rows: ' || n;
    EXCEPTION
        WHEN OTHER THEN read_source := 'refused: ' || SQLERRM;
    END;

    checks := (
        SELECT step, action, expected, actual,
               CASE
                   WHEN NOT STARTSWITH(actual, expected) THEN '❌'
                   WHEN expected = 'allowed' THEN '✅'
                   WHEN actual ILIKE '%insufficient privileges%' OR actual ILIKE '%not authorized%'
                       OR actual ILIKE '%access control error%' THEN '✅'
                   ELSE 'Review error'
               END AS ok
        FROM (
            SELECT 1 AS step, 'read ORDERS' AS action, 'allowed' AS expected, :read_table AS actual
            UNION ALL SELECT 2, 'read the DAILY_REVENUE view', 'allowed', :read_view
            UNION ALL SELECT 3, 'read a table made after the clone', 'allowed', :read_new_table
            UNION ALL SELECT 4, 'insert into ORDERS', 'refused', :insert_row
            UNION ALL SELECT 5, 'update ORDERS', 'refused', :update_rows
            UNION ALL SELECT 6, 'delete from ORDERS', 'refused', :delete_rows
            UNION ALL SELECT 7, 'create a table', 'refused', :create_table
            UNION ALL SELECT 8, 'grant SELECT to another role', 'refused', :grant_select
            UNION ALL SELECT 9, 'drop disposable NOTES', 'refused', :drop_table
            UNION ALL SELECT 10, 'read DEV, the source', 'refused', :read_source
            UNION ALL SELECT 11, 'read new SALES table', 'allowed', :read_probe
            UNION ALL SELECT 12, 'read new SALES view', 'allowed', :read_new_view
            UNION ALL SELECT 13, 'insert in new schema', 'refused', :insert_new
            UNION ALL SELECT 14, 'insert in cloned schema', 'refused', :insert_probe
        )
        ORDER BY step
    );
    RETURN TABLE(checks);
END;
$$;
