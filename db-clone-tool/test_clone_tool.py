"""Offline regression tests. No credentials, Streamlit install or Snowflake DDL."""

import unittest
from dataclasses import replace

from streamlit_app import Request, SYSTEM_ROLES, execute, prepare, role_options


REQUEST = Request("DEV_TIMOFEI", "DEV", "DEVELOPMENT", "READ_ONLY_ROLE", "TIM")


def grant(scope, privilege="INSERT", kind="TABLE", role=REQUEST.reader):
    return dict(name=f"{scope}.<{kind}>", privilege=privilege, grant_on=kind,
                grant_to="ROLE", grantee_name=role)


class Catalog:
    """Small SHOW result fixture. Record DDL without running it."""

    def __init__(self):
        self.roles = [
            dict(name=role, is_current="Y" if role == "CLONE_TOOL" else "N",
                 is_inherited="Y" if role == "DEVELOPMENT" else "N")
            for role in ("CLONE_TOOL", "DEVELOPMENT", "READ_ONLY_ROLE", "PUBLIC")
        ]
        self.databases = {"DEV": dict(name="DEV", owner="DEVELOPMENT", created_on="1")}
        self.future = {}
        self.ddl = []
        self.keep_grants = False

    def existing(self, owner=REQUEST.owner, comment=REQUEST.marker):
        self.databases[REQUEST.target] = dict(
            name=REQUEST.target, owner=owner, comment=comment, created_on="2"
        )

    def query(self, sql):
        if sql == "SHOW ROLES":
            return self.roles
        if sql.startswith("SHOW DATABASES LIKE"):
            return list(self.databases.values())
        if sql.startswith("SHOW SCHEMAS IN DATABASE"):
            return [dict(name="SALES"), dict(name="INFORMATION_SCHEMA")]
        if sql.startswith("SHOW FUTURE GRANTS IN"):
            return self.future.get(sql.split()[-1], [])
        if sql.startswith("SHOW"):
            raise AssertionError(sql)
        self.ddl.append(sql)
        if sql.startswith("REVOKE") and not self.keep_grants:
            scope = sql.split(" IN ")[1].split()[1]
            self.future[scope] = []
        return []

    def plan(self, **changes):
        return prepare(self.query, replace(REQUEST, **changes), role_options(self.query))


class TestClone(unittest.TestCase):
    def setUp(self):
        self.db = Catalog()

    def test_reported_dev_overwrite(self):
        self.db.existing()
        with self.assertRaisesRegex(ValueError, "protected"):
            self.db.plan(target="DEV", source="DEV_TIMOFEI")
        self.assertEqual(self.db.ddl, [])

    def test_targets_and_identifiers(self):
        for target in ("TOOLS", "SNOWFLAKE", "SNOWFLAKE_SAMPLE_DATA", "DEV_", "PROD",
                       "DEV_A; DROP DATABASE DEV", "DEV_A' OR '1", '"DEV_T"', "DEV_" + "X"*252):
            with self.subTest(target=target), self.assertRaises(ValueError):
                self.db.plan(target=target)
        for source in (REQUEST.target, "TOOLS", "SNOWFLAKE", "MISSING"):
            with self.subTest(source=source), self.assertRaises(ValueError):
                self.db.plan(source=source)

    def test_roles_fail_closed(self):
        for role in SYSTEM_ROLES:
            for field in ("owner", "reader"):
                with self.subTest(field=field, role=role), self.assertRaisesRegex(ValueError, "System"):
                    self.db.plan(**{field: role})
        for invalid in (dict(reader=REQUEST.owner), dict(reader="MISSING"), dict(viewer=""),
                        dict(reader="X;--"), dict(owner=REQUEST.reader, reader=REQUEST.owner)):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.db.plan(**invalid)
        self.db.roles = []
        with self.assertRaises(ValueError):
            self.db.plan()

    def test_fresh_clone_never_drops(self):
        plan = self.db.plan()
        self.assertNotIn("DROP", plan.preview())
        execute(self.db.query, plan)
        self.assertIn(f"CREATE DATABASE DEV_TIMOFEI CLONE DEV COMMENT = '{REQUEST.marker}'",
                      self.db.ddl[0])
        self.assertEqual(self.db.ddl[-1], "GRANT USAGE ON DATABASE DEV_TIMOFEI TO ROLE READ_ONLY_ROLE")
        self.assertEqual(plan.preview().count(" ON FUTURE "), 3)

    def test_other_viewer_unmarked_or_wrong_role(self):
        for owner, comment in (("DEVELOPMENT", None), ("CLONE_TOOL", "unrelated"),
                               ("OTHER", REQUEST.marker),
                               ("DEVELOPMENT", replace(REQUEST, viewer="ALICE").marker),
                               ("CLONE_TOOL", replace(REQUEST, target="DEV_OTHER").marker)):
            self.db.existing(owner, comment)
            with self.subTest(owner=owner, comment=comment), self.assertRaises(ValueError):
                self.db.plan()
        self.assertFalse(self.db.ddl)

    def test_recreate_and_recover_both_require_confirmation(self):
        for owner in ("DEVELOPMENT", "CLONE_TOOL"):
            self.db.existing(owner)
            plan = self.db.plan()
            with self.assertRaisesRegex(ValueError, "Confirm"):
                execute(self.db.query, plan)
            self.assertFalse(self.db.ddl)
            execute(self.db.query, plan, confirmed=True)
            self.assertEqual(self.db.ddl[0], "DROP DATABASE DEV_TIMOFEI")
            self.db.ddl.clear()

    def test_target_appears_or_is_replaced_after_preview(self):
        plan = self.db.plan()
        self.db.existing()
        with self.assertRaisesRegex(ValueError, "changed"):
            execute(self.db.query, plan, confirmed=True)
        plan = self.db.plan()
        self.db.databases[REQUEST.target]["created_on"] = "3"
        with self.assertRaisesRegex(ValueError, "changed"):
            execute(self.db.query, plan, confirmed=True)
        self.assertFalse(self.db.ddl)

    def test_db_and_schema_future_grants_before_sharing(self):
        for db in ("DEV", REQUEST.target):
            self.db.future[db] = [grant(db)]
            self.db.future[db + ".SALES"] = [grant(db + ".SALES", "UPDATE", role="OTHER")]
        execute(self.db.query, self.db.plan())
        self.assertEqual(self.db.ddl[1:3], [
            "REVOKE INSERT ON FUTURE TABLES IN DATABASE DEV_TIMOFEI FROM ROLE READ_ONLY_ROLE",
            "REVOKE UPDATE ON FUTURE TABLES IN SCHEMA DEV_TIMOFEI.SALES FROM ROLE OTHER",
        ])
        self.assertEqual(len(self.db.future["DEV"]), 1)
        self.assertEqual(len(self.db.future["DEV.SALES"]), 1)

    def test_repeated_schema_results_deduplicated(self):
        self.db.future["DEV"] = self.db.future["DEV.SALES"] = [grant("DEV.SALES")]
        self.assertEqual(len(self.db.plan().revokes), 1)

    def test_unsupported_grants_block_even_a_confirmed_drop(self):
        self.db.existing()
        for row in (grant("DEV", kind="STAGE"), grant("DEV", role="A;--"),
                    grant("DEV", privilege="SELECT;--"), grant("UNRELATED"),
                    dict(grant("DEV"), grant_to="DATABASE_ROLE")):
            self.db.future["DEV"] = [row]
            with self.subTest(row=row), self.assertRaises(ValueError):
                self.db.plan()
        self.assertFalse(self.db.ddl)

    def test_failed_cleanup_or_changed_grants_stop_before_handoff(self):
        self.db.future[REQUEST.target] = [grant(REQUEST.target)]
        with self.assertRaisesRegex(ValueError, "differ"):
            execute(self.db.query, self.db.plan())
        self.db.keep_grants = True
        self.db.future["DEV"] = [grant("DEV")]
        with self.assertRaisesRegex(ValueError, "remain"):
            execute(self.db.query, self.db.plan())
        self.assertFalse(any(sql.startswith("GRANT") for sql in self.db.ddl))


if __name__ == "__main__":
    unittest.main()
