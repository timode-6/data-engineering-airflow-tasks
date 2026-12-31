"""Snowflake development clones. Deploy this single file under CLONE_TOOL."""

import hashlib
import re
from dataclasses import dataclass

TOOL_ROLE = "CLONE_TOOL"
SYSTEM_ROLES = {
    "ACCOUNTADMIN", "ORGADMIN", "GLOBALORGADMIN", "SECURITYADMIN", "SYSADMIN",
    "USERADMIN", "PUBLIC", TOOL_ROLE,
}
SYSTEM_DATABASES = {"SNOWFLAKE", "SNOWFLAKE_SAMPLE_DATA"}
PROTECTED_DATABASES = SYSTEM_DATABASES | {"DEV", "TOOLS"}
NAME = re.compile(r"[A-Z_][A-Z0-9_]{0,254}")
FUTURE_TYPES = {"TABLE": "TABLES", "VIEW": "VIEWS", "SCHEMA": "SCHEMAS"}


@dataclass(frozen=True)
class Request:
    target: str
    source: str
    owner: str
    reader: str
    viewer: str

    @property
    def marker(self):
        # Bind the comment to both the viewer and the name. Never interpolate a login into SQL.
        data = f"{self.viewer}\0{self.target}\0{self.owner}".encode()
        return "CLONE_TOOL_V1_" + hashlib.sha256(data).hexdigest()


def role_options(query):
    roles = query("SHOW ROLES")
    if not any(r["name"] == TOOL_ROLE and r["is_current"] == "Y" for r in roles):
        raise ValueError(f"Run the app as {TOOL_ROLE}. Check the deployment settings.")
    custom = {
        r["name"]: r for r in roles
        if NAME.fullmatch(r["name"]) and r["name"] not in SYSTEM_ROLES
    }
    owners = sorted(name for name, row in custom.items() if row["is_inherited"] == "Y")
    if not owners:
        raise ValueError(f"{TOOL_ROLE} must inherit a custom owner role.")
    return owners, set(custom)


def find_database(query, name):
    # LIKE treats underscores as wildcards. Require an exact match as well.
    return next((r for r in query(f"SHOW DATABASES LIKE '{name}'") if r["name"] == name), None)


def check(req, owners, roles):
    if not req.viewer or not req.viewer.strip():
        raise ValueError("Snowflake viewer identity is unavailable. Open the deployed app.")
    for label, name in (("Target", req.target), ("Source", req.source),
                        ("Owner", req.owner), ("Reader", req.reader)):
        if not NAME.fullmatch(name):
            raise ValueError(f"{label} must be a plain uppercase name with letters, digits or _.")
    if req.target in PROTECTED_DATABASES:
        raise ValueError(f"{req.target} is protected and cannot be a target.")
    if not req.target.startswith("DEV_") or req.target == "DEV_":
        raise ValueError("Use DEV_ followed by a clone name, for example DEV_TIMOFEI.")
    if req.target == req.source:
        raise ValueError("Choose different source and target databases.")
    if req.source in SYSTEM_DATABASES or req.source == "TOOLS":
        raise ValueError(f"{req.source} cannot be used as a source.")
    if req.owner == req.reader:
        raise ValueError("The owner and read-only roles must be different.")
    if {req.owner, req.reader} & SYSTEM_ROLES:
        raise ValueError("System roles, PUBLIC and CLONE_TOOL cannot be owners or readers.")
    if req.owner not in owners or req.reader not in roles:
        raise ValueError("Choose an inherited owner and an existing custom read-only role.")


def future_revokes(query, database, target):
    """Plan clone-only revokes. Include schema overrides as well as database grants."""
    schemas = set()
    rows = query(f"SHOW SCHEMAS IN DATABASE {database}")
    if len(rows) >= 10000:
        raise ValueError("Schema list may be truncated. Review the source manually.")
    for row in rows:
        name = row["name"]
        if name == "INFORMATION_SCHEMA":
            continue
        if not NAME.fullmatch(name):
            raise ValueError("This tool requires plain uppercase schema names.")
        schemas.add(name)

    scopes = [f"DATABASE {database}"] + [f"SCHEMA {database}.{s}" for s in sorted(schemas)]
    commands = set()
    for scope in scopes:
        grants = query(f"SHOW FUTURE GRANTS IN {scope}")
        if len(grants) >= 10000:
            raise ValueError("Future grant list may be truncated. Review the source manually.")
        for row in grants:
            kind = row["grant_on"]
            role = row["grantee_name"]
            privilege = row["privilege"]
            if (kind not in FUTURE_TYPES or row["grant_to"] != "ROLE"
                    or not NAME.fullmatch(role) or not re.fullmatch(r"[A-Z]+( [A-Z]+)*", privilege)):
                raise ValueError(f"Unsupported future grant in {scope}. Review it manually.")
            # SHOW may report the same schema rule in both result sets.
            parts = row["name"].split(".")
            if parts[0] != database or parts[-1] != f"<{kind}>":
                raise ValueError(f"Unexpected future grant name in {scope}.")
            if len(parts) == 2:
                destination = f"DATABASE {target}"
            elif len(parts) == 3 and parts[1] in schemas and kind != "SCHEMA":
                destination = f"SCHEMA {target}.{parts[1]}"
            else:
                raise ValueError(f"Unexpected future grant scope in {scope}.")
            commands.add(
                f"REVOKE {privilege} ON FUTURE {FUTURE_TYPES[kind]} IN {destination} FROM ROLE {role}"
            )
    return tuple(sorted(commands))


@dataclass(frozen=True)
class Plan:
    request: Request
    source_created: str
    existing_owner: str
    existing_created: str
    revokes: tuple

    def creation(self):
        r = self.request
        return f"CREATE DATABASE {r.target} CLONE {r.source} COMMENT = '{r.marker}'"

    def permissions(self):
        r = self.request
        db = f"DATABASE {r.target}"
        # Transfer child ownership first. Give the reader database USAGE last.
        return [
            f"GRANT OWNERSHIP ON ALL {kind} IN {db} TO ROLE {r.owner} REVOKE CURRENT GRANTS"
            for kind in ("SCHEMAS", "TABLES", "VIEWS")
        ] + [
            f"GRANT OWNERSHIP ON {db} TO ROLE {r.owner} REVOKE CURRENT GRANTS",
        ] + [
            f"GRANT {privilege} ON {scope} {kind} IN {db} TO ROLE {r.reader}"
            for scope in ("ALL", "FUTURE")
            for privilege, kind in (("USAGE", "SCHEMAS"), ("SELECT", "TABLES"), ("SELECT", "VIEWS"))
        ] + [f"GRANT USAGE ON {db} TO ROLE {r.reader}"]

    def preview(self):
        lines = []
        if self.existing_owner:
            lines.append(f"DROP DATABASE {self.request.target};")
        lines.append(self.creation() + ";")
        lines.append("-- Verify copied future grants before and after cleanup.")
        return "\n".join(lines + [sql + ";" for sql in (*self.revokes, *self.permissions())])


def prepare(query, req, options):
    check(req, *options)
    source = find_database(query, req.source)
    if not source:
        raise ValueError(f"{req.source} is missing or inaccessible.")
    existing = find_database(query, req.target)
    if existing:
        if existing["owner"] not in (req.owner, TOOL_ROLE):
            raise ValueError(f"{req.target} belongs to another role.")
        if existing.get("comment") != req.marker:
            raise ValueError("This database is unmarked or belongs to another viewer or owner. "
                             "Use a fresh name.")
    return Plan(
        req, str(source["created_on"]), existing["owner"] if existing else "",
        str(existing["created_on"]) if existing else "",
        future_revokes(query, req.source, req.target),
    )


def execute(query, plan, confirmed=False, progress=lambda sql: None):
    req = plan.request
    if plan.existing_owner and not confirmed:
        raise ValueError("Confirm the drop first.")
    # Re-read app role, owners, timestamps and grants immediately before any DDL.
    if prepare(query, req, role_options(query)) != plan:
        raise ValueError("The plan changed. Refresh SQL and review it again.")

    def apply(sql):
        query(sql)
        progress(sql)

    if plan.existing_owner:
        apply(f"DROP DATABASE {req.target}")
    apply(plan.creation())
    copied = future_revokes(query, req.target, req.target)
    if copied != plan.revokes:
        raise ValueError("Copied grants differ from the preview. Stopped before sharing the clone.")
    for sql in copied:
        apply(sql)
    if copied and future_revokes(query, req.target, req.target):
        raise ValueError("Future grants remain. Stopped before sharing the clone.")
    for sql in plan.permissions():
        apply(sql)


def main():
    import streamlit as st

    st.set_page_config(page_title="Snowflake DB Clone Tool", page_icon="🧩")
    st.title("🧩 Snowflake DB Clone Tool")
    session = st.connection("snowflake").session()

    def query(sql):
        return [
            {key.strip('"').lower(): value for key, value in row.as_dict().items()}
            for row in session.sql(sql).collect()
        ]

    try:
        viewer = getattr(st.user, "user_name", "")
        options = role_options(query)
    except Exception as error:
        st.error(f"Cannot verify Snowflake identity or roles. {error}")
        return
    owners, _ = options
    st.caption(f"App role: {TOOL_ROLE} · Viewer: {viewer}")
    target = st.text_input("Target DB name", placeholder="DEV_TIMOFEI",
                           help="Use DEV_ and a unique name. Only your marked clones can be replaced.")
    source = st.text_input("Clone from DB", "DEV")
    owner = st.selectbox("Owner role", owners,
                         index=owners.index("DEVELOPMENT") if "DEVELOPMENT" in owners else 0)
    reader = st.text_input("Read-only role", "READ_ONLY_ROLE")
    req = Request(target.strip().upper(), source.strip().upper(), owner, reader.strip().upper(), viewer)
    if st.button("🔄 Refresh SQL"):
        st.session_state.pop("preview", None)
    if not target:
        st.caption("Enter a target name to preview the SQL.")
        return
    try:
        plan = prepare(query, req, options)
    except Exception as error:
        st.session_state.pop("preview", None)
        st.error(str(error))
        return

    previous = st.session_state.get("preview")
    # Reruns recreate the dataclasses. Compare a stable string across runs.
    key = hashlib.sha256(repr(plan).encode()).hexdigest()
    st.session_state["preview"] = key
    st.subheader("Generated SQL")
    st.code(plan.preview(), language="sql")
    confirmed = False
    if plan.existing_owner:
        st.warning(f"{req.target} already exists (owner: {plan.existing_owner}). "
                   "Recreating it will discard its current contents.")
        confirmed = st.checkbox(f"Drop {req.target} and clone it again", key=key)
    if st.button("🚀 Execute SQL", type="primary", disabled=bool(plan.existing_owner and not confirmed)):
        if previous != key:
            st.warning("The preview changed. Check the SQL and click Execute again.")
            return
        st.session_state.pop("preview", None)
        with st.status("Running clone plan...", expanded=True) as status:
            try:
                execute(query, plan, confirmed, lambda sql: st.code(sql, language="sql"))
            except Exception as error:
                status.update(label="Stopped. Review the last completed step.", state="error")
                st.error(str(error))
                st.info("DDL may already have committed. Refresh SQL to inspect the target.")
                return
            status.update(label="Clone completed", state="complete", expanded=False)
        st.success(f"{req.target} cloned from {req.source}. Owner: {owner}. Reader: {req.reader}.")
        try:
            st.dataframe(query(f"SHOW GRANTS ON DATABASE {req.target}"), hide_index=True)
            st.dataframe(query(f"SHOW FUTURE GRANTS IN DATABASE {req.target}"), hide_index=True)
        except Exception as error:
            st.caption(f"Couldn't display grants: {error}")


if __name__ == "__main__":
    main()
