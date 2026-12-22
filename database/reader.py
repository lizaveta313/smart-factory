"""Provision and verify the dedicated API login on the application database."""

from psycopg import Connection, sql

from database.config import PostgresConfig

TABLES = (
    "public.equipment", "public.equipment_latest", "public.window_aggregates",
    "public.anomalies", "public.factory_schema_migrations",
)
PROCEDURE = "public.persist_final_window(text,text,timestamptz,timestamptz,bigint,jsonb)"

READER_ACCESS = """
SELECT rolcanlogin AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
   AND NOT EXISTS (SELECT FROM pg_auth_members WHERE member = r.oid)
   AND has_database_privilege(r.oid, current_database(), 'CONNECT')
   AND NOT has_database_privilege(r.oid, current_database(), 'CREATE')
   AND has_schema_privilege(r.oid, 'public', 'USAGE')
   AND NOT has_schema_privilege(r.oid, 'public', 'CREATE')
   AND NOT has_function_privilege(r.oid, %(procedure)s, 'EXECUTE')
   AND NOT has_table_privilege(r.oid, 'public.window_result_conflicts', 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE')
   AND (SELECT bool_and(has_table_privilege(r.oid, name, 'SELECT')
                    AND NOT has_any_column_privilege(r.oid, name, 'INSERT, UPDATE, REFERENCES')
                    AND NOT has_table_privilege(r.oid, name, 'DELETE, TRUNCATE, TRIGGER'))
        FROM unnest(%(tables)s::text[]) AS tables(name))
FROM pg_roles AS r WHERE rolname = %(role)s
"""


def provision_reader(conn: Connection, reader: PostgresConfig, writer: str) -> None:
    owner, database = conn.execute("SELECT current_user, current_database()").fetchone()
    if reader.user in {owner, writer}:
        raise ValueError("The PostgreSQL API reader must be a separate login")
    role = sql.Identifier(reader.user)
    existing = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (reader.user,)).fetchone()
    if existing is None:
        conn.execute(sql.SQL("CREATE ROLE {} LOGIN").format(role))
    conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(database), role))
    conn.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role))
    tables = sql.SQL(", ").join(sql.Identifier(*table.split(".")) for table in TABLES)
    conn.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(tables, role))
    if conn.execute(READER_ACCESS, {"procedure": PROCEDURE, "tables": list(TABLES), "role": reader.user}).fetchone() != (True,):
        raise ValueError("The PostgreSQL API reader has incompatible privileges or role memberships")
    verifier = conn.pgconn.encrypt_password(reader.password.encode(), reader.user.encode(), b"scram-sha-256")
    conn.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(role, sql.Literal(verifier.decode())))
    conn.execute(sql.SQL("ALTER ROLE {} IN DATABASE {} SET default_transaction_read_only TO on")
                 .format(role, sql.Identifier(database)))
