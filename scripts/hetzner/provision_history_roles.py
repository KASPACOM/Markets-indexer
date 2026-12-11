#!/usr/bin/env python3
"""Provision history principals on an explicitly identified DEV canonical DB."""
import argparse
import os
import psycopg
from psycopg import sql


def provision(conn, instance, worker, api, password):
    if len(password)<20:raise ValueError('worker credential must contain at least 20 characters')
    identity = conn.execute("SELECT network,format_version,instance_id::text FROM shadow_v2.identity").fetchone()
    if identity != ('testnet-10', 2, instance):
        raise ValueError('canonical DEV database identity mismatch')
    owner, database = conn.execute('SELECT current_user,current_database()').fetchone()
    if worker in (owner, api) or worker in ('markets_history_worker', 'markets_history_observer'):
        raise ValueError('worker login must be a separate principal')
    if not conn.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (api,)).fetchone():
        raise ValueError('API login must already exist')
    if conn.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (worker,)).fetchone():
        privileged = conn.execute("SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls FROM pg_roles WHERE rolname=%s", (worker,)).fetchone()[0]
        if privileged or conn.execute("SELECT has_table_privilege(%s,'public.covenant_utxos','INSERT,UPDATE,DELETE') OR has_table_privilege(%s,'shadow_v2.control','UPDATE')", (worker, worker)).fetchone()[0]:
            raise ValueError('existing worker login has canonical privileges; refusing reuse')
    else:
        conn.execute(sql.SQL('CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 2').format(sql.Identifier(worker)))
    conn.execute(sql.SQL('ALTER ROLE {} PASSWORD {} CONNECTION LIMIT 2').format(sql.Identifier(worker), sql.Literal(password)))
    conn.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(sql.Identifier(database), sql.Identifier(worker)))
    conn.execute(sql.SQL('GRANT markets_history_worker TO {}').format(sql.Identifier(worker)))
    conn.execute(sql.SQL('GRANT markets_history_observer TO {}').format(sql.Identifier(api)))
    # The deployed queue login is NOINHERIT. Grant this narrow read capability
    # directly rather than changing inheritance for all its existing roles.
    conn.execute(sql.SQL('GRANT USAGE ON SCHEMA shadow_v2 TO {}').format(sql.Identifier(api)))
    conn.execute(sql.SQL('GRANT EXECUTE ON FUNCTION shadow_v2.history_status() TO {}').format(sql.Identifier(api)))


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument('--worker-login', required=True)
    args.add_argument('--api-login', required=True)
    cli = args.parse_args()
    # No credentials are accepted in arguments or printed. Deployment supplies
    # the password through its existing secret/environment-file mechanism.
    with psycopg.connect(os.environ['HISTORY_ADMIN_DSN']) as conn:
        provision(conn, os.environ['SHADOW_INSTANCE_ID'], cli.worker_login,
                  cli.api_login, os.environ['HISTORY_WORKER_PASSWORD'])
    print('History worker and observer grants installed on the verified DEV database.')


if __name__ == '__main__':
    main()
