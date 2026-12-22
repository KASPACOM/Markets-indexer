"""Conservative FK impact proof for an acknowledged, verified serving baseline.

This never substitutes an already-valid flag for checking changed data. Callers
must supply every canonical effect and every new projection effect. Unsupported
or incomplete proofs request the existing full PostgreSQL validation instead.
"""
import json

from psycopg import sql
from psycopg.types.json import Jsonb

PROBE_PAGE_KEYS = 128
MAX_KEY_BYTES = 1048576
MAX_PAGE_BYTES = 16777216


def catalog(bank):
    return bank.execute("""
        SELECT c.oid, c.conname, c.conrelid, c.confrelid,
          n.nspname AS child_schema, ch.relname AS child_table,
          pn.nspname AS parent_schema, p.relname AS parent_table,
          pg_get_constraintdef(c.oid) AS definition,
          c.convalidated, c.confmatchtype, c.conpfeqop,
          ARRAY(SELECT a.attname FROM unnest(c.conkey) WITH ORDINALITY k(num,ord)
                JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.num ORDER BY k.ord) AS child_columns,
          ARRAY(SELECT a.attname FROM unnest(c.confkey) WITH ORDINALITY k(num,ord)
                JOIN pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=k.num ORDER BY k.ord) AS parent_columns,
          c.convalidated AND c.confmatchtype='s' AND c.conparentid=0
            AND ch.relkind='r' AND p.relkind='r' AND pn.nspname='public'
            AND NOT ch.relrowsecurity AND NOT p.relrowsecurity
            AND NOT EXISTS(SELECT 1 FROM pg_inherits i WHERE
                i.inhrelid IN (ch.oid,p.oid) OR i.inhparent IN (ch.oid,p.oid))
            AND NOT EXISTS(
                SELECT 1 FROM unnest(c.conkey,c.confkey,c.conpfeqop) k(child,parent,op)
                JOIN pg_attribute ca ON ca.attrelid=ch.oid AND ca.attnum=k.child
                JOIN pg_attribute pa ON pa.attrelid=p.oid AND pa.attnum=k.parent
                JOIN pg_operator o ON o.oid=k.op
                WHERE ca.atttypid<>pa.atttypid OR ca.attcollation<>pa.attcollation
                  OR ca.atttypid NOT IN (17,20,21,23,25,1043,2950)
                  OR ca.attgenerated<>'' OR pa.attgenerated<>''
                  OR o.oprnamespace<>'pg_catalog'::regnamespace OR o.oprname<>'='
            ) AS supported,
          cardinality(c.conkey)=1 AND EXISTS(
            SELECT 1 FROM pg_index i JOIN pg_class ix ON ix.oid=i.indexrelid
            JOIN pg_am am ON am.oid=ix.relam
            JOIN pg_attribute ca ON ca.attrelid=ch.oid AND ca.attnum=c.conkey[1]
            JOIN pg_opclass oc ON oc.oid=i.indclass[0]
            WHERE i.indrelid=ch.oid AND i.indisvalid AND i.indisready
              AND i.indpred IS NULL AND i.indexprs IS NULL AND am.amname='btree'
              AND i.indkey[0]=c.conkey[1] AND i.indcollation[0]=ca.attcollation
              AND EXISTS(SELECT 1 FROM pg_amop ao WHERE ao.amopfamily=oc.opcfamily
                  AND ao.amopopr=c.conpfeqop[1] AND ao.amopstrategy=3)
          ) AS indexed_probe,
          ARRAY(SELECT ROW(a.attnum,a.attname,a.atttypid,a.atttypmod,a.attcollation,a.attgenerated)::text
                FROM pg_attribute a WHERE a.attrelid IN (ch.oid,p.oid)
                  AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attrelid,a.attnum) AS schema_columns
        FROM pg_constraint c JOIN pg_class ch ON ch.oid=c.conrelid
        JOIN pg_namespace n ON n.oid=ch.relnamespace
        JOIN pg_class p ON p.oid=c.confrelid JOIN pg_namespace pn ON pn.oid=p.relnamespace
        WHERE n.nspname='public' AND c.contype='f' ORDER BY c.oid
    """).fetchall()


class Impact:
    def __init__(self, constraints):
        self.constraints = constraints
        self.children = set()
        self.parent_keys = {r['oid']: {} for r in constraints}
        self.child_keys = {r['oid']: {} for r in constraints}
        self.full = set()
        self.complete = True
        self.events = 0
        self.key_bytes = 0
        self.tables = sorted({r[key] for r in constraints for key in ('child_table', 'parent_table')})

    def observe(self, table, before, after):
        if not self.complete:
            return
        # Effects arrive from a frozen interval in bounded pages. Retain only
        # deduplicated keys under MAX_KEY_BYTES, not the event stream itself.
        self.events += 1
        if before is None and after is None:
            self.complete = False
            return
        self.children.add(table)
        for r in self.constraints:
            if r['oid'] in self.full:
                continue
            if table == r['child_table'] and after is not None:
                names = r['child_columns']
                if any(name not in after for name in names):
                    self.complete = False
                    return
                if not r['supported']:
                    self.full.add(r['oid'])
                elif all(after[name] is not None for name in names):
                    # MATCH SIMPLE exempts a key containing NULL. Check all
                    # other new keys against the final parent state, including
                    # updates whose FK value did not change.
                    self.remember(self.child_keys[r['oid']],
                                  {name: after[name] for name in names}, r['oid'])
            if r['oid'] in self.full:
                continue
            if table != r['parent_table'] or before is None:
                continue  # Inserting a parent cannot invalidate an existing FK.
            names = r['parent_columns']
            if any(name not in before or (after is not None and name not in after) for name in names):
                self.complete = False
                return
            if after is not None and all(before[name] == after[name] for name in names):
                continue
            if not r['supported'] or not r['indexed_probe']:
                self.full.add(r['oid'])
                continue
            key = {name: before[name] for name in names}
            self.remember(self.parent_keys[r['oid']], key, r['oid'])

    def remember(self, keys, key, constraint):
        encoded = json.dumps(key, sort_keys=True)
        if encoded in keys:
            return
        size = len(encoded.encode())
        if self.key_bytes + size > MAX_KEY_BYTES:
            # This constraint will receive full PostgreSQL validation. Release
            # its retained keys while preserving complete proofs for other FKs.
            self.full.add(constraint)
            for tracked in (self.child_keys[constraint], self.parent_keys[constraint]):
                self.key_bytes -= sum(len(value.encode()) for value in tracked)
                tracked.clear()
            return
        self.key_bytes += size
        keys[encoded] = key

    def required(self, bank, current):
        if not self.complete or current != self.constraints:
            return current
        required = []
        for r in current:
            if not r['supported'] or r['oid'] in self.full:
                required.append(r)
                continue
            child_keys = list(self.child_keys[r['oid']].values())
            if child_keys:
                # Probe the parent's unique index, not the entire child table.
                # Missing keys conservatively invoke PostgreSQL's validator:
                # a transient child may already have been deleted or updated.
                predicate = sql.SQL(' AND ').join(
                    sql.SQL('p.{} OPERATOR(pg_catalog.=) c.{}').format(
                        sql.Identifier(parent), sql.Identifier(child))
                    for parent, child in zip(r['parent_columns'], r['child_columns']))
                query = sql.SQL('SELECT EXISTS(SELECT 1 FROM jsonb_populate_recordset(NULL::{},%s) c WHERE NOT EXISTS(SELECT 1 FROM {} p WHERE {})) AS missing').format(
                    sql.Identifier(r['child_schema'], r['child_table']),
                    sql.Identifier(r['parent_schema'], r['parent_table']), predicate)
                missing = False
                for offset in range(0, len(child_keys), PROBE_PAGE_KEYS):
                    if bank.execute(query, (Jsonb(child_keys[offset:offset + PROBE_PAGE_KEYS]),)).fetchone()['missing']:
                        missing = True
                        break
                if missing:
                    required.append(r)
                    continue
            keys = list(self.parent_keys[r['oid']].values())
            if not keys:
                continue
            # An old parent key with no surviving child references is harmless.
            # If references survive, PostgreSQL's full validator decides validity.
            query = sql.SQL('SELECT EXISTS(SELECT 1 FROM {} c JOIN jsonb_populate_recordset(NULL::{},%s) p ON p.{} OPERATOR(pg_catalog.=) c.{}) AS referenced').format(
                sql.Identifier(r['child_schema'], r['child_table']),
                sql.Identifier(r['parent_schema'], r['parent_table']),
                sql.Identifier(r['parent_columns'][0]), sql.Identifier(r['child_columns'][0]))
            for offset in range(0, len(keys), PROBE_PAGE_KEYS):
                if bank.execute(query, (Jsonb(keys[offset:offset + PROBE_PAGE_KEYS]),)).fetchone()['referenced']:
                    required.append(r)
                    break
        return required


def capture_projection_effects(bank, impact, cursor):
    while impact.complete:
        rows = bank.execute("""SELECT * FROM (
            SELECT p.*,sum(coalesce(octet_length(before_row::text),0)+
              coalesce(octet_length(after_row::text),0)+256) OVER(ORDER BY id) AS bytes
            FROM (SELECT id,table_name,before_row,after_row FROM serving_v2.projection_undo
                  WHERE id>%s AND table_name=ANY(%s) ORDER BY id LIMIT 128) p
            ) bounded WHERE bytes<=%s ORDER BY id""", (cursor, impact.tables, MAX_PAGE_BYTES)).fetchall()
        if not rows:
            if bank.execute('SELECT 1 FROM serving_v2.projection_undo WHERE id>%s AND table_name=ANY(%s) LIMIT 1',
                            (cursor, impact.tables)).fetchone():
                impact.complete = False
            return
        for row in rows:
            impact.observe(row['table_name'], row['before_row'], row['after_row'])
        cursor = rows[-1]['id']


def lock_relations(bank, constraints):
    # Hold DML/DDL conflicts through validation and the bank fence. The projector
    # subprocess has already exited; API readers can continue on the other bank.
    tables = sorted({(r[oid], r[schema], r[name]) for r in constraints
                     for oid, schema, name in (('conrelid','child_schema','child_table'),
                                               ('confrelid','parent_schema','parent_table'))})
    if tables:
        bank.execute(sql.SQL('LOCK TABLE {} IN SHARE MODE').format(
            sql.SQL(',').join(sql.Identifier(schema, name) for _, schema, name in tables)))
