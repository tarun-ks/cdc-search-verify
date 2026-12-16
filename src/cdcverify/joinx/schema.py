"""Join-derived documents: source schema, seed, ES mapping.
Document D(item) = (title, cat_id, cat_name, cat_tier) for items with status='PUBLISHED' whose category is active;
it is a function of TWO rows (the item and the category it references). Every write to either table draws a fresh
statement-time token `gen` (identity only, NOT commit-ordered; see the bracket protocol)."""
from __future__ import annotations

from .. import common as C

SLOT = "jslot"
PUB = "jpub"
INDEX = "jdocs_v1"
HUB = 1

SCHEMA_SQL = """
DROP PUBLICATION IF EXISTS jpub;
DROP TABLE IF EXISTS jitem, jcat CASCADE;
DROP SEQUENCE IF EXISTS jgen;
DROP SEQUENCE IF EXISTS jitem_id_seq;
DROP SEQUENCE IF EXISTS jcat_id_seq;
CREATE SEQUENCE jgen;
CREATE SEQUENCE jitem_id_seq;
CREATE SEQUENCE jcat_id_seq;
CREATE TABLE jcat (cat_id int PRIMARY KEY, name text NOT NULL, tier int NOT NULL, active boolean NOT NULL DEFAULT true,
                   gen bigint NOT NULL DEFAULT 0);
CREATE TABLE jitem (id bigint PRIMARY KEY, title text NOT NULL, cat_id int NOT NULL, status text NOT NULL,
                    gen bigint NOT NULL DEFAULT 0);
CREATE INDEX jitem_cat ON jitem (cat_id);
CREATE OR REPLACE FUNCTION jgen_t() RETURNS trigger AS $$ BEGIN NEW.gen := nextval('jgen'); RETURN NEW; END $$ LANGUAGE plpgsql;
CREATE TRIGGER jitem_gen BEFORE INSERT OR UPDATE ON jitem FOR EACH ROW EXECUTE FUNCTION jgen_t();
CREATE TRIGGER jcat_gen BEFORE INSERT OR UPDATE ON jcat FOR EACH ROW EXECUTE FUNCTION jgen_t();
CREATE PUBLICATION jpub FOR TABLE jitem, jcat;
"""


def apply(conn):
    conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s", (SLOT,))
    conn.execute(SCHEMA_SQL)


def seed(conn, n_items: int, n_cats: int, hub_share: float, seed: int):
    """Deterministic seed: category 1 is the hub (hub_share of the items); the rest follow a skewed (u^2) law."""
    conn.execute("TRUNCATE jitem, jcat")
    conn.execute(
        f"INSERT INTO jcat (cat_id, name, tier, active) "
        f"SELECT g, 'cat-' || g || '-v0', g % 5, true FROM generate_series(1, {n_cats}) g")
    conn.execute(
        f"""INSERT INTO jitem (id, title, cat_id, status)
            SELECT g, 'item-' || g || '-' || substr(md5(g::text || '{seed}'), 1, 8),
                   CASE WHEN u < {hub_share} THEN 1 ELSE 2 + floor(({n_cats} - 1) * power(u2, 2))::int END,
                   CASE WHEN (hashtext(g::text || '{seed}s') & 2147483647) % 100 < 8 THEN 'ARCHIVED' ELSE 'PUBLISHED' END
              FROM (SELECT g, (hashtext(g::text || '{seed}a') & 2147483647) / 2147483648.0 AS u,
                           (hashtext(g::text || '{seed}b') & 2147483647) / 2147483648.0 AS u2
                      FROM generate_series(1, {n_items}) g) s""")
    conn.execute(f"SELECT setval('jitem_id_seq', {n_items})")
    conn.execute(f"SELECT setval('jcat_id_seq', {n_cats})")
    conn.execute("ANALYZE jitem; ANALYZE jcat")


ITEM_CAN_CAT, CAT_CAN_CAT = 100001, 100002
ITEM_CAN_BASE, CAT_CAN_BASE = 9_000_000, 9_100_000
N_ITEM_CAN, N_CAT_CAN = 8, 100
ONE_CAT, ONE_ITEM = 100003, 9_200_000      # a private category with exactly one item (smallest rung of the fan-out ladder)


def seed_canaries(conn):
    """Private rows for the lag canaries (E13): 8 items in one private category, and a private category with 100 items."""
    conn.execute("INSERT INTO jcat (cat_id, name, tier, active) VALUES (%s, 'can-item-v0', 0, true), (%s, 'can-cat-v0', 0, true)",
                 (ITEM_CAN_CAT, CAT_CAN_CAT))
    conn.execute("INSERT INTO jitem (id, title, cat_id, status) SELECT %s + g, 'can-item-' || g || '-0', %s, 'PUBLISHED' "
                 "FROM generate_series(0, %s) g", (ITEM_CAN_BASE, ITEM_CAN_CAT, N_ITEM_CAN - 1))
    conn.execute("INSERT INTO jitem (id, title, cat_id, status) SELECT %s + g, 'can-cat-member-' || g, %s, 'PUBLISHED' "
                 "FROM generate_series(0, %s) g", (CAT_CAN_BASE, CAT_CAN_CAT, N_CAT_CAN - 1))
    conn.execute("INSERT INTO jcat (cat_id, name, tier, active) VALUES (%s, 'one-v0', 0, true)", (ONE_CAT,))
    conn.execute("INSERT INTO jitem (id, title, cat_id, status) VALUES (%s, 'one-item', %s, 'PUBLISHED')", (ONE_ITEM, ONE_CAT))


def ladder_cats(conn, targets=(1, 100, 1000, 4000)):
    """Pick, for each target size, the ordinary category (id 2..) whose item count is closest. Returns [(cat_id, items)]."""
    rows = conn.execute("SELECT cat_id, count(*) FROM jitem WHERE cat_id BETWEEN 2 AND 99999 GROUP BY cat_id").fetchall()
    out, used = [], set()
    for tg in targets:
        best = min((r for r in rows if r[0] not in used), key=lambda r: abs(r[1] - tg))
        used.add(best[0]); out.append((int(best[0]), int(best[1])))
    return out


def index_body(shards=3):
    return {"settings": {"number_of_shards": shards, "number_of_replicas": 0, "refresh_interval": "1s"},
            "mappings": {"dynamic": "strict", "properties": {
                "id": {"type": "long"}, "title": {"type": "keyword"}, "cat_id": {"type": "integer"},
                "cat_name": {"type": "keyword"}, "cat_tier": {"type": "integer"},
                "stamp_item": {"type": "long"}, "stamp_cat": {"type": "long"}}}}


def recreate_index(client, shards=3):
    if client.indices.exists(index=INDEX):
        client.indices.delete(index=INDEX)
    b = index_body(shards)
    client.indices.create(index=INDEX, settings=b["settings"], mappings=b["mappings"])


# Source read used by the verifier and the initial load: expected document and read-set token per item key.
READ_SQL = """
SELECT i.id, i.gen, i.cat_id, c.gen, (i.status = 'PUBLISHED' AND coalesce(c.active, false)) AS inproj,
       i.title, c.name, c.tier
  FROM jitem i LEFT JOIN jcat c ON c.cat_id = i.cat_id
"""
