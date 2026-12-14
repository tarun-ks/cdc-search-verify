"""Shared plumbing: connections, projection, digest, index mapping, seeding, initial bulk load."""
from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path

import psycopg
from elasticsearch import Elasticsearch, helpers

ROOT = Path(__file__).resolve().parents[2]
PG_DSN = os.environ.get("CDC_PG_DSN", "host=localhost port=15432 dbname=drill user=drill password=drill")
ES_URL = os.environ.get("CDC_ES_URL", "http://localhost:19200")
INDEX = os.environ.get("CDC_INDEX", "docs_v1")
SHARDS = int(os.environ.get("CDC_SHARDS", "3"))
SLOT = "cdc_slot"
PUB = "cdc_pub"

PROJECTION_PREDICATE = "status = 'PUBLISHED'"
FIELDS = ("id", "title", "body", "status", "version")
# Length-prefixed so that field boundaries are unambiguous. md5 collision probability is negligible for
# accidental divergence, but this is NOT mathematically exact equality (see README, "What it checks").
DIGEST_SQL = "md5(" + " || ".join(f"length({f}::text)::text || ':' || {f}::text" for f in FIELDS) + ")"


def doc_digest(id_, title, body, status, version) -> str:
    s = "".join(f"{len(str(x))}:{x}" for x in (id_, title, body, status, version))
    return hashlib.md5(s.encode("utf-8")).hexdigest()


BK = 4096          # number of hash buckets for the bucketed bracket (bucket = id % BK)
MASK20 = (1 << 20) - 1


def fp_fields(id_, title, body, status, version) -> dict:
    """Fingerprint fields carried in the projected document so that Elasticsearch can aggregate content digests server-side:
    h0,h1,h2 = three 20-bit chunks of the first 60 bits of the content digest (sums stay exact in a double), bk = bucket."""
    h = int(doc_digest(id_, title, body, status, version)[:15], 16)
    return {"h0": (h >> 40) & MASK20, "h1": (h >> 20) & MASK20, "h2": h & MASK20, "bk": int(id_) % BK}


def pg(autocommit: bool = True) -> psycopg.Connection:
    return psycopg.connect(PG_DSN, autocommit=autocommit)


def es(pool: int = 32) -> Elasticsearch:
    # retries off: client-side retries would hide the failures we study
    return Elasticsearch(ES_URL, request_timeout=180, retry_on_timeout=False, max_retries=0,
                         connections_per_node=pool)


def index_body(shards: int = SHARDS, replicas: int = 0, refresh: str = "1s", fp: bool = False) -> dict:
    body = {
        "settings": {"number_of_shards": shards, "number_of_replicas": replicas,
                     "refresh_interval": refresh},
        "mappings": {"dynamic": "strict", "properties": {
            "id": {"type": "long"},
            "title": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
            "body": {"type": "text"},
            "status": {"type": "keyword"},
            "version": {"type": "integer"},
        }},
    }
    if fp:
        body["mappings"]["properties"].update({"h0": {"type": "long"}, "h1": {"type": "long"}, "h2": {"type": "long"},
                                               "bk": {"type": "integer"}})
    return body


def recreate_index(client, name=INDEX, shards=SHARDS, replicas=0, refresh="1s", fp=False):
    if client.indices.exists(index=name):
        client.indices.delete(index=name)
    b = index_body(shards, replicas, refresh, fp)
    client.indices.create(index=name, settings=b["settings"], mappings=b["mappings"])


def apply_schema(conn):
    conn.execute((Path(__file__).parent / "schema.sql").read_text())


def seed_pg(conn, n: int, body_bytes: int, seed: int = 1, draft_pct: int = 10):
    """Deterministic seed. Bodies are ASCII (avoids md5/unicode-normalisation ambiguity)."""
    conn.execute("TRUNCATE docs, tomb, ledger")
    conn.execute(
        f"""
        INSERT INTO docs (id, title, body, status, version)
        SELECT g,
               'title-' || g || '-' || substr(md5(g::text || '{seed}'), 1, 8),
               substr(repeat(md5(g::text || '{seed}b'), ({body_bytes} / 32) + 1), 1, {body_bytes}),
               CASE WHEN (hashtext(g::text || '{seed}') & 2147483647) % 100 < {draft_pct}
                    THEN 'DRAFT' ELSE 'PUBLISHED' END,
               1
          FROM generate_series(1, {n}) g
        """
    )
    conn.execute("ANALYZE docs")


def bulk_load(client, conn, index=INDEX, chunk=5000, ext_version=1, fp=False):
    """Initial index build from a quiescent source (NOT the object of verification)."""
    t0 = time.perf_counter()
    n = 0

    def gen():
        nonlocal n
        with conn.cursor(name="bulkload") as cur:
            cur.itersize = chunk
            cur.execute(f"SELECT id, title, body, status, version FROM docs WHERE {PROJECTION_PREDICATE} ORDER BY id")
            for r in cur:
                n += 1
                yield {"_op_type": "index", "_index": index, "_id": r[0], "version": ext_version,
                       "version_type": "external_gte",
                       "_source": {"id": r[0], "title": r[1], "body": r[2], "status": r[3], "version": r[4],
                                   **(fp_fields(*r) if fp else {})}}

    ok, errs = 0, []
    for success, item in helpers.streaming_bulk(client, gen(), chunk_size=chunk, raise_on_error=False,
                                                max_retries=0, request_timeout=180):
        if success: ok += 1
        else: errs.append(item)
    client.indices.refresh(index=index)
    return {"loaded": ok, "errors": len(errs), "seconds": round(time.perf_counter() - t0, 2)}


def to_lsn_text(v: int) -> str:
    return f"{v >> 32:X}/{v & 0xFFFFFFFF:X}"


def clock_offset(conn) -> float:
    """PG-VM clock minus host clock, seconds (midpoint of a round trip)."""
    t0 = time.time()
    pg_t = float(conn.execute("SELECT extract(epoch from clock_timestamp())").fetchone()[0])
    t1 = time.time()
    return pg_t - (t0 + t1) / 2


def write_json(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, default=str))
    tmp.replace(path)


# ----------------------------------------------------------------------------- stored per-row fingerprints
_NEW_DIGEST = "md5(" + " || ".join(f"length(NEW.{f}::text)::text || ':' || NEW.{f}::text" for f in FIELDS) + ")"
FP_SCHEMA_SQL = f"""
ALTER TABLE docs ADD COLUMN fh0 integer NOT NULL DEFAULT 0, ADD COLUMN fh1 integer NOT NULL DEFAULT 0, ADD COLUMN fh2 integer NOT NULL DEFAULT 0,
                 ADD COLUMN ft0 integer NOT NULL DEFAULT 0, ADD COLUMN ft1 integer NOT NULL DEFAULT 0;
ALTER TABLE tomb ADD COLUMN ft0 integer NOT NULL DEFAULT 0, ADD COLUMN ft1 integer NOT NULL DEFAULT 0;
CREATE OR REPLACE FUNCTION docs_fp() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE h bigint; t bigint;
BEGIN
  t := ('x' || substr(md5(NEW.id::text || ':' || NEW.gen::text || ':d'), 1, 10))::bit(40)::bigint;
  NEW.ft0 := (t >> 20) & {MASK20}; NEW.ft1 := t & {MASK20};
  IF NEW.{PROJECTION_PREDICATE} THEN
    h := ('x' || substr({_NEW_DIGEST}, 1, 15))::bit(60)::bigint;
    NEW.fh0 := (h >> 40) & {MASK20}; NEW.fh1 := (h >> 20) & {MASK20}; NEW.fh2 := h & {MASK20};
  ELSE NEW.fh0 := 0; NEW.fh1 := 0; NEW.fh2 := 0; END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER docs_hash_t BEFORE INSERT OR UPDATE ON docs FOR EACH ROW EXECUTE FUNCTION docs_fp();
CREATE OR REPLACE FUNCTION tomb_fp() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE t bigint;
BEGIN
  t := ('x' || substr(md5(NEW.id::text || ':' || NEW.gen::text || ':t'), 1, 10))::bit(40)::bigint;
  NEW.ft0 := (t >> 20) & {MASK20}; NEW.ft1 := t & {MASK20};
  RETURN NEW;
END $$;
CREATE TRIGGER tomb_hash_t BEFORE INSERT OR UPDATE ON tomb FOR EACH ROW EXECUTE FUNCTION tomb_fp();
"""
# P33: recompute every stored value from the row's fields and count mismatches (must be 0)
FP_CHECK_SQL = f"""
SELECT
 (SELECT count(*) FROM docs WHERE (ft0, ft1) IS DISTINCT FROM
    ((('x' || substr(md5(id::text || ':' || gen::text || ':d'), 1, 10))::bit(40)::bigint >> 20) & {MASK20},
      ('x' || substr(md5(id::text || ':' || gen::text || ':d'), 1, 10))::bit(40)::bigint & {MASK20})
  OR (fh0, fh1, fh2) IS DISTINCT FROM (CASE WHEN {PROJECTION_PREDICATE} THEN
      ((('x' || substr({DIGEST_SQL}, 1, 15))::bit(60)::bigint >> 40) & {MASK20}) ELSE 0 END,
      CASE WHEN {PROJECTION_PREDICATE} THEN ((('x' || substr({DIGEST_SQL}, 1, 15))::bit(60)::bigint >> 20) & {MASK20}) ELSE 0 END,
      CASE WHEN {PROJECTION_PREDICATE} THEN (('x' || substr({DIGEST_SQL}, 1, 15))::bit(60)::bigint & {MASK20}) ELSE 0 END)),
 (SELECT count(*) FROM tomb WHERE (ft0, ft1) IS DISTINCT FROM
    ((('x' || substr(md5(id::text || ':' || gen::text || ':t'), 1, 10))::bit(40)::bigint >> 20) & {MASK20},
      ('x' || substr(md5(id::text || ':' || gen::text || ':t'), 1, 10))::bit(40)::bigint & {MASK20}))
"""


def apply_fp_schema(conn):
    conn.execute(FP_SCHEMA_SQL)
