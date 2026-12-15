"""Primary-key change: the token contract needs a tombstone for the old id.

Runs against the local PostgreSQL of the experiment stack in a throwaway schema; skipped if it is not reachable.
It does not touch the experiment tables."""
import sys
from pathlib import Path
import pytest
ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src")]
from cdcverify import common as C

SQL = """
CREATE SCHEMA pkcheck;
SET search_path = pkcheck;
CREATE SEQUENCE write_gen;
CREATE TABLE docs (id bigint PRIMARY KEY, title text NOT NULL, gen bigint NOT NULL DEFAULT 0);
CREATE TABLE tomb (id bigint PRIMARY KEY, gen bigint NOT NULL);
CREATE FUNCTION docs_gen() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.gen := nextval('pkcheck.write_gen'); RETURN NEW; END $$;
CREATE TRIGGER docs_gen_t BEFORE INSERT OR UPDATE ON docs FOR EACH ROW EXECUTE FUNCTION docs_gen();
CREATE FUNCTION docs_tomb() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO pkcheck.tomb (id, gen) VALUES (OLD.id, nextval('pkcheck.write_gen'))
  ON CONFLICT (id) DO UPDATE SET gen = EXCLUDED.gen;
  RETURN NULL;
END $$;
CREATE TRIGGER docs_tomb_t AFTER DELETE ON docs FOR EACH ROW EXECUTE FUNCTION docs_tomb();
"""

FIX = """
CREATE FUNCTION docs_pk() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.id <> OLD.id THEN
    INSERT INTO pkcheck.tomb (id, gen) VALUES (OLD.id, nextval('pkcheck.write_gen'))
    ON CONFLICT (id) DO UPDATE SET gen = EXCLUDED.gen;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER docs_pk_t BEFORE UPDATE OF id ON docs FOR EACH ROW EXECUTE FUNCTION docs_pk();
"""


def token(cur, k):
    r = cur.execute("SELECT gen FROM pkcheck.docs WHERE id=%s", (k,)).fetchone()
    t = cur.execute("SELECT gen FROM pkcheck.tomb WHERE id=%s", (k,)).fetchone()
    return (r[0] if r else None, t[0] if t else None)


def run(with_fix):
    c = C.pg()
    try:
        c.execute("DROP SCHEMA IF EXISTS pkcheck CASCADE")
        c.execute(SQL)
        if with_fix:
            c.execute(FIX)
        c.execute("INSERT INTO pkcheck.docs (id, title) VALUES (1, 'a')")
        c.execute("DELETE FROM pkcheck.docs WHERE id = 1")          # key 1 now has a historical tombstone
        s1 = token(c, 1)                                           # (absent, t): token at snapshot S1
        c.execute("INSERT INTO pkcheck.docs (id, title) VALUES (1, 'b')")  # key 1 exists when the PIT is taken
        c.execute("UPDATE pkcheck.docs SET id = 2 WHERE id = 1")   # primary-key change before S2
        return s1, token(c, 1), token(c, 2)                        # token of key 1 at S2
    finally:
        try:
            c.execute("DROP SCHEMA IF EXISTS pkcheck CASCADE")
        finally:
            c.close()


def _skip_if_no_pg():
    try:
        C.pg().close()
    except Exception:
        pytest.skip("local PostgreSQL not reachable")


def test_pk_update_without_remedy_hides_a_key_that_existed():
    _skip_if_no_pg()
    s1, s2_old, s2_new = run(False)
    # same token at S1 and S2 although key 1 existed in between: the bracket would call it unchanged
    assert s1 == s2_old


def test_pk_update_with_remedy_changes_the_old_key_token():
    _skip_if_no_pg()
    s1, s2_old, s2_new = run(True)
    assert s1 != s2_old and s2_old[0] is None and s2_new[0] is not None
