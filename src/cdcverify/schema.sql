-- Source schema for the CDC-projection verification study.
-- `gen` is a UNIQUE per-write identity token drawn from a sequence by a BEFORE trigger. It is NOT
-- commit-ordered and is never compared with < or >; the verifier uses it only for equality
-- ("no write to this key happened between two snapshots"). Deletes leave a tombstone whose gen also
-- changes on every delete, so delete+reinsert (ABA) cannot masquerade as "unchanged".
DROP PUBLICATION IF EXISTS cdc_pub;
DROP TABLE IF EXISTS docs CASCADE;
DROP TABLE IF EXISTS tomb CASCADE;
DROP TABLE IF EXISTS ledger CASCADE;
DROP SEQUENCE IF EXISTS write_gen;
CREATE SEQUENCE write_gen CACHE 1;

CREATE TABLE docs (
    id         bigint PRIMARY KEY,
    title      text        NOT NULL,
    body       text        NOT NULL,
    status     text        NOT NULL DEFAULT 'PUBLISHED',
    version    integer     NOT NULL DEFAULT 1,       -- application version (not used as token)
    gen        bigint      NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE tomb (id bigint PRIMARY KEY, gen bigint NOT NULL);
-- The pipeline's own applied-ledger (acks). The proposed verifier does NOT read it.
CREATE TABLE ledger (lsn bigint NOT NULL, id bigint NOT NULL, ok boolean NOT NULL, gen bigint NOT NULL DEFAULT 0);
CREATE INDEX ledger_id_idx ON ledger (id);

CREATE OR REPLACE FUNCTION docs_gen() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.gen := nextval('write_gen'); RETURN NEW; END $$;
CREATE TRIGGER docs_gen_t BEFORE INSERT OR UPDATE ON docs FOR EACH ROW EXECUTE FUNCTION docs_gen();

CREATE OR REPLACE FUNCTION docs_tomb() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO tomb (id, gen) VALUES (OLD.id, nextval('write_gen'))
  ON CONFLICT (id) DO UPDATE SET gen = EXCLUDED.gen;
  RETURN NULL;
END $$;
CREATE TRIGGER docs_tomb_t AFTER DELETE ON docs FOR EACH ROW EXECUTE FUNCTION docs_tomb();

CREATE PUBLICATION cdc_pub FOR TABLE docs;
