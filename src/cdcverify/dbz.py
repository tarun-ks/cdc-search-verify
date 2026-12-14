"""A THIRD-PARTY pipeline as the system under test.

    PostgreSQL (publication with row filter + column list)  ->  Debezium PostgreSQL connector (Kafka Connect)
        ->  Kafka (1 broker, 1 partition)  ->  Confluent Elasticsearch Sink connector  ->  Elasticsearch

None of this code touches the data path: it only configures the stock components, injects faults around them
(poison documents, record deletion in the topic, direct writes to the index) and quiesces for the final exact comparison.
The verifiers read PostgreSQL and the Elasticsearch point-in-time view only and know nothing about Kafka/Connect.
"""
from __future__ import annotations

import array
import json
import subprocess
import time
import urllib.error
import urllib.request

from . import common as C

CONNECT = "http://localhost:18083"
TOPIC = "cdc.public.docs"
MARKER_ID = 8_000_000_000          # dedicated row used to detect quiescence (an ordinary projected row)
SRC, SINK = "dbz-src", "es-sink"
KAFKA_CT = "cdcproj-kafka"
DBZ_INDEX_VERSION_TYPE = "short"   # mapping type of `version`: makes version 1,000,000 a poison document


CANARY_F_BASE = 9_000_000_000     # frontier canary rows (ordinary projected rows, one per Kafka partition)


def murmur2(data: bytes) -> int:
    """Kafka's default-partitioner hash (org.apache.kafka.common.utils.Utils.murmur2), returned as an unsigned 32-bit int."""
    m, r = 0x5BD1E995, 24
    n = len(data)
    h = (0x9747B28C ^ n) & 0xFFFFFFFF
    for i in range(n // 4):
        j = i * 4
        k = data[j] | data[j + 1] << 8 | data[j + 2] << 16 | data[j + 3] << 24
        k = (k * m) & 0xFFFFFFFF; k ^= k >> r; k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF; h ^= k
    b = n & ~3
    rem = n % 4
    if rem == 3: h ^= data[b + 2] << 16
    if rem >= 2: h ^= data[b + 1] << 8
    if rem >= 1:
        h ^= data[b]; h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13; h = (h * m) & 0xFFFFFFFF; h ^= h >> 15
    return h


def key_partition(row_id: int, partitions: int) -> int:
    """Partition of the Debezium record for docs.id = row_id (JSON key without schema: {"id":N})."""
    return (murmur2(json.dumps({"id": row_id}, separators=(",", ":")).encode()) & 0x7FFFFFFF) % partitions


def canary_ids(partitions: int):
    """One canary row id per partition (smallest ids >= CANARY_F_BASE hashing to each partition)."""
    out, i = {}, CANARY_F_BASE
    while len(out) < partitions:
        out.setdefault(key_partition(i, partitions), i); i += 1
    return [out[p] for p in range(partitions)]


def _req(method, path, body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(CONNECT + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as f:
            txt = f.read().decode()
            return f.status, (json.loads(txt) if txt else None)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:500]


def source_config():
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "plugin.name": "pgoutput", "database.hostname": "pg", "database.port": "5432",
        "database.user": "drill", "database.password": "drill", "database.dbname": "drill",
        "topic.prefix": "cdc", "table.include.list": "public.docs",
        "slot.name": "dbz_slot", "publication.name": "dbz_pub", "publication.autocreate.mode": "disabled",
        "snapshot.mode": "no_data", "tombstones.on.delete": "true",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter", "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter", "value.converter.schemas.enable": "false",
        "transforms": "unwrap", "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "transforms.unwrap.drop.tombstones": "false", "transforms.unwrap.delete.handling.mode": "drop",
        "heartbeat.interval.ms": "5000",
    }


def sink_config(extra=None):
    c = {
        "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
        "tasks.max": "1", "topics": TOPIC, "connection.url": "http://es:9200",
        "key.ignore": "false", "schema.ignore": "true", "write.method": "UPSERT",
        "behavior.on.null.values": "delete", "behavior.on.malformed.documents": "ignore",
        "external.resource.usage": "INDEX", "topic.to.external.resource.mapping": f"{TOPIC}:{C.INDEX}",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter", "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter", "value.converter.schemas.enable": "false",
        "transforms": "key", "transforms.key.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
        "transforms.key.field": "id",
    }
    c.update(extra or {})
    return c


def kafka_exec(args, stdin=None, timeout=60):
    p = subprocess.run(["docker", "exec", "-i", KAFKA_CT] + args, input=stdin, capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout, p.stderr


class DbzPipeline:
    """Adapter exposing the subset of the Pipeline interface that the harness uses."""

    def __init__(self, sink_extra=None, partitions=1):
        self.sink_extra = sink_extra or {}
        self.partitions = partitions
        self.canaries = canary_ids(partitions)
        self.partition_check = None
        self.hold_log, self.fault_log, self.errors, self.stalls = [], [], [], []
        self.stats = dict(read_txns=0, read_events=0, applied_events=0, bulk_calls=0, bulk_items_failed=0)
        self.lag_t, self.lag_s = array.array("d"), array.array("d")
        self.client = C.es()

    # ---- setup / teardown ----------------------------------------------------------------------------------
    @staticmethod
    def prepare_source(conn, partitions=1):
        """Row-filtered publication (PostgreSQL does the filtering; a column list is NOT used because it must cover the replica
        identity, and FULL is required for UPDATE/DELETE under a row filter on a non-key column). Columns the projection does
        not declare (gen, updated_at) reach the index and are kept in _source but not indexed (mapping dynamic:false)."""
        conn.execute("ALTER TABLE docs REPLICA IDENTITY FULL")
        conn.execute("DROP PUBLICATION IF EXISTS dbz_pub")
        conn.execute("CREATE PUBLICATION dbz_pub FOR TABLE docs WHERE (status = 'PUBLISHED')")
        conn.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,'marker-0','marker','PUBLISHED',1) "
                     "ON CONFLICT (id) DO NOTHING", (MARKER_ID,))
        for cid in canary_ids(partitions):
            conn.execute("INSERT INTO docs (id,title,body,status,version) VALUES (%s,'canary-0','canary','PUBLISHED',1) "
                         "ON CONFLICT (id) DO NOTHING", (cid,))

    @staticmethod
    def dbz_index(client, shards, refresh):
        if client.indices.exists(index=C.INDEX):
            client.indices.delete(index=C.INDEX)
        b = C.index_body(shards, 0, refresh)
        b["mappings"]["properties"]["version"] = {"type": DBZ_INDEX_VERSION_TYPE}
        b["mappings"]["dynamic"] = False
        client.indices.create(index=C.INDEX, settings=b["settings"], mappings=b["mappings"])

    def reset(self):
        _req("PUT", f"/connectors/{SRC}/stop")      # Connect keeps source offsets across deletion; clear them
        time.sleep(2)
        _req("DELETE", f"/connectors/{SRC}/offsets")
        for n in (SINK, SRC):
            _req("DELETE", f"/connectors/{n}")
        conn = C.pg()
        conn.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='dbz_slot' AND NOT active")
        conn.close()
        kafka_exec(["/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--delete", "--topic", TOPIC])
        kafka_exec(["/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092", "--delete",
                    "--group", f"connect-{SINK}"])

    def start(self):
        c, body = _req("PUT", f"/connectors/{SRC}/config", source_config())
        if c >= 300: raise RuntimeError(f"source connector: {c} {body}")
        self._await_running(SRC)
        kafka_exec(["/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--create", "--if-not-exists",
                    "--topic", TOPIC, "--partitions", str(self.partitions), "--replication-factor", "1"])
        extra = dict(self.sink_extra)
        if self.partitions > 1:
            extra["tasks.max"] = str(self.partitions)
        c, body = _req("PUT", f"/connectors/{SINK}/config", sink_config(extra))
        if c >= 300: raise RuntimeError(f"sink connector: {c} {body}")
        self._await_running(SINK)

    def _await_running(self, name, timeout=90):
        t0 = time.time()
        while time.time() - t0 < timeout:
            c, st = _req("GET", f"/connectors/{name}/status")
            if c == 200 and st["connector"]["state"] == "RUNNING" and st["tasks"] and all(t["state"] == "RUNNING" for t in st["tasks"]):
                return
            if c == 200 and any(t["state"] == "FAILED" for t in st["tasks"]):
                raise RuntimeError(f"{name} task failed: {json.dumps(st)[:600]}")
            time.sleep(1)
        raise TimeoutError(f"connector {name} not RUNNING in {timeout}s")

    def status(self):
        return {n: _req("GET", f"/connectors/{n}/status")[1] for n in (SRC, SINK)}

    def stop(self):
        try:
            st = self.status()
            self.errors.extend(f"{n}: task {t['id']} {t['state']} {t.get('trace', '')[:200]}"
                               for n, s in st.items() if isinstance(s, dict) for t in s.get("tasks", []) if t["state"] != "RUNNING")
        except Exception:
            pass

    # ---- quiescence -----------------------------------------------------------------------------------------
    def wait_marker(self, nonce, timeout=60.0):
        """Update the marker row and wait until the new value is SEARCHABLE. With one topic partition and one sink task
        the sink applies events in commit order, so the marker being searchable implies earlier events are applied
        (ordering assumption of this single-partition setup, stated in the README)."""
        c = C.pg()
        c.execute("UPDATE docs SET title=%s WHERE id=%s", (nonce, MARKER_ID)); c.close()
        t0 = time.time()
        while time.time() - t0 < timeout:
            try:
                self.client.indices.refresh(index=C.INDEX)
                h = self.client.search(index=C.INDEX, size=1, query={"ids": {"values": [str(MARKER_ID)]}},
                                       source_includes=["title"])["hits"]["hits"]
                if h and h[0]["_source"].get("title") == nonce:
                    return time.time()
            except Exception as e:
                self.errors.append(f"marker poll: {type(e).__name__}: {e}"[:200])
            time.sleep(0.2)
        return None

    def drain(self, timeout=300.0, quiet_txns=0):
        ok = self.wait_marker(f"drain-{time.time()}", timeout) is not None
        time.sleep(1.5)                                   # let a last in-flight sink batch finish
        ok = ok and self.wait_marker(f"drain2-{time.time()}", timeout) is not None
        return ok

    # ---- faults ---------------------------------------------------------------------------------------------
    def inject_topic_loss(self, pause_s=2.0):
        """Pause the sink, delete every record currently in the topic's log (up to the end offset), resume. The deleted
        records were produced by Debezium and never consumed: events lost AFTER capture and BEFORE the sink's apply."""
        t0 = time.time()
        _req("PUT", f"/connectors/{SINK}/pause"); time.sleep(pause_s)
        rc, out, err = kafka_exec(["/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092", "--topic", TOPIC, "--time", "-1"])
        end = int(out.strip().splitlines()[-1].split(":")[-1])
        spec = json.dumps({"partitions": [{"topic": TOPIC, "partition": 0, "offset": end}], "version": 1})
        rc2, out2, err2 = kafka_exec(["sh", "-c", "cat > /tmp/del.json && /kafka/bin/kafka-delete-records.sh "
                                      "--bootstrap-server kafka:9092 --offset-json-file /tmp/del.json"], stdin=spec)
        _req("PUT", f"/connectors/{SINK}/resume")
        rec = {"t": t0, "type": "topic_loss", "end_offset": end, "ok": rc2 == 0, "out": (out2 + err2)[-300:]}
        self.fault_log_events = getattr(self, "fault_log_events", []) + [rec]
        return rec


    # ---- frontier by per-partition canaries, sink stall -------------------------------------------------
    def end_offsets(self):
        rc, out, err = kafka_exec(["/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092", "--topic", TOPIC, "--time", "-1"])
        return {int(l.split(":")[1]): int(l.split(":")[2]) for l in out.strip().splitlines() if l.count(":") == 2}

    def validate_partitions(self):
        """Check that the computed partition of each canary key matches the growth of that partition's end offset."""
        res = []
        c = C.pg()
        for p, cid in enumerate(self.canaries):
            before = self.end_offsets()
            c.execute("UPDATE docs SET title=%s, version=version+1 WHERE id=%s", (f"canary-v-{time.time()}", cid))
            time.sleep(1.5)
            after = self.end_offsets()
            grew = [q for q in after if after[q] > before.get(q, 0)]
            res.append({"canary": cid, "expected_partition": p, "grew": grew, "ok": grew == [p]})
        c.close()
        self.partition_check = res
        return res

    def frontier_wait(self, timeout=60.0):
        """Commit an update to every per-partition canary row (all after the caller's S1), then wait until all new values
        are SEARCHABLE. Returns {"ok": bool, "wait_s": float}."""
        nonce = f"fr-{time.time()}"
        t0 = time.time()
        c = C.pg()
        with c.transaction():
            for cid in self.canaries:
                c.execute("UPDATE docs SET title=%s, version=version+1 WHERE id=%s", (nonce, cid))
        c.close()
        while time.time() - t0 < timeout:
            try:
                self.client.indices.refresh(index=C.INDEX)
                h = self.client.search(index=C.INDEX, size=len(self.canaries) + 2, query={"ids": {"values": [str(i) for i in self.canaries]}},
                                       source_includes=["title"])["hits"]["hits"]
                if len(h) == len(self.canaries) and all(x["_source"].get("title") == nonce for x in h):
                    return {"ok": True, "wait_s": time.time() - t0}
            except Exception as e:
                self.errors.append(f"frontier poll: {type(e).__name__}: {e}"[:200])
            time.sleep(0.2)
        return {"ok": False, "wait_s": time.time() - t0}

    def stall_sink(self, dur_s):
        """Pause the sink connector for dur_s seconds (stall-and-resume of the apply stage; records accumulate in Kafka)."""
        t0 = time.time()
        _req("PUT", f"/connectors/{SINK}/pause"); time.sleep(dur_s)
        _req("PUT", f"/connectors/{SINK}/resume")
        self.stalls.append((t0, time.time()))
