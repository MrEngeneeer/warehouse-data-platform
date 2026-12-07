"""Перенос данных склада из PostgreSQL через stg в ClickHouse. См. README.md."""
import argparse
import json
import re
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import os
import sys
from getpass import getpass
from uuid import uuid4

TABLES = ("categories", "products", "suppliers", "warehouses",
          "documents", "document_lines", "stock_movements")
CHUNK = 10000
FACT_FIELDS = ("movement_id occurred_at doc_no movement_type product_key product_version "
               "supplier_key from_warehouse_key to_warehouse_key quantity unit_price load_version").split()


def prepare(pg, mode, run_id):
    # Транзакция staging заканчивается до сетевых вызовов ClickHouse.
    with pg.transaction(), pg.cursor() as cur:
        cur.execute("LOCK TABLE stg.batch IN SHARE ROW EXCLUSIVE MODE")
        cur.execute("""SELECT batch_id, batch_no, upper_ts, mode FROM stg.batch
                       WHERE status <> 'success' ORDER BY batch_no LIMIT 1""")
        pending = cur.fetchone()
        if pending:
            if pending[3] != mode:
                raise ValueError("Сначала повторите load.py " + pending[3])
            cur.execute("UPDATE stg.etl_run SET batch_id=%s WHERE run_id=%s", (pending[0], run_id))
            return pending[:3]
        cur.execute("SELECT source_table, next_from FROM stg.watermark")
        marks = dict(cur.fetchall())
        if mode == "initial" and marks:
            raise ValueError("Первичная загрузка уже завершена. Используйте incremental.")
        if mode == "incremental" and not set(TABLES).issubset(marks):
            raise ValueError("Отсутствует контрольная точка. Сначала выполните initial.")
        # Имена таблиц берутся только из константы TABLES.
        cur.execute("LOCK TABLE " + ", ".join("public." + t for t in TABLES) + " IN SHARE MODE")
        cur.execute("""INSERT INTO stg.batch(batch_id,mode,status,upper_ts)
                       VALUES (%s,%s,'staged',clock_timestamp())
                       RETURNING batch_id,batch_no,upper_ts""", (uuid4(), mode))
        batch = cur.fetchone()
        for table in TABLES:
            where = "s.modified_at < %s"
            params = [batch[0], table, batch[2]]
            if mode == "incremental":
                where += " AND s.modified_at >= %s"
                params.append(marks[table])
            cur.execute(f"""INSERT INTO stg.raw_row
                        (batch_id,source_table,source_id,source_modified_at,payload)
                        SELECT %s,%s,s.id,s.modified_at,to_jsonb(s) FROM public.{table} s
                        WHERE {where}""", params)
        cur.execute("""INSERT INTO stg.current_row AS c
                       SELECT source_table,source_id,source_modified_at,payload
                       FROM stg.raw_row WHERE batch_id=%s
                       ON CONFLICT(source_table,source_id) DO UPDATE SET
                       source_modified_at=excluded.source_modified_at,payload=excluded.payload
                       WHERE (c.source_modified_at,c.payload) IS DISTINCT FROM
                             (excluded.source_modified_at,excluded.payload)""", (batch[0],))
        cur.execute("UPDATE stg.etl_run SET batch_id=%s WHERE run_id=%s", (batch[0], run_id))
        return batch


def insert(ch, table, fields, rows):
    for offset in range(0, len(rows), CHUNK):
        ch.insert("dwh." + table, rows[offset:offset+CHUNK], column_names=fields)


def reject(cur, bid, entity, key, reasons, payload):
    cur.execute("""INSERT INTO stg.quarantine(batch_id,entity,source_id,reasons,payload)
                   VALUES (%s,%s,%s,%s,%s::jsonb)
                   ON CONFLICT(batch_id,entity,source_id) DO UPDATE
                   SET reasons=excluded.reasons,payload=excluded.payload,resolved_at=NULL""",
                (bid, entity, key, sorted(set(reasons)),
                 payload if isinstance(payload, str) else json.dumps(payload, default=str)))


def resolve(cur, entity, keys):
    if keys:
        cur.execute("""UPDATE stg.quarantine SET resolved_at=clock_timestamp()
                       WHERE entity=%s AND resolved_at IS NULL AND source_id=ANY(%s)""",
                    (entity, list(keys)))


def integer(value):
    text = str(value)
    if not re.fullmatch(r"[1-9][0-9]{0,18}", text):
        return None
    return int(text)


def clean(value):
    return value.strip() if isinstance(value, str) else ""


def dimensions(cur, ch, bid, version, initial):
    cur.execute("""SELECT source_table,source_id,payload FROM stg.current_row
                   WHERE source_table IN ('categories','products','suppliers','warehouses')
                   ORDER BY source_table,source_id""")
    catalog = {t: {} for t in TABLES[:4]}
    for table, key, payload in cur:
        catalog[table][key] = payload
    cur.execute("""SELECT source_table,source_id FROM stg.raw_row WHERE batch_id=%s
                   AND source_table IN ('categories','products','suppliers','warehouses')""",(bid,))
    changed = set(cur.fetchall())
    prev = ch.query(f"""SELECT product_key,max(valid_from_batch),
        argMax(tuple(sku,product_name,category_code,category_name),valid_from_batch)
        FROM dwh.dim_product WHERE valid_from_batch < {int(version)} GROUP BY product_key""").result_rows
    versions = {key: ver for key, ver, _ in prev}
    old = {key: tuple(attrs) for key, _, attrs in prev}
    cur.execute("SELECT entity,source_id FROM stg.quarantine WHERE resolved_at IS NULL AND entity<>'movement'")
    reopened = defaultdict(set)
    for entity,key in cur:
        reopened[entity].add(key)
    loaded_dimensions = 0
    valid = {}
    for table, entity in (("categories","category"), ("warehouses","warehouse"),
                          ("suppliers","supplier"), ("products","product")):
        rows, ok = [], set()
        codes = Counter(clean(p.get("sku" if table=="products" else "code")) for p in catalog[table].values())
        for key,p in catalog[table].items():
            code = clean(p.get("sku" if table=="products" else "code"))
            name = clean(p.get("name"))
            reasons = []
            if not code or not name:
                reasons.append("MISSING_REQUIRED")
            if code and codes[code] > 1:
                reasons.append("DUPLICATE_KEY")
            cat = integer(p.get("category_id"))
            if table=="products" and cat not in valid["categories"]:
                reasons.append("BROKEN_REFERENCE")
            if reasons:
                reject(cur,bid,entity,key,reasons,p)
                continue
            ok.add(key)
            if table=="products":
                attrs = (code,name,clean(catalog["categories"][cat]["code"]),
                         clean(catalog["categories"][cat]["name"]))
                if attrs != old.get(key):
                    versions[key] = version
                    rows.append((key,version,*attrs))
            elif table!="categories":
                # Include previously rejected keys even when only a conflicting sibling changed.
                if (table,key) in changed or key in reopened.get(entity, ()):
                    rows.append((key,code,name,version))
        if table != "categories":
            loaded_dimensions += len(rows)
        if table=="products":
            insert(ch,"dim_product",["product_key","valid_from_batch","sku","product_name",
                                      "category_code","category_name"],rows)
        elif table!="categories":
            if initial:
                rows.append((0,"N/A","Не применяется",0))
            insert(ch,"dim_"+entity,[entity+"_key","code","name","load_version"],rows)
        resolve(cur,entity,ok & reopened.get(entity,set()))
        valid[table] = ok
    return versions, valid, loaded_dimensions


def assess(mid, m, line, doc, duplicate, valid, upper):
    reasons = []
    if not line or not doc:
        reasons.append("BROKEN_REFERENCE")
    number = clean(doc.get("doc_no"))
    kind = clean(doc.get("doc_type")).lower()
    product = integer(line.get("product_id"))
    qty = integer(line.get("quantity"))
    if not number or not kind or any(v is None for v in
            (m.get("line_id"),m.get("occurred_at"),line.get("quantity"),line.get("product_id"))):
        reasons.append("MISSING_REQUIRED")
    if product not in valid["products"]:
        reasons.append("BROKEN_REFERENCE")
    if qty is None or qty > 4294967295:
        reasons.append("INVALID_QUANTITY")
    if duplicate:
        reasons.append("DUPLICATE_KEY")
    roles = []
    for field,table in (("supplier_id","suppliers"),("from_warehouse_id","warehouses"),
                        ("to_warehouse_id","warehouses")):
        raw = doc.get(field)
        value = integer(raw) if raw is not None else 0
        if raw is not None and value not in valid[table]:
            reasons.append("BROKEN_REFERENCE")
        roles.append(value)
    supplier,src,dst = roles
    route = {"receipt": bool(supplier and not src and dst),
             "shipment": bool(not supplier and src and not dst),
             "transfer": bool(not supplier and src and dst and src!=dst)}
    if not route.get(kind):
        reasons.append("INVALID_ROUTE")
    price = None
    try:
        if line.get("unit_price") is not None:
            price = Decimal(str(line["unit_price"]))
            if not price.is_finite() or not 0<=price<10**12 or price!=price.quantize(Decimal(".01")):
                raise ValueError
        elif kind!="transfer":
            raise ValueError
    except (ValueError, InvalidOperation):
        reasons.append("INVALID_PRICE")
    at = None
    try:
        raw_time = str(m.get("occurred_at")).replace("Z","+00:00")
        raw_time = re.sub(r"\.(\d{1,6})(?=[+-]|$)", lambda x: "." + x[1].ljust(6,"0"), raw_time)
        at = datetime.fromisoformat(raw_time)
        if at.tzinfo is None:
            raise ValueError
        at = at.astimezone(timezone.utc)
        if not 1970<=at.year or at.date()>date(2149,6,6) or at>upper:
            raise ValueError
        date.fromisoformat(str(doc.get("document_date")))
    except (ValueError,OverflowError):
        reasons.append("INVALID_DATE")
    return reasons,(mid,at,number,kind,product,supplier,src,dst,qty,price)


class Stock:
    """Хронология принятых проводок по паре (склад, товар)."""
    def __init__(self):
        self.history = defaultdict(list)
        self.balance = Counter()
        self.events = {}

    @staticmethod
    def legs(mid,event):
        at,product,src,dst,qty = event
        return [((w,product),(at,mid),delta) for w,delta in ((src,-qty),(dst,qty)) if w]

    def restore(self,mid,event):
        self.events[mid] = event
        for pair,key,delta in self.legs(mid,event):
            self.history[pair].append((key,delta))
            self.balance[pair] += delta

    def accept(self,mid,event):
        old = self.events.get(mid)
        if old==event:
            return True
        legs = self.legs(mid,event)
        if not old and all(not self.history[p] or self.history[p][-1][0]<k for p,k,d in legs):
            if any(self.balance[p]+d<0 for p,k,d in legs):
                return False
            self.restore(mid,event)
            return True
        changes = defaultdict(dict)
        if old:
            for p,k,d in self.legs(mid,old):
                changes[p][k] = 0
        for p,k,d in legs:
            changes[p][k] = d
        updates = {}
        for p,edits in changes.items():
            entries = dict(self.history[p])
            entries.update(edits)
            timeline = sorted((k,d) for k,d in entries.items() if d)
            balance = 0
            for _,delta in timeline:
                balance += delta
                if balance<0:
                    return False
            updates[p] = timeline,balance
        for p,(timeline,balance) in updates.items():
            self.history[p],self.balance[p] = timeline,balance
        self.events[mid] = event
        return True


def bootstrap(pg,ch):
    # Выполняется один раз, в том числе при обновлении уже заполненного DWH.
    with pg.transaction(), pg.cursor() as cur:
        cur.execute("SELECT to_regclass('stg.quality_stock')")
        if cur.fetchone()[0]:
            return
        cur.execute("""CREATE TABLE stg.quality_stock(
            movement_id bigint PRIMARY KEY, occurred_at timestamptz NOT NULL,
            product bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL, qty bigint NOT NULL)""")
        with ch.query_row_block_stream("""SELECT movement_id,occurred_at,product_key,
                  from_warehouse_key,to_warehouse_key,quantity FROM dwh.v_movement""") as blocks:
            with cur.copy("COPY stg.quality_stock FROM STDIN") as out:
                for block in blocks:
                    for row in block:
                        mid,at,*rest = row
                        out.write_row((mid,at.replace(tzinfo=at.tzinfo or timezone.utc),*rest))


AFFECTED = """
    WITH changed AS (SELECT source_table, source_id FROM stg.raw_row WHERE batch_id=%s),
    lines AS (
        SELECT source_id FROM changed WHERE source_table='document_lines'
        UNION
        SELECT l.source_id FROM stg.current_row l JOIN changed d
          ON d.source_table='documents' AND d.source_id::text=l.payload->>'document_id'
        WHERE l.source_table='document_lines'
    )
    SELECT source_id FROM changed WHERE source_table='stock_movements'
    UNION SELECT m.source_id FROM stg.current_row m JOIN lines l ON l.source_id::text=m.payload->>'line_id'
          WHERE m.source_table='stock_movements'
    UNION SELECT source_id FROM stg.quarantine WHERE entity='movement' AND resolved_at IS NULL
    UNION SELECT m.source_id FROM stg.current_row m JOIN dq_dup dup
          ON dup.line_id::text=m.payload->>'line_id' WHERE m.source_table='stock_movements'
"""
FACT_QUERY = """
    WITH affected AS ({affected})
    SELECT m.source_id,m.payload::text,l.payload::text,d.payload::text,b.product_key,b.product_version,
           EXISTS(SELECT 1 FROM dq_dup x WHERE x.line_id=l.source_id)
    FROM affected a JOIN stg.current_row m ON m.source_table='stock_movements' AND m.source_id=a.source_id
    LEFT JOIN dq_lines l ON m.payload->>'line_id'=l.source_id::text
    LEFT JOIN stg.current_row d ON d.source_table='documents' AND d.source_id::text=l.payload->>'document_id'
    LEFT JOIN stg.fact_product_binding b ON b.movement_id=m.source_id
    ORDER BY CASE WHEN pg_input_is_valid(m.payload->>'occurred_at','timestamptz')
                  THEN (m.payload->>'occurred_at')::timestamptz END,m.source_id
"""


def publish(pg, ch, batch, mode, run_id):
    batch_id, version, upper = batch
    bootstrap(pg,ch)
    with pg.transaction(), pg.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        cur.execute("SELECT count(*) FROM stg.raw_row WHERE batch_id=%s", (batch_id,))
        read = cur.fetchone()[0]
        total = 0
        loaded_dimensions = 0
        if read or mode == "initial":
            versions, valid, loaded_dimensions = dimensions(cur, ch, batch_id, version, mode == "initial")
            stock = Stock()
            with pg.cursor(name="previous_stock") as history:
                history.execute("SELECT movement_id,occurred_at,product,src,dst,qty FROM stg.quality_stock ORDER BY occurred_at,movement_id")
                for mid,*event in history:
                    stock.restore(mid,tuple(event))
            cur.execute("""CREATE TEMP TABLE dq_lines ON COMMIT DROP AS
                           SELECT source_id,payload FROM stg.current_row WHERE source_table='document_lines'""")
            cur.execute("""CREATE TEMP TABLE dq_dup ON COMMIT DROP AS
                    WITH keys AS (
                      SELECT source_id, count(*) OVER (PARTITION BY payload->>'document_id',payload->>'line_no') AS n
                      FROM dq_lines
                    ), repeated AS (
                      SELECT payload->>'line_id' AS lid FROM stg.current_row WHERE source_table='stock_movements'
                      GROUP BY 1 HAVING count(*)>1
                    )
                    SELECT source_id AS line_id FROM keys WHERE n>1 UNION
                    SELECT l.source_id FROM dq_lines l JOIN repeated r ON r.lid=l.source_id::text""")
            cur.execute("CREATE INDEX ON dq_dup(line_id)")
            cur.execute("ANALYZE dq_dup")
            cur.execute("ANALYZE dq_lines")
            affected = AFFECTED if mode == "incremental" else (
                "SELECT source_id FROM stg.raw_row WHERE batch_id=%s AND source_table='stock_movements'")
            with pg.cursor(name="movement_stream") as stream:
                stream.execute(FACT_QUERY.format(affected=affected), (batch_id,))
                while True:
                    page = stream.fetchmany(CHUNK)
                    if not page:
                        break
                    rows, bindings = [], []
                    accepted = []
                    for mid, raw_m, raw_l, raw_d, old_product, bound, duplicate in page:
                        m,l,d = [json.loads(raw or "{}", parse_float=Decimal) for raw in (raw_m,raw_l,raw_d)]
                        reasons, fields = assess(mid,m,l,d,duplicate,valid,upper)
                        _,at,doc,kind,product,supplier,src,dst,qty,price = fields
                        event = (at,product,src,dst,qty)
                        if not reasons and not stock.accept(mid,event):
                            reasons.append("INSUFFICIENT_STOCK")
                        if reasons:
                            original = '{"movement":%s,"line":%s,"document":%s}' % (
                                raw_m, raw_l or "null", raw_d or "null")
                            reject(cur,batch_id,"movement",mid,reasons,original)
                            continue
                        pv = bound if old_product==product else versions[product]
                        rows.append((mid,at,doc,kind,product,pv,supplier,src,dst,qty,price,version))
                        accepted.append((mid,*event))
                        if old_product!=product:
                            bindings.append((mid,product,pv))
                    if accepted:
                        cur.execute("""INSERT INTO stg.quality_stock
                            SELECT * FROM unnest(%s::bigint[],%s::timestamptz[],%s::bigint[],
                                                 %s::bigint[],%s::bigint[],%s::bigint[])
                            ON CONFLICT(movement_id) DO UPDATE SET occurred_at=excluded.occurred_at,
                            product=excluded.product,src=excluded.src,dst=excluded.dst,qty=excluded.qty""",
                            tuple(list(col) for col in zip(*accepted)))
                        resolve(cur,"movement",[r[0] for r in accepted])
                    insert(ch, "fact_movement", FACT_FIELDS, rows)
                    if bindings:
                        cur.execute("""INSERT INTO stg.fact_product_binding
                                     SELECT * FROM unnest(%s::bigint[],%s::bigint[],%s::bigint[])
                                     ON CONFLICT(movement_id) DO UPDATE SET
                                     product_key=excluded.product_key,
                                     product_version=excluded.product_version""",
                                    tuple(list(column) for column in zip(*bindings)))
                    total += len(rows)
            actual = ch.query(f"""SELECT count() FROM dwh.v_movement
                                  WHERE load_version={int(version)}""").result_rows[0][0]
            if actual != total:
                raise ValueError(f"Сверка фактов: ожидалось {total}, получено {actual}.")
        cur.executemany("""INSERT INTO stg.watermark(source_table,next_from) VALUES (%s,%s)
                           ON CONFLICT(source_table) DO UPDATE SET next_from=excluded.next_from""",
                        [(t, upper) for t in TABLES])
        cur.execute("""UPDATE stg.batch SET status='success', finished_at=clock_timestamp(),
                       error_message=NULL WHERE batch_id=%s""", (batch_id,))
        cur.execute("SELECT count(*) FROM stg.quarantine WHERE batch_id=%s", (batch_id,))
        rejected = cur.fetchone()[0]
        cur.execute("""UPDATE stg.etl_run SET status='success', finished_at=clock_timestamp(),
                       rows_read=%s, rows_loaded=%s, rows_rejected=%s WHERE run_id=%s""",
                    (read, total + loaded_dimensions, rejected, run_id))
    return read, total, rejected


def main():
    cli = argparse.ArgumentParser(description="Загрузить складские данные в ClickHouse.")
    cli.add_argument("mode", choices=("initial", "incremental"))
    cli.add_argument("-W", action="store_true", help="Запросить пароль PostgreSQL.")
    args = cli.parse_args()
    import psycopg

    options = {"password": getpass("Пароль PostgreSQL: ")} if args.W else {}
    with psycopg.connect(autocommit=True, connect_timeout=10, **options) as pg:
        with pg.transaction():
            locked = pg.execute("SELECT pg_try_advisory_lock(41902, 8)").fetchone()[0]
            if locked:
                pg.execute("""UPDATE stg.etl_run SET status='interrupted', finished_at=clock_timestamp(),
                           error_message='Предыдущий процесс завершился без подтверждения'
                           WHERE status='running'""")
                run_id = pg.execute("INSERT INTO stg.etl_run(status) VALUES ('running') RETURNING run_id").fetchone()[0]
            else:
                pg.execute("""INSERT INTO stg.etl_run(status,finished_at,error_message)
                              VALUES ('failed',clock_timestamp(),'Уже работает другой процесс ETL')""")
        if not locked:
            raise ValueError("Уже работает другой процесс ETL.")
        batch = None
        try:
            batch = prepare(pg, args.mode, run_id)
            with pg.transaction():
                pg.execute("""UPDATE stg.etl_run SET batch_id=%s, rows_read=(
                              SELECT count(*) FROM stg.raw_row WHERE batch_id=%s) WHERE run_id=%s""",
                           (batch[0],batch[0],run_id))
                pg.execute("UPDATE stg.batch SET status='loading',error_message=NULL WHERE batch_id=%s",
                           (batch[0],))
            print(f"Попытка {run_id}, пакет {batch[0]}, номер {batch[1]}", flush=True)
            import clickhouse_connect
            ch = clickhouse_connect.get_client(
                host=os.getenv("CH_HOST", "127.0.0.1"), port=int(os.getenv("CH_PORT", "8123")),
                username=os.getenv("CLICKHOUSE_USER", "default"),
                password=os.getenv("CLICKHOUSE_PASSWORD", ""))
            try:
                read, facts, rejected = publish(pg, ch, batch, args.mode, run_id)
            finally:
                ch.close()
        except (Exception, KeyboardInterrupt) as exc:
            status = "interrupted" if isinstance(exc, KeyboardInterrupt) else "failed"
            message = str(exc) or "Выполнение прервано пользователем"
            for secret in (options.get("password"), os.getenv("PGPASSWORD"), os.getenv("CLICKHOUSE_PASSWORD")):
                if secret:
                    message = message.replace(secret, "***")
            with pg.transaction():
                pg.execute("""UPDATE stg.etl_run SET status=%s,finished_at=clock_timestamp(),
                              error_message=%s WHERE run_id=%s AND status='running'""",
                           (status, message, run_id))
                if batch:
                    pg.execute("""UPDATE stg.batch SET status='failed',error_message=%s
                                  WHERE batch_id=%s AND status <> 'success'""", (message, batch[0]))
            raise
        print(f"Загрузка завершена. Строк в staging: {read}. Опубликовано движений: {facts}. В карантине: {rejected}.")


if __name__ == "__main__":
    try:
        main()
    except (Exception, KeyboardInterrupt) as error:
        sys.exit(f"Загрузка прервана: {error}")
