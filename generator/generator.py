"""Генератор складских операций для схемы sql/01_oltp.sql.

Подключение настраивается через PGHOST, PGPORT, PGDATABASE, PGUSER и PGPASSWORD
или pgpass. Для интерактивного ввода пароля добавьте -W после названия режима.
Примеры: python generator/generator.py initial --movements 500000 --seed 42
         python generator/generator.py incremental --movements 1000 --seed 43
"""
import argparse
import random
import re
import sys
from collections import Counter, deque
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from getpass import getpass
from zlib import crc32


# Категория, наименование товара внутри неё.
CATEGORIES = (
    ("Кабели", "Кабель"), ("Периферия", "Клавиатура"),
    ("Хранение данных", "Накопитель"), ("Аудио", "Гарнитура"),
    ("Освещение", "Светильник"), ("Питание", "Блок питания"),
    ("Инструменты", "Отвёртка"), ("Упаковка", "Коробка"),
    ("Канцелярия", "Блокнот"), ("Сетевое оборудование", "Коммутатор"),
)
WAREHOUSES = ("Центральный склад", "Северный склад", "Южный склад")
BATCH_LINES = 10000

# По одному ряду на позицию. Временная таблица принадлежит текущему соединению.
BATCH_TABLE = """
    CREATE TEMP TABLE generator_batch (
        doc_no text, doc_type text, occurred_at timestamptz, supplier_id bigint,
        from_id bigint, to_id bigint, line_no integer, product_id bigint,
        quantity integer, unit_price numeric(14,2)
    ) ON COMMIT DROP
"""
POST_BATCH = """
    WITH new_docs AS (
        INSERT INTO documents
            (doc_no, doc_type, document_date, supplier_id, from_warehouse_id, to_warehouse_id)
        SELECT doc_no, doc_type, (occurred_at AT TIME ZONE 'UTC')::date,
               supplier_id, from_id, to_id
        FROM generator_batch WHERE line_no = 1 ORDER BY doc_no
        RETURNING id, doc_no
    ), new_lines AS (
        INSERT INTO document_lines (document_id, line_no, product_id, quantity, unit_price)
        SELECT d.id, b.line_no, b.product_id, b.quantity, b.unit_price
        FROM generator_batch b JOIN new_docs d USING (doc_no)
        ORDER BY b.doc_no, b.line_no
        RETURNING id, document_id, line_no
    )
    INSERT INTO stock_movements (line_id, occurred_at)
    SELECT l.id, b.occurred_at
    FROM new_lines l JOIN new_docs d ON d.id = l.document_id
    JOIN generator_batch b ON b.doc_no = d.doc_no AND b.line_no = l.line_no
    ORDER BY b.occurred_at, b.doc_no, b.line_no
"""


def arguments(argv=None):
    parser = argparse.ArgumentParser(description="Генератор данных для БД «Склад».")
    modes = parser.add_subparsers(dest="mode", required=True)
    initial = modes.add_parser("initial", help="Заполнить пустую базу историей.")
    increment = modes.add_parser("incremental", help="Продолжить существующую историю.")
    for sub, volume, seed in ((initial, 500000, 42), (increment, 1000, 43)):
        sub.add_argument("--movements", type=int, default=volume, help="Число новых движений.")
        sub.add_argument("--seed", type=int, default=seed, help="Seed генерации.")
        sub.add_argument("-W", "--password", action="store_true", help="Запросить пароль БД.")
    initial.add_argument("--start-date", type=date.fromisoformat, default=date(2024, 1, 1))
    initial.add_argument("--end-date", type=date.fromisoformat, default=date(2025, 12, 31))
    increment.add_argument("--new-products", type=int, default=5)
    increment.add_argument("--update-products", type=int, default=10)
    args = parser.parse_args(argv)
    if args.movements < 1:
        parser.error("--movements должен быть больше нуля.")
    if args.mode == "initial" and args.start_date > args.end_date:
        parser.error("--start-date должна быть не позже --end-date.")
    if args.mode == "incremental":
        if not 0 <= args.new_products <= args.movements:
            parser.error("--new-products должен быть от 0 до количества новых движений.")
        if args.update_products < 0:
            parser.error("--update-products должен быть неотрицательным.")
    return args


def seed_catalogs(cur):
    cur.executemany("INSERT INTO categories (code, name) VALUES (%s, %s)",
                    [(f"C-{n:02}", name) for n, (name, _) in enumerate(CATEGORIES, 1)])
    cur.executemany("INSERT INTO suppliers (code, name) VALUES (%s, %s)",
                    [(f"S-{n:03}", f"Поставщик {n:03}") for n in range(1, 21)])
    cur.executemany("INSERT INTO warehouses (code, name) VALUES (%s, %s)",
                    [(f"WH-{n:02}", name) for n, name in enumerate(WAREHOUSES, 1)])


def add_products(cur, rng, count):
    if not count:
        return []
    cur.execute("SELECT id, code, name FROM categories ORDER BY code")
    categories = cur.fetchall()
    if not categories:
        raise ValueError("В справочнике отсутствуют категории товаров.")
    cur.execute("SELECT max(substring(sku from '^P-([0-9]+)$')::numeric) FROM products")
    first = int(cur.fetchone()[0] or 0) + 1
    labels = {f"C-{n:02}": label for n, (_, label) in enumerate(CATEGORIES, 1)}
    rows = []
    for number in range(first, first + count):
        category, code, name = rng.choice(categories)
        sku = f"P-{number:06}"
        rows.append((sku, f"{labels.get(code, name)} {number:06}", category))
    cur.executemany("INSERT INTO products (sku, name, category_id) VALUES (%s, %s, %s)", rows)
    return [sku for sku, _, _ in rows]


def rename_products(cur, rng, count, doc_number):
    if not count:
        return []
    cur.execute("SELECT id, sku, name FROM products ORDER BY sku")
    old_products = cur.fetchall()
    if count > len(old_products):
        raise ValueError(f"Запрошено {count} изменений, в базе только {len(old_products)} товаров.")
    changes = []
    for product_id, sku, old in rng.sample(old_products, count):
        base = re.sub(r" \[ред\. \d+\]$", "", old)
        new = f"{base} [ред. {doc_number}]"
        if new == old:  # Например, старая версия получена из внешней системы.
            new = f"{old} (обновлено)"
        cur.execute("UPDATE products SET name = %s WHERE id = %s", (new, product_id))
        changes.append((sku, old, new))
    return changes


def read_catalog(cur):
    cur.execute("SELECT id FROM warehouses ORDER BY code")
    warehouses = [row[0] for row in cur]
    cur.execute("SELECT id FROM suppliers ORDER BY code")
    suppliers = [row[0] for row in cur]
    cur.execute("SELECT sku, id FROM products ORDER BY sku")
    products = dict(cur.fetchall())
    if not warehouses or not suppliers or not products:
        raise ValueError("Для проведения операций нужны склады, поставщики и товары.")
    return warehouses, suppliers, products


def read_stock(cur, warehouses):
    stock = {warehouse: {} for warehouse in warehouses}
    cur.execute("""
        SELECT b.warehouse_id, b.product_id, b.quantity FROM v_stock_balance b
        JOIN warehouses w ON w.id = b.warehouse_id
        JOIN products p ON p.id = b.product_id
        WHERE b.quantity <> 0 ORDER BY w.code, p.sku
    """)
    for warehouse, product, qty in cur:
        if qty < 0:
            raise ValueError(f"Отрицательный остаток в источнике: склад {warehouse}, товар {product}.")
        stock[warehouse][product] = int(qty)
    return stock


def documents(rng, stock, suppliers, products, new_skus, first_doc, count, start, end):
    """Выдать документы по времени проведения, учитывая запас после каждой позиции."""
    warehouses = list(stock)
    product_ids = list(products.values())
    pending = deque(products[sku] for sku in new_skus)
    # Цена зависит от артикула, а не от ID, выданного PostgreSQL.
    base_cents = {pid: 5000 + crc32(sku.encode("utf-8")) % 2000000
                  for sku, pid in products.items()}
    position = 0
    number = first_doc
    while position < count:
        available = [w for w in warehouses if stock[w]]
        kind = "receipt"
        if available and not pending:
            kind = rng.choices(("receipt", "shipment", "transfer"), weights=(42, 43, 15))[0]
            if kind == "transfer" and len(warehouses) < 2:
                kind = "shipment"

        size = min(rng.randint(1, 5), count - position)
        source = destination = supplier = None
        if kind == "receipt":
            destination = rng.choice(warehouses)
            supplier = rng.choice(suppliers)
            if pending:
                items = [pending.popleft() for _ in range(min(size, len(pending)))]
            else:
                items = rng.sample(product_ids, min(size, len(product_ids)))
        else:
            source = rng.choice(available)
            candidates = list(stock[source])
            items = rng.sample(candidates, min(size, len(candidates)))
            if kind == "transfer":
                destination = rng.choice([w for w in warehouses if w != source])

        occurred = start + (end - start) * (position / max(1, count - 1))
        if position and position + len(items) == count:
            occurred = end
        rows = []
        for line_no, product in enumerate(items, 1):
            if source is None:
                qty = rng.randint(5, 100)
            else:
                qty = rng.randint(1, min(stock[source][product], 75))
                stock[source][product] -= qty
                if stock[source][product] == 0:
                    del stock[source][product]
            if destination is not None:
                dest = stock[destination]
                dest[product] = dest.get(product, 0) + qty

            price = None
            if kind != "transfer":
                percent = rng.randint(90, 110) if kind == "receipt" else rng.randint(115, 140)
                price = Decimal(base_cents[product] * percent // 100).scaleb(-2)
            rows.append((f"DOC-{number:08}", kind, occurred, supplier, source, destination,
                         line_no, product, qty, price))
        yield rows
        position += len(rows)
        number += 1


def flush(cur, rows):
    with cur.copy("COPY generator_batch FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
    cur.execute("ANALYZE generator_batch")
    cur.execute(POST_BATCH)
    if cur.rowcount != len(rows):
        raise RuntimeError("Число записанных движений не совпало с размером пакета.")
    cur.execute("TRUNCATE generator_batch")


def generate(cur, args):
    # Читатели могут продолжать запросы. Конкурирующая запись не меняет остатки под нами.
    cur.execute("""
        LOCK TABLE categories, products, suppliers, warehouses, documents,
                   document_lines, stock_movements IN SHARE ROW EXCLUSIVE MODE NOWAIT
    """)
    cur.execute("SET LOCAL TIME ZONE 'UTC'")
    rng = random.Random(args.seed)
    changes = []
    if args.mode == "initial":
        cur.execute("""
            SELECT EXISTS (SELECT 1 FROM categories) OR EXISTS (SELECT 1 FROM suppliers)
                OR EXISTS (SELECT 1 FROM warehouses) OR EXISTS (SELECT 1 FROM documents)
        """)  # Остальные три таблицы зависят от этих по внешним ключам.
        if cur.fetchone()[0]:
            raise ValueError("Режим initial требует пустых таблиц. Для продолжения используйте incremental.")
        seed_catalogs(cur)
        added = add_products(cur, rng, 1000)
        first_day, last_day = args.start_date, args.end_date
        number = 1
        mandatory = []  # В начальной истории могут быть товары без оборота.
    else:
        cur.execute("SELECT max(occurred_at)::date FROM stock_movements")
        last = cur.fetchone()[0]
        if last is None:
            raise ValueError("В базе нет движений. Сначала выполните initial.")
        first_day = last_day = last + timedelta(days=1)
        cur.execute("SELECT max(substring(doc_no from '^DOC-([0-9]+)$')::numeric) FROM documents")
        number = int(cur.fetchone()[0] or 0) + 1
        changes = rename_products(cur, rng, args.update_products, number)
        added = add_products(cur, rng, args.new_products)
        mandatory = added

    warehouses, suppliers, products = read_catalog(cur)
    stock = read_stock(cur, warehouses)
    start = datetime.combine(first_day, time.min, timezone.utc)
    end = datetime.combine(last_day, time.max, timezone.utc)
    cur.execute(BATCH_TABLE)
    counts = Counter()
    batch = []
    doc_count = 0
    for rows in documents(rng, stock, suppliers, products, mandatory, number,
                          args.movements, start, end):
        counts[rows[0][1]] += len(rows)
        doc_count += 1
        batch.extend(rows)
        if len(batch) >= BATCH_LINES:
            flush(cur, batch)
            batch.clear()
    if batch:
        flush(cur, batch)
    return first_day, last_day, len(added), changes, doc_count, counts


def main():
    args = arguments()
    try:
        import psycopg
    except ImportError:
        sys.exit('Установите драйвер: python -m pip install "psycopg[binary]"')
    options = {"password": getpass("Пароль PostgreSQL: ")} if args.password else {}
    try:
        with psycopg.connect(connect_timeout=10, **options) as conn:
            with conn.cursor() as cur:
                result = generate(cur, args)
    except (psycopg.Error, ValueError, OverflowError, RuntimeError) as error:
        sys.exit(f"Генерация не завершена: {error}")
    first, last, added, changes, doc_count, counts = result
    print(f"{args.mode}, seed={args.seed}, период {first} — {last} (UTC)")
    print(f"Товары: добавлено {added}, изменено {len(changes)}. Документов: {doc_count}.")
    print(f"Движений: {sum(counts.values())}. Поступлений: {counts['receipt']}, "
          f"отгрузок: {counts['shipment']}, перемещений: {counts['transfer']}.")
    for sku, before, after in changes[:10]:
        print(f"  {sku}: {before} -> {after}")


if __name__ == "__main__":
    main()
