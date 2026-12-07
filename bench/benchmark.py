import argparse
import csv
import os
import sys
from contextlib import closing
from datetime import date
from getpass import getpass
from pathlib import Path
from statistics import median
from time import perf_counter_ns


def queries(clickhouse, start, end):
    source = "dwh.v_movement" if clickhouse else "public.v_movements"
    kind = "movement_type" if clickhouse else "doc_type"
    product = "product_key" if clickhouse else "product_id"
    supplier = "supplier_key" if clickhouse else "supplier_id"
    day = "toDate(occurred_at, 'UTC')" if clickhouse else "(occurred_at AT TIME ZONE 'UTC')::date"
    docs = "uniqExact(doc_no)" if clickhouse else "count(DISTINCT doc_no)"
    cost = "toDecimal128(unit_price, 2)" if clickhouse else "unit_price"
    return {
        "A_totals": f"""SELECT {kind}, count(*), sum(quantity) FROM {source}
                        GROUP BY {kind} ORDER BY {kind}""",
        "B_top20": f"""SELECT {product}, sum(quantity) AS units FROM {source}
                       WHERE {kind} = 'shipment' AND {day} >= '{start.isoformat()}'
                         AND {day} < '{end.isoformat()}'
                       GROUP BY {product} ORDER BY units DESC, {product} LIMIT 20""",
        "C_suppliers": f"""SELECT {day}, {supplier}, {docs}, sum(quantity * {cost})
                           FROM {source} WHERE {kind} = 'receipt'
                           GROUP BY {day}, {supplier} ORDER BY {day}, {supplier}""",
    }


def verify(task, expected, actual):
    if len(expected) != len(actual):
        raise ValueError(f"{task}: ожидалось {len(expected)} строк, получено {len(actual)}.")
    for number, (left, right) in enumerate(zip(expected, actual), 1):
        if tuple(left) != tuple(right):
            raise ValueError(f"{task}, строка {number}: {left!r} != {right!r}")


def compare(pg_fetch, ch_fetch, start, end, repeats):
    pg_sql, ch_sql = queries(False, start, end), queries(True, start, end)
    runs, summary = [], []
    for task in pg_sql:
        engines = [("PostgreSQL", pg_fetch, pg_sql[task]), ("ClickHouse", ch_fetch, ch_sql[task])]
        # Первый запуск на каждой СУБД прогревает данные и даёт эталон для всех повторов.
        reference = pg_fetch(pg_sql[task])
        verify(task, reference, ch_fetch(ch_sql[task]))
        if not reference:
            raise ValueError(f"{task}: пустой результат. Проверьте данные и диапазон --start / --end.")
        times = {name: [] for name, _, _ in engines}
        for i in range(repeats):
            for name, fetch, sql in (engines if i % 2 == 0 else engines[::-1]):
                t0 = perf_counter_ns()
                rows = fetch(sql)
                ms = (perf_counter_ns() - t0) / 1_000_000
                verify(f"{task}, {name}, повтор {i+1}", reference, rows)
                times[name].append(ms)
                runs.append((task, name, i+1, len(rows), ms))
        pg, ch = times["PostgreSQL"], times["ClickHouse"]
        ratio = median(pg) / median(ch)
        summary.append((task, len(reference), min(pg), median(pg), max(pg),
                        min(ch), median(ch), max(ch), ratio))
        print(f"{task}: строк {len(reference)}, медиана PG {median(pg):.2f} мс, "
              f"CH {median(ch):.2f} мс, PG/CH {ratio:.3f}")
    return runs, summary


def write_csv(path, header, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(header.split())
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description="Сравнение запросов склада в PostgreSQL и ClickHouse")
    parser.add_argument("--start", type=date.fromisoformat, default=date(2025, 1, 1),
                        help="Начало периода для топ-20 включительно")
    parser.add_argument("--end", type=date.fromisoformat, default=date(2025, 4, 1),
                        help="Конец периода для топ-20 исключительно")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--out", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("-W", action="store_true", help="Запросить пароль PostgreSQL")
    args = parser.parse_args()
    if args.start >= args.end or args.repeats < 1:
        parser.error("Начало должно быть раньше конца, число повторов — не меньше 1.")
    import psycopg
    import clickhouse_connect

    pg_opts = {"password": getpass("Пароль PostgreSQL: ")} if args.W else {}
    with psycopg.connect(autocommit=True, connect_timeout=10, **pg_opts) as pg:
        pg.execute("SET TIME ZONE 'UTC'")
        with closing(clickhouse_connect.get_client(
            host=os.getenv("CH_HOST", "127.0.0.1"), port=int(os.getenv("CH_PORT", "8123")),
            username=os.getenv("CLICKHOUSE_USER", "default"),
            password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        )) as ch:
            def pg_fetch(sql):
                with pg.cursor() as cur:
                    cur.execute(sql, prepare=False)
                    return cur.fetchall()

            def ch_fetch(sql):
                return ch.query(sql, settings={"use_query_cache": 0}).result_rows

            runs, summary = compare(pg_fetch, ch_fetch, args.start, args.end, args.repeats)
    args.out.mkdir(parents=True, exist_ok=True)
    write_csv(args.out / "results.csv", "task engine run rows_returned elapsed_ms", runs)
    write_csv(args.out / "summary.csv",
              "task rows_returned pg_min_ms pg_median_ms pg_max_ms ch_min_ms ch_median_ms ch_max_ms pg_over_ch",
              summary)
    print(f"Результаты: {args.out / 'results.csv'} и {args.out / 'summary.csv'}")


if __name__ == "__main__":
    try:
        main()
    except (ImportError, OSError, ValueError) as error:
        sys.exit(str(error))
