"""Сервис 3. Приёмник: ответы из топика answers -> таблица Iceberg stream.vacancy_answers.

Таблица создаётся в каталоге ДЗ-6, её колонки совпадают с полями сообщения ответа. Сообщения
копятся в пачку (10 штук или 5 секунд) и дописываются одним снапшотом Iceberg; offset группы
iceberg-sink фиксируется только после записи в таблицу. Ответ с vacancy_id, который уже есть в
таблице или в пачке, не записывается: так повторная обработка вакансии не даёт дубля.

Запуск: python src/sink.py
"""
import argparse
import json
import time

import pyarrow as pa
from confluent_kafka import Consumer

from config import kafka_conf, ANSWERS_TABLE, GROUP_SINK, KAFKA, TOPIC_ANSWERS, catalog, now_iso, tee_log, ts, validator

SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False),
    pa.field("grade_confidence", pa.float64()),
    pa.field("work_format_confidence", pa.float64()),
    pa.field("chunks", pa.int32()),
    pa.field("inference_ms", pa.int32()),
])


def open_table():
    """Открывает таблицу ответов, при первом запуске создаёт её."""
    cat = catalog()
    cat.create_namespace_if_not_exists(ANSWERS_TABLE.split(".")[0])
    if cat.table_exists(ANSWERS_TABLE):
        return cat.load_table(ANSWERS_TABLE), False
    return cat.create_table(ANSWERS_TABLE, schema=SCHEMA), True


def main():
    """Цикл приёмника: пачки ответов в Iceberg, затем фиксация offset."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--batch", type=int, default=10, help="ответов в одной записи")
    ap.add_argument("--wait", type=float, default=5.0, help="самое долгое ожидание пачки, с")
    args = ap.parse_args()
    check = validator("answer")
    tbl, created = open_table()
    stored = set(tbl.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    print(f"\n=== Запуск {now_iso()} | группа {GROUP_SINK} | таблица {ANSWERS_TABLE} "
          f"{'создана' if created else 'уже есть'}, строк {len(stored)} ===")
    consumer = Consumer(kafka_conf(group_id=GROUP_SINK,
                         enable_auto_commit=False, auto_offset_reset="earliest"))
    consumer.subscribe([TOPIC_ANSWERS])
    buf, last, first_at, dup_total = [], None, None, 0
    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is not None and not msg.error():
                buf.append(check(json.loads(msg.value())))
                last = msg
                first_at = first_at or time.perf_counter()
            if buf and (len(buf) >= args.batch or time.perf_counter() - first_at >= args.wait):
                fresh, dups = [], 0
                for a in buf:
                    if a["vacancy_id"] in stored:     # уже записан: повтор после перезапуска сервиса модели
                        dups += 1
                        continue
                    stored.add(a["vacancy_id"])
                    fresh.append(a)
                if fresh:
                    tbl.append(pa.Table.from_pylist(fresh, schema=SCHEMA),
                               snapshot_properties={"kafka_offset": str(last.offset())})
                consumer.commit(message=last, asynchronous=False)
                dup_total += dups
                print(f"[{ts()}] offset до {last.offset():>3}: записано {len(fresh):>2}, дублей отброшено {dups} | "
                      f"в таблице {len(stored)} строк")
                buf, first_at = [], None
    except KeyboardInterrupt:
        print(f"\n[{ts()}] остановка по Ctrl+C; несохранённых ответов в пачке: {len(buf)} "
              "(их offset не зафиксирован, они придут снова)")
    finally:
        print(f"[{ts()}] в таблице {len(stored)} строк; дублей отброшено за запуск: {dup_total}")
        consumer.close()


if __name__ == "__main__":
    tee_log("07_sink", append=True)
    main()
