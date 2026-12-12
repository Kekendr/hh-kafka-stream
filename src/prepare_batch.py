"""Этап 1. Батч для отправителя: вакансии варианта из слоя silver ДЗ-6, от новых к старым.

Правила задания: сортировка по дате публикации по убыванию, при равной дате — по vacancy_id
по убыванию; из вакансий с одинаковым описанием остаётся первая; берутся первые 150.
В silver ДЗ-6 описания нет, поэтому оно присоединяется из bronze того же каталога по vacancy_id.

Запуск: python src/prepare_batch.py [--size 150]
"""
import argparse
import json

import pyarrow as pa
import pyarrow.compute as pc

from config import BATCH_FILE, BATCH_SIZE, BRONZE, DATA, SILVER, catalog, tee_log


def main():
    """Отбирает вакансии по правилам этапа 1 и сохраняет батч в data/."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--size", type=int, default=BATCH_SIZE)
    args = ap.parse_args()
    cat = catalog()
    silver_tbl = cat.load_table(SILVER)
    silver = silver_tbl.scan(selected_fields=("vacancy_id", "published_at", "name")).to_arrow()
    print(f"Этап 1. Батч | {SILVER}, снапшот {silver_tbl.current_snapshot().snapshot_id}: {silver.num_rows:,} вакансий варианта")

    bronze_tbl = cat.load_table(BRONZE)
    bronze = bronze_tbl.scan(selected_fields=("vacancy_id", "description")).to_arrow()
    bronze = pa.table({"vacancy_id": pc.cast(bronze["vacancy_id"], pa.int64()),
                       "description": bronze["description"]})
    df = silver.join(bronze, "vacancy_id", join_type="left outer")
    no_desc = df.filter(pc.or_(pc.is_null(df["description"]), pc.equal(df["description"], ""))).num_rows
    print(f"Описание присоединено из {BRONZE} (снапшот {bronze_tbl.current_snapshot().snapshot_id}); "
          f"без описания: {no_desc}")

    # от новых к старым, при равной дате — по vacancy_id по убыванию
    df = df.sort_by([("published_at", "descending"), ("vacancy_id", "descending")])
    rows = df.to_pylist()
    seen, kept, dropped = set(), [], []
    for r in rows:
        if r["description"] in seen:           # дубликат описания: остаётся первая, то есть самая новая
            dropped.append(r)
            continue
        seen.add(r["description"])
        kept.append(r)
    print(f"Дедупликация по описанию: из {len(rows):,} вакансий осталось {len(kept):,}, "
          f"убрано повторов {len(dropped):,}")

    batch = kept[:args.size]
    drop_in_range = [r for r in dropped if (r["published_at"], r["vacancy_id"]) >=
                     (batch[-1]["published_at"], batch[-1]["vacancy_id"])]
    print(f"Взято первых {len(batch)}: публикации с {batch[-1]['published_at']} по {batch[0]['published_at']}, "
          f"vacancy_id от {batch[0]['vacancy_id']} (первая) до {batch[-1]['vacancy_id']} (последняя)")
    print(f"  в этом диапазоне дат отброшено дубликатов описания: {len(drop_in_range)}")
    lens = sorted(len(r["description"]) for r in batch)
    print(f"  длина описания, символов: минимум {lens[0]:,}, медиана {lens[len(lens) // 2]:,}, максимум {lens[-1]:,}")

    DATA.mkdir(exist_ok=True)
    with open(BATCH_FILE, "w", encoding="utf-8") as f:
        for i, r in enumerate(batch, 1):
            f.write(json.dumps({"batch_rank": i, "vacancy_id": r["vacancy_id"], "name": r["name"],
                                "published_at": r["published_at"].isoformat(), "description": r["description"]},
                               ensure_ascii=False) + "\n")
    print(f"Сохранено: {BATCH_FILE.relative_to(BATCH_FILE.parent.parent).as_posix()} ({BATCH_FILE.stat().st_size:,} байт)")
    print("\nПервые и последние вакансии батча:")
    for r in batch[:3] + batch[-2:]:
        print(f"  {r['published_at']}  {r['vacancy_id']}  {r['name'][:60]}")


if __name__ == "__main__":
    tee_log("01_prepare_batch")
    main()
