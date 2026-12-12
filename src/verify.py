"""Этап 5. Целостность: в Iceberg нет потерь и дублей; выгрузка таблицы ответов в файл.

Сверяет таблицу stream.vacancy_answers с батчем этапа 1 (потери, лишние, дубли по vacancy_id),
перечитывает топик answers с начала (сколько ответов модель отправила на самом деле), показывает
offset групп, скорость по времени ответов и паузу при остановке сервиса, сверяет ответы с тем, что
известно из данных, и выгружает таблицу в outputs/vacancy_answers.csv с колонками сообщения ответа.

Запуск: python src/verify.py
"""
import csv
import json
from collections import Counter
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

from config import (kafka_conf, ANSWERS_TABLE, BATCH_FILE, GROUP_DECISION, GROUP_SINK, KAFKA, OUTPUTS, TOPIC_ANSWERS,
                    TOPIC_VACANCIES, catalog, load_schema, tee_log)
from model_check import load_batch


def topic_messages(topic):
    """Все сообщения топика с начала, без группы потребителей (offset групп не меняется)."""
    c = Consumer(kafka_conf(group_id="verify-readonly", enable_auto_commit=False))
    low, high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    c.assign([TopicPartition(topic, 0, low)])
    out = []
    while len(out) < high - low:
        m = c.poll(5)
        if m is None:
            break
        if not m.error():
            out.append(json.loads(m.value()))
    c.close()
    return out


def committed(group, topic):
    """Сохранённый offset группы."""
    c = Consumer(kafka_conf(group_id=group, enable_auto_commit=False))
    pos = c.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
    c.close()
    return pos


def main():
    """Проверяет таблицу ответов и выгружает её."""
    batch = [json.loads(line) for line in open(BATCH_FILE, encoding="utf-8")]
    ids = [b["vacancy_id"] for b in batch]
    tbl = catalog().load_table(ANSWERS_TABLE)
    rows = tbl.scan().to_arrow().sort_by("answered_at").to_pylist()
    print(f"Этап 5. Проверка {ANSWERS_TABLE}: строк {len(rows)}, снапшотов {len(tbl.snapshots())}")

    counts = Counter(r["vacancy_id"] for r in rows)
    dups = {k: v for k, v in counts.items() if v > 1}
    missing = [i for i in ids if i not in counts]
    extra = [k for k in counts if k not in set(ids)]
    print(f"  отправлено в топик {TOPIC_VACANCIES}: {len(ids)} вакансий")
    print(f"  в Iceberg различных vacancy_id: {len(counts)}; потеряно: {len(missing)}; лишних: {len(extra)}; "
          f"с дублями: {len(dups)}")
    print(f"  ИТОГ: {'ни одна вакансия не потеряна и не записана дважды' if not (missing or extra or dups) else 'ЕСТЬ ОШИБКИ'}")

    vac_msgs, ans_msgs = topic_messages(TOPIC_VACANCIES), topic_messages(TOPIC_ANSWERS)
    ans_counts = Counter(a["vacancy_id"] for a in ans_msgs)
    repeated = {k: v for k, v in ans_counts.items() if v > 1}
    print(f"\nТопики: {TOPIC_VACANCIES} — {len(vac_msgs)} сообщений, {TOPIC_ANSWERS} — {len(ans_msgs)} сообщений")
    if repeated:
        print(f"  в {TOPIC_ANSWERS} повторные ответы: {repeated} — сервис модели обработал вакансию дважды "
              "(остановка пришлась между отправкой ответа и фиксацией offset); приёмник записал её один раз")
    else:
        print(f"  повторных ответов в {TOPIC_ANSWERS} нет: каждая вакансия обработана моделью один раз")
    print(f"  offset группы {GROUP_DECISION}: {committed(GROUP_DECISION, TOPIC_VACANCIES)}, "
          f"группы {GROUP_SINK}: {committed(GROUP_SINK, TOPIC_ANSWERS)}")

    # скорость и пауза по времени ответов
    t = [datetime.fromisoformat(a["answered_at"]) for a in ans_msgs]
    gaps = [(t[i + 1] - t[i]).total_seconds() for i in range(len(t) - 1)]
    gi = max(range(len(gaps)), key=gaps.__getitem__)
    span = (t[-1] - t[0]).total_seconds()
    active = span - gaps[gi]
    print(f"\nВремя ответов: {t[0]:%H:%M:%S} — {t[-1]:%H:%M:%S} ({span:.0f} с)")
    print(f"  самая длинная пауза между ответами: {gaps[gi]:.0f} с, после {gi + 1}-го ответа "
          f"(vacancy_id {ans_msgs[gi]['vacancy_id']}) — остановка сервиса")
    print(f"  без этой паузы {len(ans_msgs) - 1} интервалов за {active:.0f} с: "
          f"{(len(ans_msgs) - 1) / active * 60:.1f} вакансий в минуту")

    # ответы и известное из данных
    known = {b["vacancy_id"]: b for b in load_batch()}
    g_known = [r for r in rows if known[r["vacancy_id"]]["title_grade"]]
    remote = [r for r in rows if known[r["vacancy_id"]]["schedule"] == "Удаленная работа"]
    print(f"\nОтветы: грейд {dict(Counter(r['grade'] for r in rows))}")
    print(f"        формат {dict(Counter(r['work_format'] for r in rows))}")
    print(f"  грейд совпал с названным в заголовке: {sum(r['grade'] == known[r['vacancy_id']]['title_grade'] for r in g_known)} "
          f"из {len(g_known)}; «удалённо» при графике «Удаленная работа»: "
          f"{sum(r['work_format'] == 'удалённо' for r in remote)} из {len(remote)}")

    cols = list(load_schema("answer")["properties"])
    OUTPUTS.mkdir(exist_ok=True)
    out = OUTPUTS / "vacancy_answers.csv"
    with open(out, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
        w.writeheader()
        w.writerows(sorted(({c: r[c] for c in cols} for r in rows), key=lambda r: ids.index(r["vacancy_id"])))
    print(f"\nТаблица выгружена: outputs/{out.name} — {len(rows)} строк, колонки = поля сообщения ответа: {', '.join(cols)}")


if __name__ == "__main__":
    tee_log("09_verify")
    main()
