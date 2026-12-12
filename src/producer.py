"""Сервис 1. Отправитель: вакансии батча этапа 1 по одной в топик vacancies.

Каждое сообщение проверяется по схеме vacancy.schema.json и отправляется с ключом vacancy_id;
отправитель ждёт подтверждения брокера (acks=all) и печатает offset каждого сообщения.

Запуск: python src/producer.py [--interval 0.1]
"""
import argparse
import json
import time

from confluent_kafka import Producer

from config import kafka_conf, BATCH_FILE, KAFKA, TOPIC_VACANCIES, now_iso, tee_log, ts, validator


def main():
    """Отправляет вакансии батча по одной."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--interval", type=float, default=0.1, help="пауза между сообщениями, с")
    args = ap.parse_args()
    check = validator("vacancy")
    producer = Producer(kafka_conf(acks="all", enable_idempotence=True))
    batch = [json.loads(line) for line in open(BATCH_FILE, encoding="utf-8")]
    print(f"Отправитель | {len(batch)} вакансий из {BATCH_FILE.name} -> топик {TOPIC_VACANCIES} ({KAFKA})")

    sent = []

    def delivered(err, msg):
        """Подтверждение брокера: запоминает offset или печатает ошибку."""
        if err:
            print(f"  ОШИБКА доставки: {err}")
        else:
            sent.append(msg.offset())

    t0 = time.perf_counter()
    for b in batch:
        msg = check({"vacancy_id": b["vacancy_id"], "name": b["name"], "description": b["description"],
                     "sent_at": now_iso(), "published_at": b["published_at"], "batch_rank": b["batch_rank"]})
        producer.produce(TOPIC_VACANCIES, key=str(msg["vacancy_id"]),
                         value=json.dumps(msg, ensure_ascii=False).encode("utf-8"), on_delivery=delivered)
        producer.flush(10)                    # по одной: следующая уходит после подтверждения предыдущей
        if b["batch_rank"] <= 3 or b["batch_rank"] % 25 == 0 or b["batch_rank"] == len(batch):
            print(f"  [{ts()}] #{b['batch_rank']:>3} vacancy_id {b['vacancy_id']} -> offset {sent[-1]}  "
                  f"{b['name'][:50]}")
        time.sleep(args.interval)
    print(f"Отправлено {len(sent)} сообщений за {time.perf_counter() - t0:.1f} с, offset {min(sent)}–{max(sent)}")


if __name__ == "__main__":
    tee_log("05_producer")
    main()
