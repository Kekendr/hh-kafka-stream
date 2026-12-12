"""Этап 2. Топики Kafka vacancies и answers и их схемы сообщений.

Создаёт два топика (одна партиция, сообщения хранятся 7 дней и не удаляются после чтения) и
печатает их настройки и схемы. С --recreate сначала удаляет топики, группы потребителей и таблицу
ответов в Iceberg — для чистого прогона.

Запуск: python src/topics.py --recreate
"""
import argparse
import shutil
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from config import (kafka_conf, ANSWERS_TABLE, GROUP_DECISION, GROUP_SINK, KAFKA, LAKEHOUSE, TOPIC_ANSWERS,
                    TOPIC_VACANCIES, catalog, load_schema, tee_log)

RETENTION_MS = str(7 * 24 * 3600 * 1000)


def reset(admin):
    """Удаляет топики, группы потребителей и таблицу ответов прошлых прогонов."""
    existing = admin.list_topics(timeout=10).topics
    gone = [t for t in (TOPIC_VACANCIES, TOPIC_ANSWERS) if t in existing]
    if gone:
        for f in admin.delete_topics(gone).values():
            f.result()
        print(f"  удалены топики: {', '.join(gone)}")
    for g in (GROUP_DECISION, GROUP_SINK):
        try:
            admin.delete_consumer_groups([g])[g].result()
            print(f"  удалена группа потребителей: {g}")
        except KafkaException:
            pass
    cat = catalog()
    if cat.table_exists(ANSWERS_TABLE):
        cat.drop_table(ANSWERS_TABLE)
        print(f"  удалена таблица Iceberg: {ANSWERS_TABLE}")
    table_dir = LAKEHOUSE / "warehouse" / ANSWERS_TABLE.replace(".", "/")
    if table_dir.is_dir():
        shutil.rmtree(table_dir)          # drop_table убирает таблицу только из каталога
    time.sleep(2)                         # брокер удаляет топики асинхронно


def main():
    """Создаёт топики и печатает их описание и схемы сообщений."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--recreate", action="store_true")
    args = ap.parse_args()
    admin = AdminClient(kafka_conf())
    meta = admin.list_topics(timeout=10)
    print(f"Этап 2. Kafka {KAFKA}: брокеров {len(meta.brokers)}, кластер {meta.cluster_id}")
    if args.recreate:
        print("Очистка прошлого прогона:")
        reset(admin)

    new = [NewTopic(t, num_partitions=1, replication_factor=1,
                    config={"retention.ms": RETENTION_MS, "cleanup.policy": "delete"})
           for t in (TOPIC_VACANCIES, TOPIC_ANSWERS) if t not in admin.list_topics(timeout=10).topics]
    for t, f in admin.create_topics(new).items() if new else []:
        f.result()
        print(f"Создан топик {t}")

    meta = admin.list_topics(timeout=10)
    cfg = admin.describe_configs([ConfigResource(ConfigResource.Type.TOPIC, t)
                                  for t in (TOPIC_VACANCIES, TOPIC_ANSWERS)])
    for res, f in cfg.items():
        c = f.result()
        t = meta.topics[res.name]
        print(f"\nТопик {res.name}: партиций {len(t.partitions)}, реплик {len(t.partitions[0].replicas)}, "
              f"retention.ms={c['retention.ms'].value} ({int(c['retention.ms'].value) // 86_400_000} дней), "
              f"cleanup.policy={c['cleanup.policy'].value}")
        schema = load_schema("vacancy" if res.name == TOPIC_VACANCIES else "answer")
        print(f"  схема: schemas/{'vacancy' if res.name == TOPIC_VACANCIES else 'answer'}.schema.json — {schema['title']}")
        for name, p in schema["properties"].items():
            kind = p["type"] + (f", одно из {p['enum']}" if "enum" in p else "")
            req = "обязательное" if name in schema["required"] else "дополнительное"
            print(f"    {name:<24} {kind:<58} {req}")


if __name__ == "__main__":
    tee_log("04_topics")
    main()
