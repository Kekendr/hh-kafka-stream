"""Сервис 2. Decision Service: вакансия из топика vacancies -> модель d3 -> ответ в топик answers.

Читает топик в группе потребителей decision-service без автоматической фиксации offset: offset
вакансии фиксируется только после того, как ответ принят брокером. Поэтому после остановки сервис
продолжает с первой необработанной вакансии; если остановка пришлась между отправкой ответа и
фиксацией, вакансия обработается повторно, и приёмник отбросит дубль по vacancy_id.
При запуске сервис печатает offset, с которого группа продолжит чтение.

Запуск: python src/decision_service.py
"""
import argparse
import json
import time

from confluent_kafka import Consumer, Producer, TopicPartition

from config import (kafka_conf, GROUP_DECISION, KAFKA, MODEL, TOPIC_ANSWERS, TOPIC_VACANCIES, now_iso, tee_log, ts,
                    validator)
from decision import ask, decide


def main():
    """Цикл сервиса: читает, спрашивает модель, отправляет ответ, фиксирует offset."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--whole", action="store_true", help="не резать описание на части")
    args = ap.parse_args()
    check_in, check_out = validator("vacancy"), validator("answer")
    print(f"\n=== Запуск {now_iso()} | группа {GROUP_DECISION}, модель {MODEL}, "
          f"{'целый текст' if args.whole else 'описание по частям'} ===")

    def on_assign(consumer, partitions):
        """Печатает, с какого offset группа продолжит чтение каждой партиции."""
        committed = consumer.committed(partitions, timeout=10)
        for p in committed:
            start = "с начала топика (offset группы ещё не сохранён)" if p.offset < 0 else f"с offset {p.offset}"
            print(f"[{ts()}] назначена партиция {p.topic}[{p.partition}]: чтение {start}")

    consumer = Consumer(kafka_conf(group_id=GROUP_DECISION,
                         enable_auto_commit=False, auto_offset_reset="earliest",
                         max_poll_interval_ms=600000))
    producer = Producer(kafka_conf(acks="all", enable_idempotence=True))
    consumer.subscribe([TOPIC_VACANCIES], on_assign=on_assign)
    t_load = time.perf_counter()
    ask("прогрев", "загрузка модели в видеопамять", model=MODEL)
    print(f"[{ts()}] модель готова за {time.perf_counter() - t_load:.1f} с")

    done, t0 = 0, None
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[{ts()}] ошибка Kafka: {msg.error()}")
                continue
            t0 = t0 or time.perf_counter()
            vac = check_in(json.loads(msg.value()))
            res = decide(vac["name"], vac["description"], use_chunks=not args.whole)
            answer = check_out({"vacancy_id": vac["vacancy_id"], "grade": res["grade"],
                                "work_format": res["work_format"], "model": MODEL, "answered_at": now_iso(),
                                "grade_confidence": res["grade_confidence"],
                                "work_format_confidence": res["work_format_confidence"],
                                "chunks": res["chunks"], "inference_ms": res["inference_ms"]})
            producer.produce(TOPIC_ANSWERS, key=str(answer["vacancy_id"]),
                             value=json.dumps(answer, ensure_ascii=False).encode("utf-8"))
            producer.flush(30)                # ответ принят брокером ...
            consumer.commit(message=msg, asynchronous=False)   # ... и только потом offset вакансии
            done += 1
            print(f"[{ts()}] offset {msg.offset():>3} | {vac['vacancy_id']} | {answer['grade']:<6} "
                  f"{answer['work_format']:<10} | частей {res['chunks']} | {res['inference_ms']:>5} мс | "
                  f"обработано в этом запуске {done}")
    except KeyboardInterrupt:
        print(f"\n[{ts()}] остановка по Ctrl+C")
    finally:
        if t0:
            sec = time.perf_counter() - t0
            print(f"[{ts()}] за запуск обработано {done} вакансий за {sec:.1f} с "
                  f"({done / sec * 60:.1f} вакансий в минуту)")
        pos = consumer.committed([TopicPartition(TOPIC_VACANCIES, 0)], timeout=10)[0].offset
        print(f"[{ts()}] сохранённый offset группы {GROUP_DECISION}: {pos}")
        consumer.close()


if __name__ == "__main__":
    tee_log("06_decision_service", append=True)
    main()
