"""Этап 4. Метрики потока: лаг групп по kafka-consumer-groups.sh, строки в Iceberg и скорость.

Каждые --every секунд запускает в контейнере Kafka утилиту kafka-consumer-groups.sh для групп
decision-service и iceberg-sink, берёт колонки CURRENT-OFFSET, LOG-END-OFFSET и LAG, считает строки
таблицы ответов и скорость сервиса модели за последнюю минуту. Сквозной лаг — вакансий в топике
минус строк в Iceberg. Раз в минуту печатает сырой вывод утилиты. Завершается, когда в таблице
--expected строк и лаги равны нулю. Ряд значений сохраняется в outputs/metrics_timeline.csv.

Запуск: python src/monitor.py --expected 150
"""
import argparse
import csv
import subprocess
import time

from config import (ANSWERS_TABLE, GROUP_DECISION, GROUP_SINK, KAFKA_CONTAINER, OUTPUTS, catalog, tee_log,
                    ts)

TOOL = "/opt/kafka/bin/kafka-consumer-groups.sh"


def describe(group):
    """Сырой вывод kafka-consumer-groups.sh --describe и разобранная строка партиции 0."""
    out = subprocess.run(["docker", "exec", KAFKA_CONTAINER, TOOL, "--bootstrap-server", "localhost:9092",
                          "--describe", "--group", group], capture_output=True, text=True, encoding="utf-8").stdout
    row = {"current": None, "end": None, "lag": None, "active": False}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 7 and parts[0] == group:
            num = lambda v: int(v) if v.lstrip("-").isdigit() else None
            # CONSUMER-ID «-»: у партиции нет живого потребителя, сервис остановлен
            row.update(current=num(parts[3]), end=num(parts[4]), lag=num(parts[5]), active=parts[6] != "-")
    return out.strip(), row


def gpu():
    """Загрузка видеокарты, % (nvidia-smi в контейнере Ollama): объясняет колебания скорости."""
    out = subprocess.run(["docker", "exec", "ollama", "nvidia-smi", "--query-gpu=utilization.gpu",
                          "--format=csv,noheader,nounits"], capture_output=True, text=True).stdout.strip()
    return int(out) if out.isdigit() else None


def iceberg_rows():
    """Строк в таблице ответов (0, если её ещё нет)."""
    cat = catalog()
    if not cat.table_exists(ANSWERS_TABLE):
        return 0
    snap = cat.load_table(ANSWERS_TABLE).current_snapshot()
    return int(snap.summary["total-records"]) if snap else 0


def main():
    """Печатает метрики, пока поток не обработает все вакансии."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--every", type=float, default=10.0)
    ap.add_argument("--expected", type=int, default=150)
    args = ap.parse_args()
    print(f"Монитор: группы {GROUP_DECISION} и {GROUP_SINK}, таблица {ANSWERS_TABLE}, опрос каждые {args.every:g} с")
    print(f"  {'время':<8} {'вакансий':>8} {'прочитано':>9} {'LAG':>4} {'активен':>7} | {'ответов':>7} "
          f"{'записано':>8} {'LAG':>4} | {'Iceberg':>7} {'сквозной':>8} | вак/мин | GPU, %")
    hist, rows, tick, t_start = [], [], 0, time.time()
    while True:
        raw_d, d = describe(GROUP_DECISION)
        raw_s, s = describe(GROUP_SINK)
        n = iceberg_rows()
        g = gpu()
        now = time.time()
        hist.append((now, d["current"] or 0))
        past = [h for h in hist if now - h[0] >= 55]
        ref = past[-1] if past else hist[0]
        speed = (hist[-1][1] - ref[1]) / (now - ref[0]) * 60 if now > ref[0] else 0.0
        e2e = (d["end"] - n) if d["end"] is not None else None
        fmt = lambda v: "—" if v is None else str(v)
        print(f"  {ts():<8} {fmt(d['end']):>8} {fmt(d['current']):>9} {fmt(d['lag']):>4} "
              f"{'да' if d['active'] else 'нет':>7} | {fmt(s['end']):>7} {fmt(s['current']):>8} {fmt(s['lag']):>4} | "
              f"{n:>7} {fmt(e2e):>8} | {speed:6.1f} | {fmt(g):>5}")
        rows.append({"time": ts(), "elapsed_s": round(now - t_start), "vacancies_end": d["end"],
                     "decision_committed": d["current"], "decision_lag": d["lag"], "decision_active": d["active"],
                     "answers_end": s["end"], "sink_committed": s["current"], "sink_lag": s["lag"],
                     "iceberg_rows": n, "end_to_end_lag": e2e, "speed_per_min": round(speed, 1), "gpu_util": g})
        if tick % max(1, round(60 / args.every)) == 0:
            print(f"\n  > kafka-consumer-groups.sh --describe --group {GROUP_DECISION}\n"
                  + "\n".join("    " + line for line in raw_d.splitlines()))
            print(f"  > kafka-consumer-groups.sh --describe --group {GROUP_SINK}\n"
                  + "\n".join("    " + line for line in raw_s.splitlines()) + "\n")
        tick += 1
        OUTPUTS.mkdir(exist_ok=True)
        with open(OUTPUTS / "metrics_timeline.csv", "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
        if n >= args.expected and d["lag"] == 0 and s["lag"] == 0:
            print(f"\nВсе {n} ответов в Iceberg, лаги групп равны 0. Итоговый вывод утилиты:")
            print("\n".join("    " + line for line in raw_d.splitlines()))
            print("\n".join("    " + line for line in raw_s.splitlines()))
            lags = [r["decision_lag"] for r in rows if r["decision_lag"] is not None]
            print(f"Наибольший лаг {GROUP_DECISION}: {max(lags)}; ряд метрик: outputs/metrics_timeline.csv")
            break
        time.sleep(args.every)


if __name__ == "__main__":
    tee_log("08_monitor")
    try:
        main()
    except KeyboardInterrupt:
        print(f"[{ts()}] монитор остановлен")
