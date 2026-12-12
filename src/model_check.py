"""Проверка модели до запуска потока: выбор модели и опыт с нарезкой на 20 самых длинных вакансиях.

Часть 1 (--compare): d3:2b и d3:4b отвечают на батч; ответы сверяются с тем, что известно из данных:
грейд, прямо названный в заголовке вакансии (junior, middle, senior, lead и русские синонимы),
и график «Удаленная работа» из silver. Часть 2: на 20 самых длинных вакансиях батча формат
спрашивается по целому тексту и по частям; считается, у скольких вакансий ответ изменился и во
сколько раз выросло время.

Запуск: python src/model_check.py --compare d3:2b d3:4b
        python src/model_check.py --long 20 --model d3:2b
"""
import argparse
import csv
import json
import re
import time

from config import BATCH_FILE, OUTPUTS, SILVER, catalog, tee_log
from decision import ask, decide

TITLE_GRADE = {
    "junior": r"junior|джун|младш|стаж[её]р|intern|начинающ",
    "middle": r"middle|мидл",
    "senior": r"senior|сеньор|синьор|старш",
    "lead": r"\blead\b|тимлид|team ?lead|tech ?lead|техлид|руководител",
}


def title_grade(name):
    """Грейд из заголовка, если там назван ровно один уровень, иначе None."""
    found = [g for g, rx in TITLE_GRADE.items() if re.search(rx, name.lower())]
    return found[0] if len(found) == 1 else None


def load_batch():
    """Батч этапа 1 и поля silver, по которым можно проверить ответы (график и опыт)."""
    batch = [json.loads(line) for line in open(BATCH_FILE, encoding="utf-8")]
    ids = {b["vacancy_id"] for b in batch}
    silver = catalog().load_table(SILVER).scan(selected_fields=("vacancy_id", "schedule", "experience")).to_arrow()
    extra = {r["vacancy_id"]: r for r in silver.to_pylist() if r["vacancy_id"] in ids}
    for b in batch:
        b["schedule"], b["experience"] = extra[b["vacancy_id"]]["schedule"], extra[b["vacancy_id"]]["experience"]
        b["title_grade"] = title_grade(b["name"])
    return batch


def compare(batch, models):
    """Ответы нескольких моделей на весь батч и их согласие с заголовком и графиком."""
    print(f"Часть 1. Выбор модели: {len(batch)} вакансий батча, ответы по частям описания")
    with_grade = [b for b in batch if b["title_grade"]]
    remote = [b for b in batch if b["schedule"] == "Удаленная работа"]
    print(f"  грейд назван в заголовке у {len(with_grade)} вакансий; график «Удаленная работа» у {len(remote)}")
    rows = []
    for m in models:
        ask("прогрев", "загрузка модели", model=m)       # первая загрузка в видеопамять не идёт в замер
        t0 = time.perf_counter()
        res = {b["vacancy_id"]: decide(b["name"], b["description"], model=m) for b in batch}
        sec = time.perf_counter() - t0
        g_ok = sum(res[b["vacancy_id"]]["grade"] == b["title_grade"] for b in with_grade)
        r_ok = sum(res[b["vacancy_id"]]["work_format"] == "удалённо" for b in remote)
        fmt = {f: sum(r["work_format"] == f for r in res.values()) for f in ("офис", "гибрид", "удалённо", "не указано")}
        print(f"\n  {m}: {sec:.1f} с на {len(batch)} вакансий ({sec / len(batch):.2f} с на вакансию, "
              f"{len(batch) / sec * 60:.0f} вакансий в минуту)")
        print(f"    грейд совпал с заголовком: {g_ok} из {len(with_grade)} ({g_ok / len(with_grade):.0%})")
        print(f"    «удалённо» у вакансий с графиком «Удаленная работа»: {r_ok} из {len(remote)} ({r_ok / len(remote):.0%})")
        print(f"    распределение формата: {fmt}")
        rows.append((m, sec, g_ok, len(with_grade), r_ok, len(remote), res))
    return rows


def long_test(batch, model, n):
    """Формат по целому тексту и по частям на n самых длинных вакансиях."""
    longest = sorted(batch, key=lambda b: -len(b["description"]))[:n]
    print(f"\nЧасть 2. {n} самых длинных вакансий батча ({len(longest[-1]['description']):,}–"
          f"{len(longest[0]['description']):,} символов), модель {model}")
    ask("прогрев", "загрузка модели", model=model)
    out, t_whole, t_parts = [], 0.0, 0.0
    print(f"  {'vacancy_id':>10} {'симв.':>6} {'токенов':>8} {'частей':>6} | {'целиком':<10} {'по частям':<10} "
          f"{'части':<38} | {'график silver':<16} | грейд: целиком / по частям / заголовок")
    for b in longest:
        whole = decide(b["name"], b["description"], use_chunks=False, model=model)
        parts = decide(b["name"], b["description"], use_chunks=True, model=model)
        t_whole += whole["inference_ms"]
        t_parts += parts["inference_ms"]
        changed = whole["work_format"] != parts["work_format"]
        print(f"  {b['vacancy_id']:>10} {len(b['description']):>6} {whole['input_tokens'][0]:>8} {parts['chunks']:>6} | "
              f"{whole['work_format']:<10} {parts['work_format']:<10} {'/'.join(parts['part_formats']):<38} | "
              f"{b['schedule'] or '—':<16} | {whole['grade']} / {parts['grade']} / {b['title_grade'] or '—'}"
              f"{'   <- формат изменился' if changed else ''}")
        out.append({"vacancy_id": b["vacancy_id"], "chars": len(b["description"]),
                    "tokens_whole": whole["input_tokens"][0], "chunks": parts["chunks"],
                    "format_whole": whole["work_format"], "format_chunks": parts["work_format"],
                    "part_formats": "/".join(parts["part_formats"]), "schedule": b["schedule"],
                    "grade_whole": whole["grade"], "grade_chunks": parts["grade"], "title_grade": b["title_grade"],
                    "ms_whole": whole["inference_ms"], "ms_chunks": parts["inference_ms"]})
    n_fmt = sum(r["format_whole"] != r["format_chunks"] for r in out)
    n_grade = sum(r["grade_whole"] != r["grade_chunks"] for r in out)
    remote = [r for r in out if r["schedule"] == "Удаленная работа"]
    print(f"\n  формат изменился у {n_fmt} из {n} вакансий; грейд изменился у {n_grade} из {n}")
    print(f"  с графиком «Удаленная работа» {len(remote)}: «удалённо» целиком {sum(r['format_whole'] == 'удалённо' for r in remote)}, "
          f"по частям {sum(r['format_chunks'] == 'удалённо' for r in remote)}")
    print(f"  время модели: целиком {t_whole / 1000:.2f} с, по частям {t_parts / 1000:.2f} с — "
          f"в {t_parts / t_whole:.2f} раза больше; в среднем {sum(r['chunks'] for r in out) / n:.1f} части на вакансию")
    print(f"  токенов в целом тексте: от {min(r['tokens_whole'] for r in out):,} до {max(r['tokens_whole'] for r in out):,} "
          f"(контекст d3 — 4 096)")
    OUTPUTS.mkdir(exist_ok=True)
    with open(OUTPUTS / "long_vacancies_test.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(out)
    print("  таблица: outputs/long_vacancies_test.csv")


def main():
    """Запускает выбранные части проверки."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--compare", nargs="*", help="сравнить модели на всём батче")
    ap.add_argument("--long", type=int, help="число самых длинных вакансий для опыта с нарезкой")
    ap.add_argument("--model", default="d3:2b")
    args = ap.parse_args()
    tee_log("02_model_compare" if args.compare else "03_long_test")
    batch = load_batch()
    if args.compare:
        compare(batch, args.compare)
    if args.long:
        long_test(batch, args.model, args.long)


if __name__ == "__main__":
    main()
