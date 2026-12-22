"""找压测时最慢的 SQL：压测前后各读一次 MySQL 的语句统计，相减。

python bench/sql_top.py --out x.json <throughput.py 的参数>。换一个版本的平台：JAR=旧版.jar python bench/sql_top.py ...
"""
import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from common import DB, mysql

COLUMNS = "DIGEST, COUNT_STAR, SUM_TIMER_WAIT DIV 1000000, SUM_ROWS_EXAMINED, SUM_LOCK_TIME DIV 1000000, LEFT(DIGEST_TEXT, 200)"


def snapshot():
    sql = f"SELECT {COLUMNS} FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME = '{DB}'"
    return {r[0]: ([int(x) for x in r[1:5]], r[5]) for r in mysql(sql, "performance_schema")}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--top", type=int, default=6)
    a, rest = p.parse_known_args()
    before = snapshot()
    with tempfile.TemporaryDirectory() as tmp:
        result = Path(tmp) / "throughput.json"
        subprocess.run([sys.executable, Path(__file__).with_name("throughput.py"), *rest, "--out", result], check=True, stdout=subprocess.DEVNULL)
        bench = json.loads(result.read_text())
    used = []
    for digest, (after, text) in snapshot().items():
        count, micros, rows, lock = (y - x for x, y in zip(before.get(digest, ([0] * 4, ""))[0], after))
        if count > 0:
            used.append({"sql": text, "count": count, "total_ms": micros / 1000, "mean_ms": round(micros / 1000 / count, 2),
                         "rows_examined": round(rows / count), "lock_ms": round(lock / 1000 / count, 2)})
    total = sum(s["total_ms"] for s in used)
    used.sort(key=lambda s: -s["total_ms"])
    for s in used:
        s["share"] = round(s["total_ms"] / total, 3)
        s["total_ms"] = round(s["total_ms"])
    out = {"bench": bench, "sql_total_ms": round(total), "top": used[:a.top]}
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"每秒 {bench['process_per_s']}，领取 {bench['latency_ms']['claim']}")
    for s in used[:a.top]:
        print(f"{s['share']:4.0%}  {s['count']:7} 次  平均 {s['mean_ms']:7.2f} ms  每次读 {s['rows_examined']:6} 行  {s['sql'][:110]}")


main()
