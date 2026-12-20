"""第 1 步，检查：命名、能不能打开、数值范围、同名文件、各距离的数量。只列清单，不动原始数据。"""
import argparse
import json

import numpy as np

from common import DATA, MAX_VALUE, count_by_distance, given, name_problem, output, report

p = argparse.ArgumentParser()
p.add_argument("--plan", type=int, required=True, help="每个距离计划至少拍多少个")
a = p.parse_args()
task = given()
raw = DATA / "raw" / task["source"]
if not raw.is_dir():
    raise SystemExit(f"FileNotFoundError: 没有这个原始数据目录：{raw}")


def data_problem(path):
    try:
        d = np.load(path, allow_pickle=False)
    except (ValueError, OSError, EOFError):
        return "文件打不开，可能没有传完"
    if d.dtype != np.uint16 or d.ndim != 3:
        return f"应该是 16 位整数、多帧的图，实际是 {d.dtype}、{d.ndim} 维"
    if d.max() > MAX_VALUE:
        return f"最大值 {d.max()} 超过了 14 位"
    return "最大值只有 %d，像是被转成了 8 位" % d.max() if d.max() <= 255 else None


files = sorted(raw.rglob("*.npy"))
items, good, seen = [], [], {}
for f in files:
    rel = f.relative_to(raw).as_posix()
    problem = name_problem(f.name)
    if not problem and f.name in seen:
        problem = f"和 {seen[f.name]} 同名，放到一起会互相覆盖"
    problem = problem or data_problem(f)
    if problem:
        items.append({"id": rel, "text": problem, "checked": True, "required": True})
    else:
        good.append(f.name)
        seen[f.name] = rel
counts = count_by_distance(good)
short = [f"{d} 只有 {n} 个" for d, n in counts.items() if d != "total" and n < a.plan]
with output(task) as out:
    (out / "files.json").write_text(json.dumps([f.relative_to(raw).as_posix() for f in files], ensure_ascii=False), encoding="utf-8")
report(f"共 {len(files)} 个文件，{len(items)} 个有问题，确认后不会进入下一步。"
       + (f"数量不够计划的 {a.plan} 个：{'，'.join(short)}。" if short else ""), items, counts=counts)
