"""第 2 步，裁剪：去掉有问题的文件，从中间裁出一块。原始数据不动，几个目录里的文件汇总到一起。"""
import argparse
import json

import numpy as np

from common import DATA, given, output, step_dir

p = argparse.ArgumentParser()
p.add_argument("--size", type=int, required=True)
a = p.parse_args()
task = given()
raw = DATA / "raw" / task["source"]
listed = json.loads((step_dir(task, 1) / "files.json").read_text(encoding="utf-8"))
with output(task) as out:
    for rel in (r for r in listed if r not in set(task["remove"])):
        d = np.load(raw / rel, allow_pickle=False)
        top, left = (d.shape[1] - a.size) // 2, (d.shape[2] - a.size) // 2
        if min(top, left) < 0:
            raise SystemExit(f"{rel} 只有 {d.shape[1]}×{d.shape[2]}，裁不出 {a.size}×{a.size}")
        target = out / rel.rsplit("/", 1)[-1]
        if target.exists():
            raise SystemExit(f"有同名文件：{rel}")
        np.save(target, d[:, top:top + a.size, left:left + a.size])
    print(f"裁剪了 {len(list(out.iterdir()))} 个文件", flush=True)
