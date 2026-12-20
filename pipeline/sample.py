"""第 5 步，抽查：每个距离抽几个，把降噪前后的图放在一起给人看，并算出噪声和清晰度的变化。"""
import argparse
import random

import numpy as np

from common import NAMING, distance, given, inputs, link, metrics, output, report, step_dir, thumbnail

p = argparse.ArgumentParser()
p.add_argument("--samples", type=int, required=True, help="每个距离抽几个")
a = p.parse_args()
task = given()


def noise(img):
    """相邻像素差的中位数，大部分地方是平的，所以它反映噪声。"""
    return float(np.median(np.abs(np.diff(img.astype(np.float64), axis=1))) / 0.954)


def edges(img):
    """边缘有多陡：取变化最大的 1%。"""
    gy, gx = np.gradient(img.astype(np.float64))
    return float(np.percentile(np.hypot(gx, gy), 99))


files = inputs(task)
pick, items, rows = random.Random(0), [], []
for d in NAMING[2]:
    same = [f for f in files if distance(f.name) == d]
    for f in sorted(pick.sample(same, min(a.samples, len(same)))):
        frames, after = np.load(step_dir(task, 3) / f.name, allow_pickle=False), np.load(f, allow_pickle=False)
        row = noise(frames[0]), noise(after), edges(after) / edges(frames.mean(axis=0))
        rows.append(row)
        items.append({"id": f.name, "text": f"噪声 {row[0]:.0f} → {row[1]:.0f}，边缘保留 {row[2]:.0%}", "checked": False,
                      "image": thumbnail(frames[0], after)})
before, after, kept = np.mean(rows, axis=0)
metrics(noise_before=round(before, 1), noise_after=round(after, 1), edges_kept=round(kept, 3))
with output(task) as out:
    link(files, out)
report(f"抽查 {len(items)} 个：噪声平均从 {before:.0f} 降到 {after:.0f}，边缘保留 {kept:.0%}。左边是降噪前，右边是降噪后。"
       "个别不合格的勾上去掉；整体不合格就取消这次处理，调整参数重新开始。", items)
