"""第 3 步，判断有没有运动：多帧降噪要求画面不动，所以要先把会动的挑出来。

比较开头两帧和最后两帧，变化比噪声大很多就认为在动。动得很慢的可能漏掉，没动但温度变了的会误判，所以要人看一遍。
"""
import argparse

import numpy as np
from scipy.ndimage import gaussian_filter

from common import given, inputs, link, output, report, thumbnail

MAX_IMAGES = 120

p = argparse.ArgumentParser()
p.add_argument("--threshold", type=float, required=True, help="变化是噪声的多少倍算在动")
a = p.parse_args()
task = given()


def change(d):
    """首尾的变化图，以及最大的变化是噪声的多少倍。"""
    d = d.astype(np.float64)
    diff = d[-2:].mean(axis=0) - d[:2].mean(axis=0)
    diff = gaussian_filter(diff - np.median(diff), 1)
    noise = np.median(np.abs(diff - np.median(diff))) * 1.4826      # 用中位数估计噪声，不受目标影响
    return diff, float(np.abs(diff).max() / max(noise, 1e-6))


files = inputs(task)
rows = []
for f in files:
    d = np.load(f, allow_pickle=False)
    diff, score = change(d)
    if score > a.threshold * 0.6:           # 远低于阈值的不列，人不用每个都看
        rows.append((score, f.name, d[0], d[-1], diff))
rows.sort(key=lambda r: -r[0])
items = [{"id": name, "text": f"变化是噪声的 {score:.1f} 倍", "checked": score > a.threshold,
          **({"image": thumbnail(first, last, diff)} if i < MAX_IMAGES else {})}
         for i, (score, name, first, last, diff) in enumerate(rows)]
with output(task) as out:
    link(files, out)
moving = sum(i["checked"] for i in items)
report(f"{len(files)} 个里有 {moving} 个像是在动，默认去掉；另有 {len(items) - moving} 个接近界线，请看图确认。"
       "三块依次是第一帧、最后一帧、变化：在动的边缘一亮一暗，只是变热的整块变亮。", items)
