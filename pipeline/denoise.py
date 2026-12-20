"""第 4 步，多帧降噪：把同一个画面的几帧平均起来，再轻微平滑。strength 调大噪声更少，但细节会变模糊。"""
import argparse

import numpy as np
from scipy.ndimage import gaussian_filter

from common import MAX_VALUE, given, inputs, output

p = argparse.ArgumentParser()
p.add_argument("--frames", type=int, required=True)
p.add_argument("--strength", type=float, required=True)
a = p.parse_args()
task = given()
with output(task) as out:
    files = inputs(task)
    for f in files:
        mean = np.load(f, allow_pickle=False)[:a.frames].astype(np.float64).mean(axis=0)
        img = gaussian_filter(mean, a.strength) if a.strength > 0 else mean
        np.save(out / f.name, np.clip(np.rint(img), 0, MAX_VALUE).astype(np.uint16))
    print(f"降噪了 {len(files)} 个，用 {a.frames} 帧，强度 {a.strength}", flush=True)
