"""生成一份模拟的红外原始数据（不是真实拍摄的），并故意放进坏文件和会动的画面。
python pipeline/make_raw.py demo-a --n 120 --seed 1      写到 DATA_DIR/raw/demo-a，正确答案写到 DATA_DIR/truth/demo-a.json
"""
import argparse
import itertools
import json
import random

import numpy as np
from scipy.ndimage import gaussian_filter

from common import DATA, MAX_VALUE, NAMING

SIZE, FRAMES, NOISE = 160, 8, 60
y, x = np.mgrid[0:SIZE, 0:SIZE]


def scene(r, far):
    """背景是缓慢变化的温度，加上条纹（像栏杆、砖缝），越远条纹越密。"""
    img = 6000 + gaussian_filter(r.normal(size=(SIZE, SIZE)), 25) * 25000
    angle, period = r.uniform(0, np.pi), 14 / far * r.uniform(0.8, 1.2)
    stripes = np.sin(2 * np.pi * (x * np.cos(angle) + y * np.sin(angle)) / period) > 0.3
    return img + stripes * r.uniform(150, 350)


def target(r, kind, far, cx, cy):
    """发热的目标，越远越小。返回要加到背景上的温度。"""
    s = 34 / far
    if kind == "car":
        body = (abs(x - cx) < s) & (abs(y - cy) < s / 2)
        return body * 900 + ((x - cx + s / 2) ** 2 + (y - cy) ** 2 < (s / 3) ** 2) * 1500
    if kind == "person":
        return (((x - cx) / (s / 3)) ** 2 + ((y - cy) / s) ** 2 < 1) * 1600
    inside = (abs(x - cx) < s / 2) & (abs(y - cy) < s / 2)
    return inside * (700 + 900 * (np.floor((x - cx) / max(s / 6, 1)) % 2 == 0))


def sequence(r, name, moving):
    kind, far = name.split("_")[1], {"030m": 1, "080m": 1.7, "150m": 2.6}[name.split("_")[2]]
    back, (cx, cy) = scene(r, far), r.uniform(60, 100, 2)
    speed = r.uniform(0.15, 2.5) if moving else 0               # 有的动得很慢，自动判断容易漏掉
    warming = 0 if moving or r.random() > 0.08 else 500         # 有的没动，只是越来越热，自动判断容易当成在动
    column = r.normal(size=SIZE) * 15                           # 相机自带的竖条纹
    frames = [back + target(r, kind, far, cx + speed * t, cy) * (1 + warming * t / FRAMES / 1500) + column
              + r.normal(size=(SIZE, SIZE)) * NOISE for t in range(FRAMES)]
    return np.clip(np.stack(frames), 0, MAX_VALUE).astype(np.uint16)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("name")
    p.add_argument("--n", type=int, default=120)
    p.add_argument("--seed", type=int, default=1)
    a = p.parse_args()
    out = DATA / "raw" / a.name
    out.mkdir(parents=True)                                     # 已经有了就报错，不覆盖
    r, pick = np.random.default_rng(a.seed), random.Random(a.seed)
    combos = list(itertools.product(*NAMING))
    pick.shuffle(combos)
    truth = {"moving": [], "bad": {}}
    names = []
    for i in range(a.n):
        name = "_".join(combos[i % len(combos)]) + f"_{i + 1:04d}.npy"
        folder = out / f"batch{i % 3 + 1}"                      # 分几次拍的，放在几个目录里
        folder.mkdir(exist_ok=True)
        moving = r.random() < 0.2
        np.save(folder / name, sequence(r, name, moving))
        names.append(folder / name)
        if moving:
            truth["moving"].append(name)

    def bad(i, reason, rename=None, change=None):
        path, data = names[i], np.load(names[i])
        path.unlink()
        path = path.with_name(rename) if rename else path
        np.save(path, change(data) if change else data)
        truth["bad"][path.relative_to(out).as_posix()] = reason

    bad(5, "命名", rename="road_car_80m_day_camA_0006.npy")                 # 距离没写成三位
    bad(17, "命名", rename="field-person-150m-night-camB-0018.npy")
    bad(29, "数值范围", change=lambda d: (d // 64).astype(np.uint8))        # 存成了 8 位
    bad(41, "数值范围", change=lambda d: d.astype(np.uint16) // 64)         # 类型对，但数值只剩 0～255
    bad(53, "数值范围", change=lambda d: np.zeros_like(d))                  # 全黑
    bad(65, "打不开", change=lambda d: d)
    names[65].write_bytes(names[65].read_bytes()[:5000])                    # 没传完
    for i in (70, 71):                                                      # 不同目录里有同名文件
        copy = out / "batch3" / names[i].name
        copy = copy if copy != names[i] else out / "batch1" / names[i].name
        np.save(copy, sequence(r, names[i].name, False))
        truth["bad"][max(copy, names[i]).relative_to(out).as_posix()] = "同名"
    gone = {names[i].name for i in (5, 17, 29, 41, 53, 65, 71)}             # 这几个不会留到判断运动那一步
    truth["moving"] = [m for m in truth["moving"] if m not in gone]
    (DATA / "truth").mkdir(exist_ok=True)
    (DATA / "truth" / f"{a.name}.json").write_text(json.dumps(truth, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"{out}：{len(list(out.rglob('*.npy')))} 个文件，坏文件 {len(truth['bad'])} 个，会动的 {len(truth['moving'])} 个")


if __name__ == "__main__":
    main()
