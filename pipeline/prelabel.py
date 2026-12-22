"""预标注：标注之前先由程序画一遍框，人只改不对的。同时把每张图转成 JPEG，给标注页面看。

现在用的是亮点检测：红外图里发热的目标比周围亮，减掉缓慢变化的背景，最突出的一块就是目标。
"""
import numpy as np
from PIL import Image
from scipy.ndimage import find_objects, gaussian_filter, label, sum_labels

from common import dataset, given, label_dir, metrics, replacing, report

MODEL = "亮点检测"


def find(img):
    """返回 [左, 上, 右, 下]，没有明显的目标就是 None。"""
    diff = gaussian_filter(img, 1.0) - gaussian_filter(img, 16)
    middle = np.median(diff)
    spread = 1.4826 * np.median(np.abs(diff - middle))
    parts, n = label(diff > middle + 5 * spread)
    if n == 0:
        return None
    heat = sum_labels(diff - middle, parts, range(1, n + 1))
    rows, cols = find_objects(parts)[int(np.argmax(heat))]
    return [cols.start, rows.start, cols.stop, rows.stop]


def preview(img):
    low, high = np.percentile(img, [1, 99.8])
    return Image.fromarray(np.clip((img - low) / max(high - low, 1) * 255, 0, 255).astype(np.uint8))


def main():
    task = given()
    folder, names = dataset(task)
    boxes, shapes = [], set()
    with replacing(label_dir(task, "preview")) as out:
        for i, name in enumerate(names):
            img = np.load(folder / name, allow_pickle=False).astype(np.float32)
            shapes.add(img.shape)
            boxes.append(find(img))
            preview(img).save(out / f"{i:06d}.jpg", quality=90)
            if i % 100 == 99:
                print(f"{i + 1}/{len(names)}", flush=True)
    if len(shapes) != 1:
        raise SystemExit(f"ValueError: 图的大小不一样，不能一起标：{sorted(shapes)}")
    height, width = shapes.pop()
    found = sum(b is not None for b in boxes)
    metrics(images=len(names), found=found)
    report(f"{len(names)} 张图，{found} 张找到了目标", width=width, height=height, model=MODEL, boxes=boxes)


if __name__ == "__main__":
    main()
