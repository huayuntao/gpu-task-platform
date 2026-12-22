"""各步脚本共用的约定。

目录都在 DATA_DIR 下面：raw/名字 是原始数据，只读不写；runs/编号/第几步 是每一步的输出，下一步从这里读。
平台通过 TASK_INPUT 告诉脚本：source 原始目录、run 编号、step 第几步、remove 上一步确认时要去掉的文件。
标注的在 labels/编号 下面，TASK_INPUT 里是 job 编号、dataset 数据版本的位置、digest 清单的哈希、boxes 每张图的框（导出时才有）。
"""
import base64
import contextlib
import hashlib
import io
import json
import os
import shutil
from pathlib import Path

import numpy as np
from PIL import Image

DATA = Path(os.environ.get("DATA_DIR", "run/data"))
TASK_OUT = Path(os.environ.get("TASK_OUTPUT_DIR", "."))
MAX_VALUE = 16383           # 红外相机输出 14 位整数
MAX_REPORT_BYTES = 2_000_000
# 文件名：场景_目标_距离_时段_相机_编号.npy，每一段只能用这里登记的词
NAMING = (("road", "field", "wall"), ("car", "person", "sign"), ("030m", "080m", "150m"), ("day", "night"), ("camA", "camB"))


def given():
    return json.loads(Path(os.environ["TASK_INPUT"]).read_text(encoding="utf-8"))


def step_dir(task, step):
    return DATA / "runs" / str(task["run"]) / str(step)


def name_problem(name):
    """文件名哪里不对，没问题返回 None。"""
    parts = name.removesuffix(".npy").split("_")
    if len(parts) != len(NAMING) + 1:
        return f"文件名应该有 {len(NAMING) + 1} 段"
    for part, words in zip(parts, NAMING):
        if part not in words:
            return f"文件名里的 {part} 不在词库里，这一段只能是 {'、'.join(words)}"
    return None if parts[-1].isdigit() and len(parts[-1]) == 4 else "编号应该是 4 位数字"


def distance(name):
    return name.split("_")[2]


def count_by_distance(names):
    return {"total": len(names), **{d: sum(distance(n) == d for n in names) for d in NAMING[2]}}


def inputs(task):
    """上一步留下的文件，去掉确认时不要的。"""
    files = sorted(step_dir(task, task["step"] - 1).glob("*.npy"))
    return [f for f in files if f.name not in set(task["remove"])]


def dataset(task):
    """要标注的数据版本：目录，和按顺序排好的文件名。清单和发布时不一样就停下。"""
    folder = DATA / task["dataset"]
    manifest = (folder / "manifest.json").read_bytes()
    if hashlib.sha256(manifest).hexdigest() != task["digest"]:
        raise SystemExit(f"ValueError: 数据 {task['dataset']} 的清单和发布时不一样")
    return folder, sorted(n for n in json.loads(manifest) if n.endswith(".npy"))


def label_dir(task, name):
    return DATA / "labels" / str(task["job"]) / name


def output(task):
    return replacing(step_dir(task, task["step"]))


@contextlib.contextmanager
def replacing(final):
    """先写到临时目录，全部写完再换上去：中途失败不会留下半成品，重跑一次就是整个替换。"""
    tmp = final.with_name(f"{final.name}.tmp-{os.getpid()}")
    tmp.mkdir(parents=True)
    try:
        yield tmp
        if final.exists():
            old = final.with_name(tmp.name + "-old")
            final.rename(old)
            shutil.rmtree(old)
        tmp.rename(final)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def link(files, folder):
    """这一步没有改动的文件，用硬链接放过去，不多占磁盘。"""
    for f in files:
        os.link(f, folder / f.name)


def report(summary, items=(), **more):
    """给人确认的清单。checked：默认要不要去掉；required：必须去掉，不能改。"""
    text = json.dumps({"summary": summary, "items": list(items), **more}, ensure_ascii=False)
    if len(text.encode()) > MAX_REPORT_BYTES:
        raise SystemExit("清单太大，平台存不下")      # 宁可这一步失败，也不能让人确认一份不完整的清单
    (TASK_OUT / "report.json").write_text(text, encoding="utf-8")
    print(summary, flush=True)


def metrics(**values):
    (TASK_OUT / "metrics.json").write_text(json.dumps(values), encoding="utf-8")


def gray(img, low, high):
    small = np.asarray(Image.fromarray(img.astype(np.float32)).resize((72, 72), Image.Resampling.BOX))
    return np.clip((small - low) / max(high - low, 1) * 255, 0, 255).astype(np.uint8)


def thumbnail(first, second, change=None):
    """两张图并排，用同样的明暗范围，才能比较。change 是变化图：灰色没变，越亮越热，越暗越冷。"""
    low, high = np.percentile(np.stack([first, second]), [1, 99])
    strip = [gray(first, low, high), gray(second, low, high)]
    if change is not None:
        most = np.abs(change).max()
        strip.append(gray(change, -most, most))
    out = io.BytesIO()
    Image.fromarray(np.hstack(strip)).save(out, "JPEG", quality=85)
    return "data:image/jpeg;base64," + base64.b64encode(out.getvalue()).decode()
