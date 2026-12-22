"""导出标注：全部审核通过后，把图和框放进一个新目录，发布成新的数据版本。

图用硬链接，不多占磁盘；发布过的文件是只读的，不会被改。labels.json 也写进清单，框被改过同样能发现。
"""
import hashlib
import json

from common import dataset, given, label_dir, link, metrics, replacing, report

task = given()
folder, names = dataset(task)
if len(task["boxes"]) != len(names):
    raise SystemExit(f"ValueError: 有 {len(names)} 张图，但有 {len(task['boxes'])} 个框")
labels = json.dumps(dict(zip(names, task["boxes"])), indent=0).encode()
with replacing(label_dir(task, "data")) as out:
    link([folder / n for n in names], out)
    (out / "labels.json").write_bytes(labels)
    (out / "labels.json").chmod(0o444)
    hashes = {n: h for n, h in json.loads((folder / "manifest.json").read_text()).items() if n.endswith(".npy")}
    text = json.dumps({**hashes, "labels.json": hashlib.sha256(labels).hexdigest()}, indent=0, sort_keys=True).encode()
    (out / "manifest.json").write_bytes(text)
found = sum(b is not None for b in task["boxes"])
metrics(images=len(names), found=found)
report(f"导出了 {len(names)} 张图的标注，{found} 张有目标", counts={"total": len(names), "有目标": found}, digest=hashlib.sha256(text).hexdigest())
