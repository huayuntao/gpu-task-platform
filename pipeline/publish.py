"""第 6 步，发布：复制一份定稿，写清单。清单里有每个文件的 SHA-256，训练前核对，数据被改过就能发现。"""
import hashlib
import json
import shutil

from common import count_by_distance, given, inputs, metrics, output, report

task = given()
files = inputs(task)
with output(task) as out:
    hashes = {}
    for f in files:
        shutil.copyfile(f, out / f.name)            # 这里不用硬链接，之前的步骤重跑也不会影响已经发布的
        (out / f.name).chmod(0o444)
        hashes[f.name] = hashlib.sha256(f.read_bytes()).hexdigest()
    text = json.dumps(hashes, indent=0, sort_keys=True).encode()
    (out / "manifest.json").write_bytes(text)
counts = count_by_distance([f.name for f in files])
metrics(**counts)
report(f"发布了 {len(files)} 个文件", counts=counts, digest=hashlib.sha256(text).hexdigest())
