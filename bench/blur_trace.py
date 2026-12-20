"""模拟演练：新模型变模糊了，能不能从实验记录里查出原因。平台要先启动，会占用真显卡几分钟。

1. 同一份模拟的原始数据，用两种降噪强度各做一版；评测数据另外生成，两次训练都用同一份。
2. 两版数据各训练 3 次（只换随机种子），看变差的幅度是不是比随机波动大。
3. 对比一次、倒查一次，看平台给出的是什么。
"""
import json
import statistics
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from smoke import call, label, make_raw, process, script_id, wait_batch  # noqa: E402

SEEDS, EPOCHS = [0, 1, 2], 15


def dataset(name, raw, truth, strength):
    d, _ = process("member1", name, raw, truth, {"多帧降噪": {"strength": strength}})
    return label(d["dataset"])


def main():
    tag = uuid.uuid4().hex[:6]
    train_raw, eval_raw = f"train-{tag}", f"eval-{tag}"
    truth, eval_truth = make_raw(train_raw, 240, seed=1), make_raw(eval_raw, 96, seed=99)
    versions = [dataset("红外训练", train_raw, truth, s) for s in (0.4, 2.0)]
    fixed = dataset("红外评测", eval_raw, eval_truth, 0)
    batch = call("member1", "/batches", {"submitNo": uuid.uuid4().hex, "scriptId": script_id("红外超分"), "gpuNeed": 1,
                                         "params": {"data": versions, "eval": fixed, "seed": SEEDS, "epochs": EPOCHS}})[1]["id"]
    rows, _ = wait_batch(batch, 1800)
    by = {v: [r for r in rows["results"] if json.loads(r["params"])["data"] == v] for v in versions}
    table = {}
    for name in ("psnr", "psnr@030m", "psnr@080m", "psnr@150m", "own_psnr", "bicubic_psnr"):
        a, b = ([r["metrics"][name] for r in by[v]] for v in versions)
        table[name] = {"before": a, "after": b, "change": round(statistics.mean(b) - statistics.mean(a), 2),
                       "spread": round(max(max(x) - min(x) for x in (a, b)), 2)}
        print(f"{name:14} {statistics.mean(a):6.2f} → {statistics.mean(b):6.2f}  变化 {table[name]['change']:+.2f}  换种子的波动 {table[name]['spread']:.2f}", flush=True)
    a, b = (by[v][0]["taskId"] for v in versions)
    diff = call("member1", f"/experiments/compare?a={a}&b={b}")[1]["diff"]
    traced = call("member1", f"/experiments/{b}")[1]["dataChanges"][0]["diff"]
    for title, d in (("对比两次训练", diff), ("只看新的这次，倒查它的数据", traced)):
        print(title, *(f"  {c['part']} | {c['name']}：{c['a']} → {c['b']}" for c in d["changes"]), f"  代码改动 {len(d['code'])} 处", sep="\n", flush=True)
    out = Path(__file__).parent / "results" / "blur.json"
    out.write_text(json.dumps({"versions": versions, "eval": fixed, "tasks": [a, b], "metrics": table, "compare": diff, "trace": traced},
                              ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
