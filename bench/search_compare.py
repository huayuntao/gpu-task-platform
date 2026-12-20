"""提前停止能省多少显卡时间，会不会误停好的那组。平台要先启动，会占用真显卡十几分钟。

1. 搜索 30 组，全部跑完，记下每一轮的清晰度。
2. 用同样的曲线回放“提前停止”的规则：同一批参数、同一批结果，只有规则不同，所以能直接比。
3. 再真的开着提前停止搜索 30 组，看实际效果（参数和第 1 步不同，不能和它直接比快慢）。
"""
import json
import statistics
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from smoke import call, script_id, wait_batch  # noqa: E402

TRIALS, EPOCHS = 30, 30


def search(prune):
    body = {"submitNo": uuid.uuid4().hex, "scriptId": script_id("超分小模型"), "gpuNeed": 1, "metric": "psnr",
            "params": {"width": 32, "depth": 3, "lr": 0.002, "batch": 32, "epochs": EPOCHS},
            "space": {"width": {"values": [8, 16, 32, 64]}, "depth": {"min": 1, "max": 8}, "lr": {"min": 0.0001, "max": 0.05}},
            "trials": TRIALS, "parallel": 1, "minRatio": 0.5, "maxRatio": 1.2,
            "pruneTrials": prune and prune[0], "pruneSteps": prune and prune[1]}
    i = call("member1", "/batches/search", body)[1]["id"]
    d, _ = wait_batch(i, 3600)
    ran = [r for r in d["results"] if r["status"] != "SKIPPED"]
    for r in ran:
        t = call("member1", f"/tasks/{r['taskId']}")[1]["attempts"][0]
        r["seconds"] = span(t["startedAt"], t["endedAt"])
    return d, ran


def span(a, b):
    from datetime import datetime
    return round((datetime.fromisoformat(b) - datetime.fromisoformat(a)).total_seconds(), 1)


def replay(ran, trials, steps):
    """和 EarlyStop.java 同一条规则，每一轮都判断一次。"""
    finished, used, stopped = [], 0, []
    for r in ran:
        curve, best = dict(map(tuple, r["curve"])), -1e9
        for step in sorted(curve):
            best = max(best, curve[step])
            if step >= steps and len(finished) >= trials and best < statistics.median(c[step] for c in finished):
                stopped.append(r["taskId"])
                break
        else:
            finished.append(curve)
        used += step / EPOCHS * r["seconds"]
    return used, stopped


def main():
    d, ran = search(None)
    total = sum(r["seconds"] for r in ran)
    order = sorted(ran, key=lambda r: -r["metrics"]["psnr"])
    out = {"all": {"batch": d["batch"]["id"], "skipped": d["batch"]["skipped"], "gpu_seconds": round(total, 1),
                   "baseline": ran[0]["metrics"], "best": {**json.loads(order[0]["params"]), **order[0]["metrics"]}}, "replay": []}
    for trials, steps in ((5, 5), (5, 10), (10, 10), (10, 20)):
        used, stopped = replay(ran, trials, steps)
        rank = [next(i for i, r in enumerate(order, 1) if r["taskId"] == t) for t in stopped]
        out["replay"].append({"rule": f"跑完 {trials} 组、每组满 {steps} 轮后开始", "stopped": len(stopped),
                              "gpu_seconds": round(used, 1), "saved": f"{1 - used / total:.0%}", "best_rank_stopped": min(rank, default=None)})
    print(json.dumps(out, ensure_ascii=False, indent=1), flush=True)
    d, ran = search((5, 5))
    done = [r for r in ran if r["status"] == "SUCCESS"]
    best = max(done, key=lambda r: r["metrics"]["psnr"])
    out["pruned_run"] = {"batch": d["batch"]["id"], "success": len(done), "pruned": d["batch"]["pruned"], "skipped": d["batch"]["skipped"],
                         "gpu_seconds": round(sum(r["seconds"] for r in ran), 1), "best": {**json.loads(best["params"]), **best["metrics"]}}
    text = json.dumps(out, ensure_ascii=False, indent=1)
    Path(__file__).with_name("results").joinpath("search.json").write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
