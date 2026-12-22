"""在真实环境走一遍：提交 → 领取 → 上显卡执行 → 保存结果。要先 scripts/serve.sh start。
加参数 data 只检查数据处理、标注和实验记录。"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PORTS = [8070, 8071]      # 连不上时换另一份平台
SEED = json.loads((ROOT / "run" / "seed.json").read_text(encoding="utf-8"))
TOKENS = {u["name"]: u["token"] for u in SEED["users"]}
TASK_PYTHON = SEED["scripts"][0]["command"][0]


def call(user, path, body=None, raw=False):
    headers = {"Authorization": "Bearer " + TOKENS[user], "Content-Type": "application/json"}
    for i, port in enumerate(PORTS):
        req = urllib.request.Request(f"http://127.0.0.1:{port}/api{path}", headers=headers,
                                     data=None if body is None else json.dumps(body).encode())
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                data = r.read()
                return r.status, data if raw else json.loads(data) if data else None
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())
        except OSError:
            if i == len(PORTS) - 1:
                raise


def submit(user, no=None, **params):
    script = call(user, "/scripts")[1][0]["id"]
    return call(user, "/tasks", {"submitNo": no or uuid.uuid4().hex, "scriptId": script, "params": params, "gpuNeed": 1})


def wait(user, task_id, statuses=("SUCCESS", "FAILED"), timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        detail = call(user, f"/tasks/{task_id}")[1]
        if detail["task"]["status"] in statuses:
            return detail
        time.sleep(0.5)
    raise SystemExit(f"任务 {task_id} 在 {timeout} 秒内没有变成 {statuses}")


def wait_notice(user, task_id, text, timeout=20, batch_id=None, run_id=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        key, value = ("batchId", batch_id) if batch_id else ("runId", run_id) if run_id else ("taskId", task_id)
        if any(n[key] == value and text in n["text"] for n in call(user, "/notices")[1]):
            return True
        time.sleep(0.3)
    return False


def check(name, ok):
    print("通过" if ok else "失败", name, flush=True)
    if not ok:
        raise SystemExit(1)


def main():
    no = uuid.uuid4().hex
    first, again = submit("member1", no, epochs=3)[1], submit("member1", no, epochs=3)[1]
    check("同一个提交编号只生成一个任务", first["id"] == again["id"])
    check("编号相同、参数不同会被拒绝", submit("member1", no, epochs=4)[0] == 409)
    oom = submit("member1", mode="oom")[1]["id"]
    missing = submit("member2", mode="missing_file")[1]["id"]
    extra = submit("member2")[1]["id"]
    check("可以取消等待中的任务", call("member2", f"/tasks/{extra}/cancel", {})[0] == 200)
    check("看不到别人的任务", call("member2", f"/tasks/{oom}")[0] == 404)

    done = wait("member1", first["id"])
    log = done["attempts"][0]["logTail"]
    check("正常任务成功，而且用的是显卡", done["task"]["status"] == "SUCCESS" and "设备 cuda" in log and "训练完成" in log)
    check("显存不足：失败，日志里有原因", "out of memory" in wait("member1", oom)["attempts"][0]["logTail"])
    check("文件不存在：失败，日志里有原因", "FileNotFoundError" in wait("member2", missing)["attempts"][0]["logTail"])

    call("member1", f"/tasks/{oom}/retry", {})
    again = wait("member1", oom)
    check("重跑后保留两次执行记录", [a["attempt"] for a in again["attempts"]] == [2, 1])
    check("站内通知里有失败原因", wait_notice("member1", oom, "显存不够"))
    batch()
    search()
    source, truth, base = pipeline()
    experiment(source, truth, base)
    labeling(base)


def script_id(name):
    return next(s["id"] for s in call("member1", "/scripts")[1] if s["name"] == name)


def wait_batch(i, timeout):
    """等整批（或整次搜索）结束，途中记下同时在跑和排队的最多有几个。"""
    deadline, most = time.time() + timeout, 0
    while time.time() < deadline:
        d = call("member1", f"/batches/{i}")[1]
        active = d["batch"]["waiting"] + d["batch"]["running"]
        most = max(most, active)
        if active == 0 and d["batch"]["searchStatus"] != "RUNNING":
            return d, most
        time.sleep(0.5)
    raise SystemExit(f"第 {i} 批在 {timeout} 秒内没有结束")


def batch():
    """一批 4 个：批大小 65536 放不进显存，这两个会失败；另外两个应该不受影响。"""
    body = {"submitNo": uuid.uuid4().hex, "scriptId": script_id("超分小模型"), "gpuNeed": 1,
            "params": {"width": [8, 16], "batch": [16, 65536], "epochs": 2}}
    i, again = call("member1", "/batches", body)[1]["id"], call("member1", "/batches", body)[1]["id"]
    d, _ = wait_batch(i, 180)
    done = [r for r in d["results"] if r["status"] == "SUCCESS"]
    check("一次提交 4 组参数，重复提交不会多出一批", i == again and d["batch"]["total"] == 4)
    check("两个显存不足的失败了，另外两个照样有指标和名次", d["batch"]["failed"] == 2 and len(done) == 2
          and all(r["ranks"] and r["metrics"]["psnr"] > 15 for r in done))
    check("整批只通知一次", wait_notice("member1", None, f"第 {i} 批", batch_id=i)
          and sum(n["batchId"] == i for n in call("member1", "/notices")[1]) == 1)


def search():
    """自动搜索 8 组：真的用 Optuna 推荐，资源超出基准 0.5～1.2 倍的跳过，落后的提前停止。"""
    body = {"submitNo": uuid.uuid4().hex, "scriptId": script_id("超分小模型"), "gpuNeed": 1,
            "params": {"width": 16, "depth": 2, "lr": 0.002, "batch": 16, "epochs": 12},
            "space": {"width": {"values": [8, 16, 32]}, "depth": {"min": 1, "max": 6}, "lr": {"min": 0.00001, "max": 0.1}},
            "metric": "psnr", "trials": 8, "parallel": 1, "minRatio": 0.5, "maxRatio": 1.2, "pruneTrials": 3, "pruneSteps": 2}
    i = call("member1", "/batches/search", body)[1]["id"]
    d, most = wait_batch(i, 300)
    b, rows = d["batch"], d["results"]
    ran, skipped = [r for r in rows if r["status"] != "SKIPPED"], [r for r in rows if r["status"] == "SKIPPED"]
    print("  ", {k: b[k] for k in ("total", "success", "pruned", "skipped", "failed")}, d["search"]["note"] or "", flush=True)
    check("搜索跑满 8 组，跳过的另算，同时只有 1 组", len(ran) == 8 and b["total"] == 8 + len(skipped) and most == 1)
    base = rows[0]["metrics"]["params_k"]
    check("跑过的资源都在基准的 0.5～1.2 倍以内", all(0.5 <= r["metrics"]["params_k"] / base <= 1.2 for r in ran if r["metrics"]))
    check("每一组的中间指标都有，跳过和提前停止的写了原因", all(len(r["curve"]) == 12 for r in ran if r["status"] == "SUCCESS")
          and all(r["note"] for r in rows if r["status"] in ("SKIPPED", "PRUNED")))
    check("搜索结束只通知一次", wait_notice("member1", None, "搜索结束", batch_id=i)
          and sum(n["batchId"] == i for n in call("member1", "/notices")[1]) == 1)


def make_raw(name, n, seed=1):
    """生成模拟的原始数据，返回正确答案：哪些是坏文件，哪些在动。"""
    data = ROOT / "run" / "data"
    subprocess.run([TASK_PYTHON, ROOT / "pipeline" / "make_raw.py", name, "--n", str(n), "--seed", str(seed)],
                   env={**os.environ, "DATA_DIR": str(data)}, check=True)
    return json.loads((data / "truth" / f"{name}.json").read_text(encoding="utf-8"))


def process(user, name, source, truth, params=None, timeout=300):
    """把一份数据从登记走到发布，像人一样确认：坏文件和在动的都按正确答案去掉。返回处理详情和每一步的清单。"""
    pid = call(user, "/pipelines")[1][0]["id"]
    status, run = call(user, "/runs", {"submitNo": uuid.uuid4().hex, "pipelineId": pid, "name": name, "source": source, "params": params or {}})
    assert status == 200, run
    reports, deadline = {}, time.time() + timeout
    while time.time() < deadline:
        d = call(user, f"/runs/{run['id']}")[1]
        step, state = d["run"]["step"], d["run"]["status"]
        if state == "CONFIRMING":
            items = call(user, f"/runs/{run['id']}/steps/{step}/report")[1]
            reports[step] = items
            remove = {1: [i["id"] for i in items["items"]], 3: [i["id"] for i in items["items"] if i["id"] in truth["moving"]]}.get(step, [])
            assert call(user, f"/runs/{run['id']}/confirm", {"step": step, "remove": remove})[0] == 200
        if state == "DONE":
            return d, reports
        if any(t["status"] == "FAILED" for t in d["tasks"]):
            raise SystemExit(f"第 {step} 步失败：{d['tasks'][-1]}")
        time.sleep(0.5)
    raise SystemExit("数据处理超时")


def pipeline():
    """数据处理流水线：用一块显卡也没有的时间照样能跑，坏文件都能找出来，同名数据版本号往上加。"""
    source = "smoke-" + uuid.uuid4().hex[:8]
    truth = make_raw(source, 72)
    gpu = submit("member1", epochs=50)[1]["id"]                 # 显卡被训练占着
    d, reports = process("member1", "冒烟数据", source, truth)
    check("坏文件全部找到，没有冤枉好的", sorted(i["id"] for i in reports[1]["items"]) == sorted(truth["bad"]))
    check("六步自动接着做，处理数据不占显卡", [t["status"] for t in d["tasks"]] == ["SUCCESS"] * 6)
    call("member1", f"/tasks/{gpu}/cancel", {})
    folder = ROOT / "run" / "data" / d["dataset"]["path"]
    counts, files = json.loads(d["dataset"]["counts"]), {f.name for f in folder.glob("*.npy")}
    check("发布的数量对得上，在动的都不在里面", counts["total"] == len(files) and not files & set(truth["moving"]))
    again, _ = process("member1", "冒烟数据", source, truth)
    check("同一份数据、同样的参数，再做一次得到同样的内容，版本号加 1", again["dataset"]["digest"] == d["dataset"]["digest"]
          and again["dataset"]["version"] == d["dataset"]["version"] + 1)
    check("等人确认和发布都有通知", wait_notice("member1", None, "已发布", run_id=again["run"]["id"]))
    return source, truth, again["dataset"]


def label(dataset):
    return f"{dataset['name']} v{dataset['version']}"


def experiment(source, truth, base):
    """实验记录：用两版数据各训练一次，对比能说出只改了降噪强度；数据被改过就拒绝训练。"""
    blurry, _ = process("member1", base["name"], source, truth, {"多帧降噪": {"strength": 2.0}})
    sid = script_id("红外超分")
    train = lambda data: call("member1", "/tasks", {"submitNo": uuid.uuid4().hex, "scriptId": sid, "gpuNeed": 1,
                                                    "params": {"data": data, "eval": label(base), "epochs": 3}})
    a, b = train(label(base))[1]["id"], train(label(blurry["dataset"]))[1]["id"]
    good = wait("member1", a), wait("member1", b)
    check("能用数据版本训练，指标按距离分开", all({"psnr@030m", "psnr@080m", "psnr@150m"} <= json.loads(d["attempts"][0]["metrics"] or "{}").keys() for d in good))
    diff = call("member1", f"/experiments/compare?a={a}&b={b}")[1]["diff"]
    strength = {"part": f"数据 {base['name']}：多帧降噪", "name": "strength", "a": "0.4", "b": "2"}
    check("对比两次训练：只有数据不同，是降噪强度改了", diff["code"] == [] and [c for c in diff["changes"] if c["part"] != "参数"] == [strength])
    traced = call("member1", f"/experiments/{b}")[1]["dataChanges"][0]
    check("从结果倒着查，也能查到这一步", strength in traced["diff"]["changes"])
    check("不存在的数据版本不能提交", train(base["name"] + " v999")[0] == 400)
    file = sorted((ROOT / "run" / "data" / blurry["dataset"]["path"]).glob("*.npy"))[0]
    original = file.read_bytes()
    file.chmod(0o644)
    file.write_bytes(original[:-2] + b"\0\1")
    d = wait("member1", train(label(blurry["dataset"]))[1]["id"])
    file.write_bytes(original)
    file.chmod(0o444)
    check("发布后的数据被改过，训练会拒绝", d["task"]["status"] == "FAILED" and "和发布时不一样" in d["attempts"][0]["logTail"])


def labeling(base):
    """标注：两个人互相审核，全部通过后发布成新版本，用它训练，还能查到是在哪个版本上标的。"""
    job = call("member1", "/label/jobs", {"submitNo": uuid.uuid4().hex, "name": "冒烟标注", "dataset": label(base), "clipSize": 20})[1]["id"]
    state = lambda: next(j for j in call("member1", "/label/jobs")[1] if j["id"] == job)
    claim = lambda user, review: call(user, f"/label/jobs/{job}/claim?review={str(review).lower()}", {})[1]
    until = time.time() + 60
    while state()["status"] == "PREPARING" and time.time() < until:
        time.sleep(0.5)
    first = claim("member1", False)
    check("模型先画好了框，页面能看到图", sum(b is not None for b in first["boxes"]) >= 15
          and call("member1", f"/label/clips/{first['clip']['id']}/images/{first['clip']['fromNo']}", raw=True)[1][:2] == b"\xff\xd8")
    click = lambda: call("member1", f"/label/clips/{first['clip']['id']}/predict", {"no": first["clip"]["fromNo"], "x": 64, "y": 64})
    until = time.time() + 120
    while click()[0] != 200 and time.time() < until:
        time.sleep(1)
    check("有人开始标，推理服务自己开起来，点一下能画框", click()[0] == 200)
    first["boxes"][0] = [1, 2, 30, 40]
    call("member1", f"/label/clips/{first['clip']['id']}/submit", {"version": first["clip"]["version"], "boxes": first["boxes"]})
    check("不能审核自己标的", claim("member1", True) is None)
    for _ in range(20):
        for user in ("member1", "member2"):
            for review in (True, False):
                got = claim(user, review)
                if got and "clip" in got:
                    c = got["clip"]
                    call(user, f"/label/clips/{c['id']}/{'accept' if review else 'submit'}", {"version": c["version"], "boxes": got["boxes"]})
        if state()["status"] in ("PUBLISHING", "DONE"):
            break
    until = time.time() + 60
    while state()["status"] != "DONE" and time.time() < until:
        time.sleep(0.5)
    new = next(d for d in call("member1", "/datasets")[1] if d["labelJobId"] == job)
    saved = json.loads((ROOT / "run" / "data" / new["path"] / "labels.json").read_text())
    check("全部通过后自动发布，改过的框在里面", new["parentId"] == base["id"] and [1, 2, 30, 40] in saved.values()
          and json.loads(new["counts"])["total"] == json.loads(base["counts"])["total"])
    t = call("member1", "/tasks", {"submitNo": uuid.uuid4().hex, "scriptId": script_id("红外超分"), "gpuNeed": 1,
                                   "params": {"data": label(new), "eval": label(base), "epochs": 2}})[1]["id"]
    check("新版本能用来训练（和推理服务抢卡，要等它退掉）", wait("member1", t, timeout=500)["task"]["status"] == "SUCCESS")
    steps = [s["name"] for s in call("member1", f"/experiments/{t}")[1]["experiment"]["data"][0]["steps"]]
    check("倒查能看到处理的每一步，最后是标注", steps[-1] == "标注" and "多帧降噪" in steps)


if __name__ == "__main__":
    if sys.argv[1:] == ["data"]:        # 只走数据处理、标注和实验记录
        source, truth, base = pipeline()
        experiment(source, truth, base)
        labeling(base)
    else:
        main()
