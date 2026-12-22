"""标注压测。结果追加到 bench/results/label.jsonl。

python bench/label.py flow --people 200 --clips 1000     领取、保存、提交、审核，中间不停顿，直到全部标完；最后核对有没有出错
python bench/label.py click --people 50 --seconds 40     标注员看图、点模型画框，每次之间会停几秒
python bench/label.py draw --people 64 --seconds 15      特征都已经算好，只比画框
公用：--model <SAM2.1 目录> 用真实模型，不填就是假的（睡 77 毫秒 + 5 毫秒 + 每个 1 毫秒）；--set PREDICT_BATCH=1 改平台参数；--cache 改推理服务留几张图；
--replicas 2 开两份推理服务（只有一张真实显卡，开两份只能用假模型）
"""
import argparse
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from collections import Counter, defaultdict
from contextlib import ExitStack
from pathlib import Path

from common import CPUS, PORT, ROOT, HttpError, Platform, mysql, percentile, throttled, throttled_share

SIZE = 128
PER_CLIP = 20


def make_job(clips, images_in):
    """直接在数据库里建好一次标注，跳过预标注。images_in：要真实的图就画到这个目录里，每张中间有一块亮的。"""
    boxes = json.dumps([[40, 40, 80, 80]] * PER_CLIP)
    mysql("INSERT INTO app_user (name, role, token_hash, max_gpu) VALUES ('owner', 'MEMBER', REPEAT('0', 64), 1);"
          "INSERT INTO script (name, description, command, params, metrics, gpu) VALUES ('导出标注', '', '[\"x\"]', '{}', '{}', 0);")
    owner = mysql("SELECT id FROM app_user WHERE name = 'owner'")[0][0]
    mysql(f"INSERT INTO pipeline_run (user_id, submit_no, name, source, steps, decisions) VALUES ({owner}, 'b', '压测', 'b', '[]', '{{}}');"
          f"INSERT INTO dataset_version (name, version, run_id, path, counts, digest) SELECT '压测', 1, MAX(id), 'x', '{{}}', REPEAT('0', 64) FROM pipeline_run;")
    mysql(f"INSERT INTO label_job (user_id, submit_no, name, dataset_id, images, clip_size, total, status, width, height, model)"
          f" SELECT {owner}, 'b', '压测标注', MAX(id), {clips * PER_CLIP}, {PER_CLIP}, {clips}, 'LABELING', {SIZE}, {SIZE}, 'x' FROM dataset_version;")
    job = int(mysql("SELECT MAX(id) FROM label_job")[0][0])
    rows = ",".join(f"({job}, {i + 1}, {i * PER_CLIP}, {(i + 1) * PER_CLIP}, 'WAITING')" for i in range(clips))
    mysql(f"INSERT INTO label_clip (job_id, seq, from_no, to_no, status) VALUES {rows};"
          f"INSERT INTO label_result (clip_id, round, source, boxes) SELECT id, 0, 'MODEL', '{boxes}' FROM label_clip;")
    if images_in:
        import numpy as np
        from PIL import Image
        folder = Path(images_in, "labels", str(job), "preview")
        folder.mkdir(parents=True)
        noise = np.random.default_rng(0).normal(90, 6, (64, SIZE, SIZE))
        for i in range(clips * PER_CLIP):
            img = noise[i % 64].copy()
            img[40:80, 40:80] += 110
            Image.fromarray(img.clip(0, 255).astype(np.uint8)).save(folder / f"{i:06d}.jpg", quality=90)
    return job


class Crowd:
    """一群标注员，每人一个线程。"""

    def __init__(self, platform, job, seconds, seed):
        self.platform, self.job, self.seed = platform, job, seed
        self.end = time.time() + seconds
        self.lock = threading.Lock()
        self.took = defaultdict(list)           # 接口 → 每次用了几毫秒
        self.refused = Counter()                # 点模型时没拿到框的各种原因
        self.held = defaultdict(list)           # 段 → [(谁, 拿到, 交出)]，用来查有没有同时在两个人手里
        self.accepted, self.saved, self.errors = Counter(), {}, []

    def timed(self, name, api, path, body=None):
        begin = time.perf_counter()
        try:
            return api.call(path, body)
        finally:
            with self.lock:
                self.took[name].append((time.perf_counter() - begin) * 1000)

    def run(self, people, act):
        def one(i):
            api, rng = self.platform.api(f"p{i}", i), random.Random(self.seed * 1000 + i)
            try:
                act(self, api, i, rng)
            except Exception as e:              # 一个人出错不能悄悄少一个人
                with self.lock:
                    self.errors.append(repr(e))
        threads = [threading.Thread(target=one, args=(i,)) for i in range(people)]
        begin = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.seconds = time.time() - begin

    def claim(self, api, review):
        return self.timed("claim", api, f"/api/label/jobs/{self.job}/claim?review={'true' if review else 'false'}", {})

    def hand_in(self, name, api, i, clip, since, body):
        until = time.time()                     # 发出去之前记时间：平台处理完、回答还没到的时候，别人就可能领到了
        self.timed(name, api, f"/api/label/clips/{clip['id']}/{name}", body)
        with self.lock:
            self.held[clip["id"]].append((i, since, until))


def flow(crowd, api, i, rng):
    """标一段，或者审核一段，直到全部通过。一成会被退回。"""
    while True:
        try:
            for review in (True, False) if rng.random() < .5 else (False, True):
                got = crowd.claim(api, review)
                if got:
                    break
        except HttpError as e:
            if e.status == 409:         # 全部通过了，不能再领
                return
            raise
        if not got:                     # 剩下的都在别人手里，或者是自己标的
            time.sleep(.05 + rng.random() * .1)
            continue
        since, clip, version = time.time(), got["clip"], got["clip"]["version"]
        if review:
            if rng.random() < .1:
                crowd.hand_in("reject", api, i, clip, since, {"version": version, "note": "偏了"})
            else:
                crowd.hand_in("accept", api, i, clip, since, {"version": version})
                with crowd.lock:
                    crowd.accepted[clip["id"]] += 1
            continue
        for _ in range(2):
            boxes = got["boxes"]
            boxes[rng.randrange(len(boxes))] = [rng.randrange(60), 1, 70, 80]
            version = crowd.timed("save", api, f"/api/label/clips/{clip['id']}/save", {"version": version, "boxes": boxes})["version"]
        crowd.hand_in("submit", api, i, clip, since, {"version": version, "boxes": boxes})
        with crowd.lock:
            crowd.saved[clip["id"], clip["round"]] = boxes


def check_flow(crowd, clips):
    """四件不能出错的事。"""
    overlap = 0
    for spans in crowd.held.values():
        spans.sort(key=lambda s: s[1])
        overlap += sum(b[1] < a[2] for a, b in zip(spans, spans[1:]))
    rows = mysql("SELECT r.clip_id, r.round, r.boxes FROM label_result r WHERE r.source = 'HUMAN'")
    stored = {(int(c), int(n)): json.loads(b) for c, n, b in rows}
    lost = sum(stored.get(k) != v for k, v in crowd.saved.items())
    return {"同时在两个人手里": overlap, "通过次数不是一次的段": clips - sum(n == 1 for n in crowd.accepted.values()),
            "提交过但内容不对": lost, "发布次数": int(mysql("SELECT COUNT(*) FROM task WHERE label_step = 2")[0][0])}


def click(crowd, api, i, rng):
    """看一张图想 1.5 秒；一半的图模型画得不对，要点一到三次。拿不到框就过一会儿再点，还不行就手动改。"""
    time.sleep(rng.random() * 3)                # 大家不会同一刻开始
    while time.time() < crowd.end:
        got = crowd.claim(api, False)
        clip, version, boxes = got["clip"], got["clip"]["version"], got["boxes"]
        for at in range(len(boxes)):
            if time.time() > crowd.end:
                return
            time.sleep(rng.expovariate(1 / 1.5))
            for _ in range(rng.choice((1, 1, 2, 3)) if rng.random() < .5 else 0):
                boxes[at] = one_click(crowd, api, clip, clip["fromNo"] + at, rng) or boxes[at]
                time.sleep(rng.expovariate(1 / 1.5))
            if at % 5 == 4:
                version = crowd.timed("save", api, f"/api/label/clips/{clip['id']}/save", {"version": version, "boxes": boxes})["version"]
        crowd.timed("submit", api, f"/api/label/clips/{clip['id']}/submit", {"version": version, "boxes": boxes})


def one_click(crowd, api, clip, no, rng):
    for _ in range(3):
        begin = time.perf_counter()
        try:
            box = api.call(f"/api/label/clips/{clip['id']}/predict", {"no": no, "x": 45 + rng.randrange(30), "y": 45 + rng.randrange(30)})["box"]
            with crowd.lock:
                crowd.took["click"].append((time.perf_counter() - begin) * 1000)
            return box
        except HttpError as e:
            with crowd.lock:
                crowd.refused[e.status] += 1
            time.sleep(1 + rng.random())
    return None


def draw(crowd, api, i, rng):
    """不停地点自己这一段的图，特征都在。"""
    got = crowd.claim(api, False)
    for no in range(got["clip"]["fromNo"], got["clip"]["fromNo"] + 3):          # 先各点一次，把特征算好
        while one_click(crowd, api, got["clip"], no, rng) is None:
            pass
    crowd.ready.wait()
    with crowd.lock:
        crowd.took["click"].clear()
        crowd.refused.clear()
    crowd.end = time.time() + crowd.duration
    while time.time() < crowd.end:
        one_click(crowd, api, got["clip"], got["clip"]["fromNo"] + rng.randrange(3), rng)


class Model:
    """推理服务进程。"""

    def __init__(self, args, data, port):
        what = ["--model", args.model] if args.model else ["--fake", args.fake]
        self.url = f"http://127.0.0.1:{port}"
        self.proc = subprocess.Popen([sys.executable, str(ROOT / "predict" / "serve.py"), *what, "--port", str(port), "--cache", str(args.cache)],
                                     env={**os.environ, "DATA_DIR": data}, stdout=subprocess.DEVNULL)

    def health(self):
        with urllib.request.urlopen(self.url + "/health", timeout=5) as r:
            return json.load(r)

    def __enter__(self):
        for _ in range(300):
            try:
                self.health()
                return self
            except OSError:
                if self.proc.poll() is not None:
                    break
                time.sleep(.2)
        raise RuntimeError("推理服务没有启动成功")

    def __exit__(self, *_):
        self.proc.terminate()
        self.proc.wait(10)


def summary(crowd):
    out = {f"{name}_p{p}": round(percentile(ms, p / 100), 1) for name, ms in crowd.took.items() for p in (50, 95, 99)}
    out.update({f"{name}_n": len(ms) for name, ms in crowd.took.items()})
    clicks = crowd.took.get("click", [])
    tried = len(clicks) + sum(crowd.refused.values())
    if tried:
        out.update(tried=tried, within_1s=round(sum(ms <= 1000 for ms in clicks) / tried, 4), refused=dict(crowd.refused),
                   per_second=round(len(clicks) / crowd.seconds, 1))
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=("flow", "click", "draw"))
    p.add_argument("--people", type=int, default=50)
    p.add_argument("--clips", type=int, default=0)
    p.add_argument("--seconds", type=float, default=40)
    p.add_argument("--platforms", type=int, default=1)
    p.add_argument("--model")
    p.add_argument("--fake", default="77,5,1")
    p.add_argument("--cache", type=int, default=300)
    p.add_argument("--replicas", type=int, default=1)
    p.add_argument("--set", nargs="*", default=[])
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--note", default="")
    a = p.parse_args()
    clips = a.clips or a.people * 2
    env = dict(x.split("=", 1) for x in a.set)
    env.setdefault("PREDICT_CACHE", a.cache)
    with tempfile.TemporaryDirectory(dir=ROOT / "run") as data, ExitStack() as stack:
        models = [stack.enter_context(Model(a, data, PORT + 5 + i)) for i in range(a.replicas)]
        platform = stack.enter_context(Platform({f"p{i}": 1 for i in range(a.people)}, {}, ports=[PORT + i for i in range(a.platforms)],
                                                DATA_DIR=data, PREDICT_URLS=",".join(m.url for m in models), **env))
        job = make_job(clips, data if a.model else None)
        crowd = Crowd(platform, job, a.seconds, a.seed)
        crowd.ready, crowd.duration = threading.Barrier(a.people), a.seconds
        before = throttled()
        crowd.run(a.people, {"flow": flow, "click": click, "draw": draw}[a.mode])
        gpu = [m.health() for m in models]
        row = {"mode": a.mode, "people": a.people, "platforms": a.platforms, "replicas": a.replicas, "set": env, "cache": a.cache, "model": a.model and Path(a.model).name,
               "note": a.note, "seed": a.seed, "seconds": round(crowd.seconds, 1), **summary(crowd), "cpus": CPUS, "throttled": throttled_share(before), "gpu": {k: v if k == "model" else sum(g[k] for g in gpu) for k, v in gpu[0].items()}, "errors": crowd.errors[:5]}
        if a.mode == "flow":
            row["check"] = check_flow(crowd, clips)
    with open(ROOT / "bench" / "results" / "label.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(json.dumps(row, ensure_ascii=False))


if __name__ == "__main__":
    main()
