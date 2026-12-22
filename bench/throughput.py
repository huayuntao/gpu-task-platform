"""压测：很多执行机同时领任务、交结果，看每秒能处理多少、有没有重复。任务是模拟的，领到立刻交结果。

python bench/throughput.py --platforms 1 --threads 16 --users 20 --tasks 5000 --out x.json
--virtual 用 Java 21 的虚拟线程处理请求；同时记 GC 停顿，虚拟线程被钉住（pinned）的地方也记下来。
"""
import argparse
import json
import re
import tempfile
import threading
import time
from pathlib import Path

from common import CPUS, PORT, ROOT, Platform, mysql, percentile, throttled, throttled_share, wait_notified


def gc_pauses(folder):
    """-Xlog:gc 每次停顿一行，例如 ... Pause Young (Normal) (G1 Evacuation Pause) 50M->10M(256M) 3.456ms"""
    ms = [float(m) for f in Path(folder).glob("gc-*.log") for m in re.findall(r"Pause.*?([\d.]+)ms$", f.read_text(), re.M)]
    return {"pauses": len(ms), "total_ms": round(sum(ms), 1), "max_ms": round(max(ms, default=0), 1),
            "p99_ms": round(percentile(ms, .99), 1) if ms else 0}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--platforms", type=int, default=1)
    p.add_argument("--threads", type=int, default=16)
    p.add_argument("--users", type=int, default=20)
    p.add_argument("--tasks", type=int, default=5000)
    p.add_argument("--virtual", action="store_true")
    p.add_argument("--out", required=True)
    a = p.parse_args()
    users = {f"u{i}": 64 for i in range(a.users)}
    workers = {f"m{i}": 8 for i in range(a.threads)}
    gc_dir = tempfile.TemporaryDirectory()
    opts = f"-Xlog:gc:file={gc_dir.name}/gc-%p.log" + (" -Djdk.tracePinnedThreads=short" if a.virtual else "")
    env = {"JAVA_TOOL_OPTIONS": opts, "SPRING_THREADS_VIRTUAL_ENABLED": str(a.virtual).lower()}
    log, start = ROOT / "run" / "bench.log", (ROOT / "run" / "bench.log").stat().st_size
    with Platform(users, workers, ports=tuple(PORT + i for i in range(a.platforms)), **env) as plat:
        script = plat.api("u0").call("/api/scripts")[0]["id"]
        lat = {"submit": [], "claim": [], "finish": []}
        lock = threading.Lock()

        def timed(api, kind, path, body, own):
            t = time.perf_counter()
            r = api.call(path, body)
            own.append((kind, (time.perf_counter() - t) * 1000))
            return r

        def run(fn):
            errors = []

            def wrap(i):
                own = []
                try:
                    fn(i, own)
                except Exception as e:
                    errors.append(repr(e))
                with lock:
                    for k, v in own:
                        lat[k].append(v)
            ts = [threading.Thread(target=wrap, args=(i,)) for i in range(a.threads)]
            t = time.perf_counter()
            [x.start() for x in ts]
            [x.join() for x in ts]
            if errors:
                raise SystemExit(errors[:3])
            return time.perf_counter() - t

        def submit(i, own):
            apis = [plat.api(u, i) for u in users]
            for n in range(i, a.tasks, a.threads):
                timed(apis[n % a.users], "submit", "/api/tasks",
                      {"submitNo": str(n), "scriptId": script, "params": {}, "gpuNeed": 1, "priority": 0}, own)

        done = [0]

        def work(i, own):
            api = plat.api(f"m{i}", i)
            while done[0] < a.tasks:
                t = timed(api, "claim", "/worker/claim", {"freeGpu": 8}, own)
                if t is None:
                    time.sleep(0.005)
                    continue
                timed(api, "finish", "/worker/finish", {"taskId": t["taskId"], "attempt": t["attempt"], "exitCode": 0, "logTail": "x" * 2000}, own)
                with lock:
                    done[0] += 1

        warm = min(500, a.tasks)      # 先热身，Java 刚启动时偏慢
        full, a.tasks = a.tasks, warm
        run(submit), run(work)
        wait_notified()
        mysql("DELETE FROM notification; DELETE FROM task_attempt; DELETE FROM task;")
        a.tasks, done[0] = full, 0
        for v in lat.values():
            v.clear()
        before = throttled()
        submit_s, work_s = run(submit), run(work)
        share = throttled_share(before)
        drained = wait_notified()
        ok, attempts, notices = (int(mysql(q)[0][0]) for q in (
            "SELECT COUNT(*) FROM task WHERE status = 'SUCCESS' AND attempt = 1", "SELECT COUNT(*) FROM task_attempt",
            "SELECT COUNT(*) FROM notification"))
    with open(log, "rb") as f:          # 被钉住时 JVM 往标准输出打一段栈，同一处只打一次；持有锁的那一帧后面标着 <== monitors
        f.seek(start)
        text = f.read().decode("utf-8", "replace")
    pinned = {"places": text.count("reason:MONITOR"),
              "holding": sorted({l.strip() for l in text.splitlines() if "<== monitors" in l})[:10]}
    result = {"args": {k: v for k, v in vars(a).items() if k != "out"}, "cpus": CPUS, "throttled": share, "submit_per_s": round(a.tasks / submit_s),
              "process_per_s": round(a.tasks / work_s), "success_once": ok, "attempts": attempts,
              "notices": notices, "last_notice_after_s": drained,
              "latency_ms": {k: {"p50": round(percentile(v, .5), 1), "p95": round(percentile(v, .95), 1), "p99": round(percentile(v, .99), 1)}
                             for k, v in lat.items()},
              "gc": gc_pauses(gc_dir.name), "pinned": pinned if a.virtual else None}
    json.dump(result, open(a.out, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
