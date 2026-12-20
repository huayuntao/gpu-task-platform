"""压测：很多执行机同时领任务、交结果，看每秒能处理多少、有没有重复。任务是模拟的，领到立刻交结果。

python bench/throughput.py --ports 8170 --threads 16 --users 20 --tasks 5000 --out x.json
"""
import argparse
import json
import threading
import time

from common import Platform, mysql, percentile, wait_notified


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--ports", default="8170")
    p.add_argument("--threads", type=int, default=16)
    p.add_argument("--users", type=int, default=20)
    p.add_argument("--tasks", type=int, default=5000)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    users = {f"u{i}": 64 for i in range(a.users)}
    workers = {f"m{i}": 8 for i in range(a.threads)}
    with Platform(users, workers, ports=tuple(int(x) for x in a.ports.split(","))) as plat:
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
        submit_s, work_s = run(submit), run(work)
        drained = wait_notified()
        ok, attempts, notices = (int(mysql(q)[0][0]) for q in (
            "SELECT COUNT(*) FROM task WHERE status = 'SUCCESS' AND attempt = 1", "SELECT COUNT(*) FROM task_attempt",
            "SELECT COUNT(*) FROM notification"))
    result = {"args": {k: v for k, v in vars(a).items() if k != "out"}, "submit_per_s": round(a.tasks / submit_s),
              "process_per_s": round(a.tasks / work_s), "success_once": ok, "attempts": attempts,
              "notices": notices, "last_notice_after_s": drained,
              "latency_ms": {k: {"p50": round(percentile(v, .5), 1), "p95": round(percentile(v, .95), 1), "p99": round(percentile(v, .99), 1)}
                             for k, v in lat.items()}}
    json.dump(result, open(a.out, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
