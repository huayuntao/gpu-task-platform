"""把微软公开的训练任务日志（msr-fiddle/philly-traces，CC BY 4.0）按比例加速，回放到真实的平台上。

提交人、提交时间、卡数、时长都来自日志；执行机是模拟的：领到任务后只等待相应的时间，不真的训练。

python bench/replay.py <cluster_job_log> --vc 11cb48 --week 8 --machines 4 --policy fair --limit 16 --reserve 1800 --out x.json
"""
import argparse
import heapq
import json
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime

from common import Platform, mysql, percentile

GPUS = 8
MAX_SECONDS = 3 * 86400     # 个别任务跑了十几天，截断到 3 天，否则一周的回放会被它们占满


def ts(s):
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S").timestamp() if s and s != "None" else None


def load(path, vc, week):
    rows = []
    for j in json.load(open(path)):
        submitted = ts(j["submitted_time"])
        if j["vc"] != vc or not j["attempts"] or submitted is None:
            continue
        gpus = sum(len(m["gpus"]) for m in j["attempts"][0]["detail"])
        begin, end = ts(j["attempts"][0]["start_time"]), ts(j["attempts"][-1]["end_time"])
        if 1 <= gpus <= GPUS and begin and end and end > begin:
            rows.append((submitted, j["user"], gpus, min(end - begin, MAX_SECONDS)))
    rows.sort()
    start = rows[0][0] + week * 7 * 86400
    return [(s - start, u, g, d) for s, u, g, d in rows if start <= s < start + 7 * 86400]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("trace")
    p.add_argument("--vc", required=True)
    p.add_argument("--week", type=int, required=True)
    p.add_argument("--machines", type=int, required=True)
    p.add_argument("--policy", choices=["fair", "fifo"], required=True)
    p.add_argument("--limit", type=int, help="每人最多几张卡，不填就是不限")
    p.add_argument("--reserve", type=int, help="大任务等多少秒（日志里的时间）后开始攒卡，不填就是不攒")
    p.add_argument("--speed", type=int, default=1000)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    jobs = load(a.trace, a.vc, a.week)
    total = a.machines * GPUS
    names = {u: f"u{i:02}" for i, (u, _) in enumerate(Counter(j[1] for j in jobs).most_common())}   # u00 是提交最多的人
    # 限额小于 8 时，要 8 张卡的任务永远跑不了，所以限额至少是这个人最大的那个任务
    biggest = defaultdict(int)
    for _, u, g, _ in jobs:
        biggest[u] = max(biggest[u], g)
    users = {names[u]: max(a.limit or total, biggest[u]) for u in names}
    workers = {f"m{i}": GPUS for i in range(a.machines)}
    reserve = max(1, round(a.reserve / a.speed)) if a.reserve else 10 ** 8
    with Platform(users, workers, SCHEDULER=a.policy, RESERVE_AFTER_SECONDS=reserve) as plat:
        script = plat.api("u00").call("/api/scripts")[0]["id"]
        begin, errors, left = time.time() + 1, [], threading.Semaphore(0)
        stop = threading.Event()

        def submitter():
            apis = {u: plat.api(u) for u in users}
            for i, (at, u, g, d) in enumerate(jobs):
                time.sleep(max(0, begin + at / a.speed - time.time()))
                apis[names[u]].call("/api/tasks", {"submitNo": str(i), "scriptId": script, "gpuNeed": g, "priority": 0,
                                                   "params": {"ms": max(1, round(d * 1000 / a.speed))}})

        def machine(name):
            api, free, running, renewed = plat.api(name), GPUS, [], time.time()
            while not stop.is_set():
                now = time.time()
                while running and running[0][0] <= now:
                    _, task, attempt, gpu = heapq.heappop(running)
                    api.call("/worker/finish", {"taskId": task, "attempt": attempt, "exitCode": 0, "logTail": ""})
                    free += gpu
                    left.release()
                if running and now - renewed > 5:
                    api.call("/worker/renew", {"tasks": [{"taskId": t, "attempt": n, "logTail": None} for _, t, n, _ in running]})
                    renewed = now
                t = api.call("/worker/claim", {"freeGpu": free}) if free else None
                if t:
                    free -= t["gpuNeed"]
                    heapq.heappush(running, (time.time() + int(t["command"][1]) / 1000, t["taskId"], t["attempt"], t["gpuNeed"]))
                else:
                    wake = running[0][0] - time.time() if running else 1
                    time.sleep(min(0.02, max(0.001, wake)))

        def guard(fn, *args):
            try:
                fn(*args)
            except Exception as e:
                errors.append(repr(e))
                stop.set()

        threads = [threading.Thread(target=guard, args=(submitter,))] + \
                  [threading.Thread(target=guard, args=(machine, m)) for m in workers]
        [t.start() for t in threads]
        for _ in jobs:
            while not left.acquire(timeout=1):
                if errors:
                    raise SystemExit(errors)
        stop.set()
        [t.join() for t in threads]
        rows = mysql("SELECT u.name, t.gpu_need, TIMESTAMPDIFF(MICROSECOND, t.queued_at, t.started_at) / 1e6,"
                     " TIMESTAMPDIFF(MICROSECOND, t.started_at, t.finished_at) / 1e6, t.attempt, t.status,"
                     " UNIX_TIMESTAMP(t.started_at), UNIX_TIMESTAMP(t.finished_at)"
                     " FROM task t JOIN app_user u ON u.id = t.user_id")
    assert len(rows) == len(jobs) and all(r[4] == "1" and r[5] == "SUCCESS" for r in rows), "有任务没跑完，或者被执行了不止一次"
    hours = a.speed / 3600
    wait = [(r[0], int(r[1]), float(r[2]) * hours) for r in rows]
    by_user = defaultdict(list)
    for u, _, h in wait:
        by_user[u].append(h)
    week = 7 * 86400 / a.speed
    busy = sum(int(r[1]) * max(0, min(float(r[7]), begin + week) - max(float(r[6]), begin)) for r in rows)
    stats = lambda v: {"n": len(v), "mean": round(sum(v) / max(1, len(v)), 2), "p50": round(percentile(v, .5), 2),
                       "p90": round(percentile(v, .9), 2), "max": round(max(v, default=0), 2)}
    result = {
        "args": {k: v for k, v in vars(a).items() if k not in ("trace", "out")}, "users": len(users), "gpus": total,
        "wait_hours": {"all": stats([h for *_, h in wait]), "top_user": stats(by_user["u00"]),
                       "others": stats([h for u, _, h in wait if u != "u00"]),
                       "gpu8": stats([h for _, g, h in wait if g == 8]), "gpu1": stats([h for _, g, h in wait if g == 1])},
        "users_waiting_over_1h_median": sum(percentile(v, .5) > 1 for v in by_user.values()),
        "utilization_in_week": round(busy / (week * total), 3),
        "finish_day": round((max(float(r[7]) for r in rows) - begin) * a.speed / 86400, 2)}
    json.dump(result, open(a.out, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
