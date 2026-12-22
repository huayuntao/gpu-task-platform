"""把微软公开的训练任务日志（msr-fiddle/philly-traces，CC BY 4.0）按比例加速，回放到真实的平台上。

提交人、提交时间、卡数、时长都来自日志；执行机是模拟的：领到任务后只等待相应的时间，不真的训练。

借卡（--borrow）时，日志里没有检查点的信息，按假设模拟：每个任务每 --checkpoint 秒存一次检查点，
被收回时丢掉上次检查点之后的进度；回到同一台机器从检查点接着跑，换了机器从头跑；每次重新开始多花 --restart 秒。

python bench/replay.py <cluster_job_log> --vc 11cb48 --week 8 --machines 4 --policy fair --limit 16 --reserve 1800 --out x.json
"""
import argparse
import heapq
import json
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime

from common import CPUS, Platform, mysql, percentile, throttled, throttled_share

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
    p.add_argument("--borrow", action="store_true", help="超出限额的人可以借空着的卡，限额内的人等了 --preempt-after 秒还没卡就收回")
    p.add_argument("--preempt-after", type=int, default=1800)
    p.add_argument("--checkpoint", type=int, default=1800, help="借卡时，任务多久存一次检查点")
    p.add_argument("--restart", type=int, default=300, help="借卡时，被收回后重新开始要多花的时间")
    p.add_argument("--renew", type=float, default=0.1, help="模拟的执行机多久续租一次（真实的秒数），借卡时靠它收到收回的通知")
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
    seconds = lambda trace: max(1, round(trace / a.speed))      # 平台的设置是整数秒，按回放速度换算
    checkpoint, restart = a.checkpoint / a.speed, a.restart / a.speed
    lost = []           # 每次被收回白跑的 GPU·秒（真实时间）
    with Platform(users, workers, resumable=a.borrow, SCHEDULER=a.policy, RESERVE_AFTER_SECONDS=reserve, BORROW=str(a.borrow).lower(),
                  PREEMPT_AFTER_SECONDS=seconds(a.preempt_after), RESUME_WAIT_SECONDS=seconds(a.preempt_after),
                  PREEMPT_INTERVAL_MS=100) as plat:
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
            saved = {}          # 这台机器上的检查点：任务 → 已经存下的进度（真实的秒数）
            while not stop.is_set():
                now = time.time()
                while running and running[0][0] <= now:
                    _, task, attempt, gpu, *_ = heapq.heappop(running)
                    api.call("/worker/finish", {"taskId": task, "attempt": attempt, "exitCode": 0, "logTail": ""})
                    free += gpu
                    left.release()
                if running and now - renewed > a.renew:
                    answers = api.call("/worker/renew", {"tasks": [{"taskId": j[1], "attempt": j[2], "logTail": None} for j in running]})
                    renewed = now
                    back = {(r["taskId"], r["attempt"]) for r in answers if r["action"] == "PREEMPT"}
                    for job in [j for j in running if (j[1], j[2]) in back]:
                        _, task, attempt, gpu, began, before, overhead = job
                        done = before + max(0.0, now - began - overhead)
                        saved[task] = done // checkpoint * checkpoint
                        lost.append((done - saved[task] + min(now - began, overhead)) * gpu)
                        api.call("/worker/finish", {"taskId": task, "attempt": attempt, "exitCode": 143, "logTail": "借用的卡被收回"})
                        free += gpu
                        running.remove(job)
                    heapq.heapify(running)
                t = api.call("/worker/claim", {"freeGpu": free}) if free else None
                if t:
                    free -= t["gpuNeed"]
                    before = saved.pop(t["taskId"], 0.0)           # 这台机器上有它的检查点，就接着跑
                    overhead = restart if t["attempt"] > 1 else 0.0
                    began = time.time()
                    heapq.heappush(running, (began + overhead + int(t["command"][1]) / 1000 - before, t["taskId"], t["attempt"],
                                             t["gpuNeed"], began, before, overhead))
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
        before = throttled()
        [t.start() for t in threads]
        for _ in jobs:
            while not left.acquire(timeout=1):
                if errors:
                    raise SystemExit(errors)
        stop.set()
        [t.join() for t in threads]
        share = throttled_share(before)
        # 等待 = 从提交到跑完，减去任务本身要跑的时间。没被收回过的，就是从提交到开始；被收回过的，还包括重新排队和重跑丢掉的进度
        rows = mysql("SELECT u.name, t.gpu_need, TIMESTAMPDIFF(MICROSECOND, t.created_at, t.finished_at) / 1e6"
                     " - JSON_EXTRACT(t.params, '$.ms') / 1000, t.preempted, t.attempt, t.status, UNIX_TIMESTAMP(t.finished_at)"
                     " FROM task t JOIN app_user u ON u.id = t.user_id")
        spans = mysql("SELECT t.gpu_need, UNIX_TIMESTAMP(a.started_at), UNIX_TIMESTAMP(a.ended_at), u.name"
                      " FROM task_attempt a JOIN task t ON t.id = a.task_id JOIN app_user u ON u.id = t.user_id")
    assert len(rows) == len(jobs) and all(int(r[4]) == int(r[3]) + 1 and r[5] == "SUCCESS" for r in rows), \
        "有任务没跑完，或者除了被收回，还被执行了不止一次"
    hours = a.speed / 3600
    wait = [(r[0], int(r[1]), max(0.0, float(r[2])) * hours) for r in rows]
    by_user = defaultdict(list)
    for u, _, h in wait:
        by_user[u].append(h)
    week = 7 * 86400 / a.speed
    busy = sum(int(g) * max(0, min(float(e), begin + week) - max(float(s), begin)) for g, s, e, _ in spans)     # 白跑的也算在用
    borrowed = 0.0      # 超出限额用掉的 GPU·秒：每个人按时间顺序累加在用的卡数，超出限额的部分
    for user in users:
        events = sorted(x for g, s, e, u in spans if u == user for x in ((float(s), int(g)), (float(e), -int(g))))
        using = 0
        for (t0, d), (t1, _) in zip(events, events[1:] + [(events[-1][0], 0)]) if events else ():
            using += d
            borrowed += max(0, using - users[user]) * (t1 - t0)
    stats = lambda v: {"n": len(v), "mean": round(sum(v) / max(1, len(v)), 2), "p50": round(percentile(v, .5), 2),
                       "p90": round(percentile(v, .9), 2), "max": round(max(v, default=0), 2)}
    result = {
        "args": {k: v for k, v in vars(a).items() if k not in ("trace", "out")}, "users": len(users), "gpus": total, "cpus": CPUS, "throttled": share,
        "wait_hours": {"all": stats([h for *_, h in wait]), "top_user": stats(by_user["u00"]),
                       "others": stats([h for u, _, h in wait if u != "u00"]),
                       "gpu8": stats([h for _, g, h in wait if g == 8]), "gpu1": stats([h for _, g, h in wait if g == 1])},
        "users_waiting_over_1h_median": sum(percentile(v, .5) > 1 for v in by_user.values()),
        "utilization_in_week": round(busy / (week * total), 3),
        "preempted": {"times": sum(int(r[3]) for r in rows), "tasks": sum(int(r[3]) > 0 for r in rows),
                      "lost_gpu_hours": round(sum(lost) * hours, 1), "borrowed_gpu_hours": round(borrowed * hours, 1),
                      "gpu_hours": round(sum(g * d for _, _, g, d in jobs) / 3600, 1)},
        "finish_day": round((max(float(r[6]) for r in rows) - begin) * a.speed / 86400, 2)}
    json.dump(result, open(a.out, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
