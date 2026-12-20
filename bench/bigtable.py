"""100 万条历史任务时，几个常用接口要多久。从发出 HTTP 请求到收完响应，每个接口 50 次，最多测 10 秒。

python bench/bigtable.py --out x.json
"""
import argparse
import json
import time

from common import Platform, mysql, percentile

USERS, ROWS, WAITING = 50, 1_000_000, 5_000

FILL = f"""
SET SESSION cte_max_recursion_depth = {ROWS};
INSERT INTO task (user_id, submit_no, script_id, params, gpu_need, priority, status, attempt, worker_id, created_at, queued_at, started_at, finished_at)
WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < {ROWS})
SELECT (SELECT MIN(id) FROM app_user) + i * 7 % {USERS}, CONCAT('h', i), 1, '{{"ms": 0}}', 1 + i % 4, 0,
       IF(i > {ROWS - WAITING}, 'WAITING', ELT(1 + (i * 13 % 100 >= 70) + (i % 5000 = 0), 'SUCCESS', 'FAILED', 'CANCELLED')),
       IF(i > {ROWS - WAITING}, 0, 1), IF(i > {ROWS - WAITING}, NULL, 1),
       NOW(3) - INTERVAL {ROWS} - i SECOND, IF(i > {ROWS - WAITING}, NOW(3), NOW(3) - INTERVAL {ROWS} - i SECOND),
       NOW(3) - INTERVAL {ROWS} - i SECOND, NOW(3)
FROM n;
ANALYZE TABLE task;
"""


def timed(fn, n=50):
    lat, begin = [], time.time()
    while len(lat) < n and time.time() - begin < 10:
        t = time.perf_counter()
        fn()
        lat.append((time.perf_counter() - t) * 1000)
    return {"p50": round(percentile(lat, .5), 1), "p95": round(percentile(lat, .95), 1)}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    a = p.parse_args()
    users = {"admin": 64} | {f"u{i}": 64 for i in range(USERS - 1)}
    with Platform(users, {"m0": 8}, admins=("admin",)) as plat:
        t = time.time()
        mysql(FILL)
        print(f"写入 {ROWS} 行用了 {time.time() - t:.0f} 秒", flush=True)
        middle = int(mysql("SELECT MIN(id) + 100000 FROM task")[0][0])
        admin, member, worker = plat.api("admin"), plat.api("u3"), plat.api("m0")
        def claim():
            assert worker.call("/worker/claim", {"freeGpu": 1})

        for _ in range(3):      # 前几遍让 Java 热身，只留最后一遍的结果
            timed(lambda: member.call("/api/tasks")), timed(lambda: admin.call("/api/tasks")), timed(claim)
        out = {
            "成员列表第一页": timed(lambda: member.call("/api/tasks")),
            "成员列表只看失败": timed(lambda: member.call("/api/tasks?status=FAILED")),
            "管理员列表第一页": timed(lambda: admin.call("/api/tasks")),
            "管理员列表只看成功": timed(lambda: admin.call("/api/tasks?status=SUCCESS")),
            "管理员翻到第 45000 页": timed(lambda: admin.call(f"/api/tasks?beforeId={middle}")),
            f"领取任务（{WAITING} 个在排队，{USERS} 个人）": timed(claim),
        }
    for k, v in out.items():
        print(f"p50 {v['p50']:>8} ms  p95 {v['p95']:>8} ms  {k}")
    json.dump(out, open(a.out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
