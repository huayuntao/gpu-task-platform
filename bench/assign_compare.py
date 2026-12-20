"""比较两种给任务分显卡的办法（任务只等待，不训练；6 张卡是模拟的）。

  按序号：进程池里谁先空谁接下一个任务，但显卡号在提交时就按“序号 % 卡数”定好了
  来领取：本项目的执行机，手上有空卡才去领

任务有快有慢时，第一种会让两个任务挤在同一张卡上，同时另一张卡空着。
用法：python bench/assign_compare.py [--out 文件]
"""
import argparse
import json
import random
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "worker"))
from worker import Worker  # noqa: E402

CARDS, TASKS = 6, 30
JOB = "import os,sys,time;b=time.time();time.sleep(float(sys.argv[1]));print(os.environ['CUDA_VISIBLE_DEVICES'],b,time.time())"


def by_index(seconds):
    def run(i):
        env = {"CUDA_VISIBLE_DEVICES": str(i % CARDS)}
        return subprocess.run([sys.executable, "-c", JOB, str(seconds[i])], env=env, capture_output=True, text=True).stdout
    with ThreadPoolExecutor(CARDS) as pool:
        return list(pool.map(run, range(len(seconds))))


class Queue:
    """代替平台：按顺序发任务，收结果。"""

    def __init__(self, seconds):
        self.waiting = [{"taskId": i, "attempt": 1, "gpuNeed": 1, "command": [sys.executable, "-c", JOB, str(s)]}
                        for i, s in enumerate(seconds)]
        self.logs = []

    def post(self, path, body):
        if path == "/worker/claim":
            return self.waiting.pop(0) if self.waiting and body["freeGpu"] else None
        if path == "/worker/finish":
            self.logs.append(body["logTail"])
            return None
        return [{"taskId": t["taskId"], "attempt": t["attempt"], "action": "CONTINUE"} for t in body["tasks"]]


def by_claim(seconds):
    queue = Queue(seconds)
    worker = Worker(queue, [str(i) for i in range(CARDS)], tempfile.mkdtemp())
    while len(queue.logs) < len(seconds):
        worker.step()
        time.sleep(0.01)
    return queue.logs


def measure(logs):
    """card → [(开始, 结束)]，每 10 毫秒看一次每张卡上有几个任务。"""
    jobs = [(int(c), float(b), float(e)) for c, b, e in (x.split() for x in logs)]
    begin, end = min(j[1] for j in jobs), max(j[2] for j in jobs)
    last_start = max(j[1] for j in jobs)        # 最后一个任务开始之前，都还有任务在排队
    most, crowded, wasted, t = 0, 0.0, 0.0, begin
    while t < end:
        on = [sum(c == card and b <= t < e for c, b, e in jobs) for card in range(CARDS)]
        most = max(most, max(on))
        crowded += 0.01 * (max(on) > 1)
        wasted += 0.01 * sum(n == 0 for n in on) * (t < last_start)
        t += 0.01
    return {"同一张卡上最多同时跑几个": most, "有卡被挤着的时间占比": round(crowded / (end - begin), 2),
            "还有任务在排队时，空着的卡时（卡×秒）": round(wasted, 1), "全部跑完用了几秒": round(end - begin, 1)}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out")
    out = p.parse_args().out
    rng = random.Random(0)
    seconds = [round(rng.uniform(0.5, 3), 2) for _ in range(TASKS)]
    result = {"任务数": TASKS, "卡数（模拟）": CARDS, "按序号": measure(by_index(seconds)), "来领取": measure(by_claim(seconds))}
    text = json.dumps(result, ensure_ascii=False, indent=2)
    print(text)
    if out:
        Path(out).write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
