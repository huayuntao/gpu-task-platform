"""故障演练：任务在真实显卡上训练时，逐个弄坏执行机、平台、MySQL、RabbitMQ、Redis，看任务会不会丢、会不会重复。

先 scripts/serve.sh start，再 python scripts/drill.py [演练编号...]
"""
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

from smoke import ROOT, call, submit, wait, wait_notice

os.chdir(ROOT)
RESULTS = {}


def sh(cmd, check=True):
    return subprocess.run(["bash", "-c", cmd], check=check, capture_output=True, text=True).stdout.strip()


def sql(q):
    return sh(f'mysql -uroot -N -B gpu_task -e "{q}"')


def pid(name):
    return int(Path(f"run/{name}.pid").read_text())


def until(what, fn, timeout=120):
    begin = time.time()
    while time.time() - begin < timeout:
        try:
            if fn():
                return round(time.time() - begin, 1)
        except OSError:
            pass
        time.sleep(0.2)
    raise SystemExit("超时：" + what)


def running(epochs):
    """提交一个训练任务，等它真的开始训练（实时日志里出现 epoch）。"""
    i = submit("member1", epochs=epochs)[1]["id"]
    until("开始训练", lambda: "epoch" in (call("member1", f"/tasks/{i}")[1]["liveLog"] or ""))
    return i


def summary(i, timeout=200):
    d = wait("member1", i, ("SUCCESS", "FAILED", "CANCELLED"), timeout)
    return {"任务": i, "结果": d["task"]["status"], "执行次数": d["task"]["attempt"],
            "每次": [a["failReason"] or f"退出码 {a['exitCode']}" for a in reversed(d["attempts"])]}


def worker_killed():
    i = running(20)
    worker = pid("worker")
    child = int(sh(f"ps -o pid= --ppid {worker}").split()[0])
    os.kill(worker, signal.SIGKILL)
    begin = time.time()
    sh("sleep 1; bash scripts/serve.sh worker")
    cleaned = until("清理没人管的训练进程", lambda: not Path(f"/proc/{child}").exists())
    until("第 2 次开始", lambda: call("member1", f"/tasks/{i}")[1]["task"]["attempt"] == 2)
    return {"几秒后清理掉没人管的训练进程": cleaned, "多少秒后重新开始": round(time.time() - begin), **summary(i)}


def one_platform_killed():
    i = running(15)
    os.kill(pid("server-8070"), signal.SIGKILL)
    r = summary(i)
    sh("bash scripts/serve.sh server 8070")
    return r


def all_platforms_down():
    i = running(50)
    for p in (8070, 8071):
        os.kill(pid(f"server-{p}"), signal.SIGKILL)
    time.sleep(35)          # 超过 30 秒的租约
    sh("bash scripts/serve.sh server 8070; bash scripts/serve.sh server 8071")
    return {"停了多少秒": 35, **summary(i)}


def mysql_down():
    i = running(50)
    sh("mysqladmin shutdown")
    time.sleep(35)
    sh("bash scripts/serve.sh deps")
    return {"停了多少秒": 35, **summary(i)}


def rabbitmq_down():
    sh("rabbitmqctl -q stop_app")
    i = submit("member1", mode="oom")[1]["id"]
    wait("member1", i, ("FAILED",))
    time.sleep(3)
    pending = int(sql("SELECT COUNT(*) FROM outbox WHERE sent_at IS NULL"))
    early = wait_notice("member1", i, "", timeout=1)
    sh("rabbitmqctl -q start_app; rabbitmqctl -q await_startup")
    begin = time.time()
    ok = wait_notice("member1", i, "显存不够", timeout=60)
    count = int(sql(f"SELECT COUNT(*) FROM notification WHERE task_id = {i}"))
    return {"停机时留在数据库里的消息": pending, "停机时有没有通知": early, "恢复后收到通知": ok,
            "用了多少秒": round(time.time() - begin, 1), "通知条数": count, **summary(i)}


def redis_down():
    i = running(15)
    sh("redis-cli -h 127.0.0.1 shutdown nosave", check=False)
    until("实时日志不可用", lambda: "不可用" in (call("member1", f"/tasks/{i}")[1]["liveLog"] or ""))
    j = submit("member2", epochs=1)
    r = {"实时日志": "提示不可用", "还能提交任务": j[0] == 200, **summary(i)}
    sh("bash scripts/serve.sh deps")
    return r


def cancel_running():
    i = running(50)
    begin = time.time()
    call("member1", f"/tasks/{i}/cancel", {})
    r = summary(i)
    return {"几秒后停下": round(time.time() - begin, 1), **r}


def resume_from_checkpoint():
    """执行机被强制结束后，第 2 次执行能不能从检查点接着训练，而不是从头开始。"""
    script = next(s["id"] for s in call("member1", "/scripts")[1] if s["name"] == "超分小模型")
    params = {"width": 64, "depth": 8, "epochs": 100}
    i = call("member1", "/tasks", {"submitNo": uuid.uuid4().hex, "scriptId": script, "params": params, "gpuNeed": 1})[1]["id"]
    until("训练到第 10 轮", lambda: "epoch 10/" in (call("member1", f"/tasks/{i}")[1]["liveLog"] or ""))
    os.kill(pid("worker"), signal.SIGKILL)
    sh("sleep 1; bash scripts/serve.sh worker")
    r = summary(i, 400)
    log = Path(f"run/task-logs/{i}-2.log").read_text(encoding="utf-8")
    return {"第 2 次执行的第一行": log.splitlines()[0], **r}


def training_hangs():
    """训练到一半卡住：进程还在、显卡也占着。后面的人要等多久，卡住的会不会一直重跑。"""
    i = submit("member1", mode="hang")[1]["id"]
    until("训练到第 2 轮", lambda: "epoch 2/" in (call("member1", f"/tasks/{i}")[1]["liveLog"] or ""))
    begin = time.time()
    j = submit("member2", epochs=1)[1]["id"]
    until("排在后面的人开始", lambda: call("member2", f"/tasks/{j}")[1]["task"]["attempt"] == 1)
    waited = round(time.time() - begin)
    # 判断出原因之前会短暂显示“失败”，所以等到通知发出来，才是真的结束
    told = wait_notice("member1", i, "卡住", timeout=300)
    r = summary(i)
    return {"排在后面的人等了多少秒": waited, "通知": told,
            "通知条数": int(sql(f"SELECT COUNT(*) FROM notification WHERE task_id = {i}")), **r}


def notice_table_broken():
    """通知写不进数据库：消息处理 3 次都失败。管理员知不知道，修好以后能不能补发。"""
    dead = lambda: call("admin", "/admin/queues")[1]["task.dead"]["messages"]
    if dead():
        raise SystemExit("死信队列里本来就有消息，先处理掉")
    until("别的任务都结束", lambda: sql("SELECT COUNT(*) FROM task WHERE status IN ('WAITING', 'RUNNING')") == "0")
    time.sleep(10)          # 它们的通知也要先处理完，否则进死信的可能是别人的消息
    old = call("admin", "/notices")[1]
    if old:                 # 上次的提醒还没读，平台不会再发，会误以为这次马上就收到了
        call("admin", f"/notices/read?maxId={old[0]['id']}", {})
    sql("RENAME TABLE notification TO notification_away")
    try:
        i = submit("member1", epochs=1)[1]["id"]
        r = summary(i)
        failed = until("消息进入死信队列", lambda: dead() == 1)
    finally:
        sql("RENAME TABLE notification_away TO notification")
    told = until("管理员收到提醒", lambda: any("处理失败" in n["text"] for n in call("admin", "/notices")[1]))
    count = lambda: int(sql(f"SELECT COUNT(*) FROM notification WHERE task_id = {i}"))
    before = count()
    sent = call("admin", "/admin/queues/dead/resend", {})[1]["sent"]
    ok = wait_notice("member1", i, "已完成")
    return {"任务结束后几秒进死信": failed, "修好后几秒管理员收到提醒": told, "投递前的通知条数": before, "重新投递": sent,
            "补上了通知": ok, "通知条数": count(), "死信还剩": dead(), **r}


DRILLS = {"1": ("执行机被强制结束", worker_killed), "2": ("两份平台中的一份被强制结束", one_platform_killed),
          "3": ("两份平台都停 35 秒", all_platforms_down), "4": ("MySQL 停 35 秒", mysql_down),
          "5": ("RabbitMQ 停机时任务失败", rabbitmq_down), "6": ("Redis 停机", redis_down), "7": ("取消正在训练的任务", cancel_running),
          "8": ("从检查点接着训练", resume_from_checkpoint), "9": ("训练卡住不动", training_hangs), "10": ("通知处理失败", notice_table_broken)}

if __name__ == "__main__":
    for k in sys.argv[1:] or DRILLS:
        name, fn = DRILLS[k]
        r = RESULTS[name] = fn()
        print(f"{k}. {name}：{json.dumps(r, ensure_ascii=False)}", flush=True)
    Path("run/drill.json").write_text(json.dumps(RESULTS, ensure_ascii=False, indent=1), encoding="utf-8")
