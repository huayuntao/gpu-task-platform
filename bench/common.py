"""压测和回放共用：建独立的数据库、启动平台、发请求。不碰正式数据。

BENCH_ID=1、2……：几个压测同时跑时各用各的数据库、消息队列、Redis 库和端口，互不影响。
BENCH_CPUS：固定在几个核上，默认 5，0 是不固定，见 pin。
"""
import http.client
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ID = int(os.environ.get("BENCH_ID", "0"))
DB = "gpu_task_bench" + (f"_{ID}" if ID else "")
VHOST = f"bench{ID}" if ID else "test"
PORT = 8170 + ID * 10
CPUS = int(os.environ.get("BENCH_CPUS", "5"))
SIM_SCRIPT = {"name": "sim", "description": "模拟任务，执行机不真的运行", "command": ["sim", "{ms}"],
              "params": {"ms": {"type": "int", "min": 0, "max": 100_000_000, "default": 0}}}


def pin(cpus):
    """把自己和之后启动的平台固定在最空闲的几个核上。

    服务器限 7 核，但看得到 56 个。线程散到几十个核上同时跑，每 100 毫秒的配额二三十毫秒就用完，剩下的时间全部停住，
    量出来的延迟都是 100 毫秒的倍数，说明不了平台的快慢。固定在 5 个核上就不会超，留 2 个给 MySQL。
    """
    def busy():
        rows = [line.split() for line in Path("/proc/stat").read_text().splitlines() if re.match(r"cpu\d", line)]
        return {int(r[0][3:]): sum(map(int, r[1:4])) for r in rows}
    if cpus:
        before = busy()
        time.sleep(1)
        after = busy()
        idle = sorted(os.sched_getaffinity(0), key=lambda c: after.get(c, 0) - before.get(c, 0))
        os.sched_setaffinity(0, idle[:cpus])


def throttled():
    """到现在为止，一共有多少个 100 毫秒的周期，其中多少个被限流。"""
    try:
        stat = dict(line.split() for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines())
        return int(stat["nr_periods"]), int(stat["nr_throttled"])
    except (OSError, KeyError):
        return 0, 0


def throttled_share(before):
    now = throttled()
    return round((now[1] - before[1]) / max(1, now[0] - before[0]), 3)


def mysql(sql, db=DB):
    p = subprocess.run(["mysql", "-uroot", "-N", "-B", db], input=sql, text=True, capture_output=True)
    if p.returncode:
        raise RuntimeError(p.stderr)
    return [line.split("\t") for line in p.stdout.splitlines()]


def rabbit(*args):
    subprocess.run(["rabbitmqctl", "-q", *args], capture_output=True)


def wait_notified(timeout=300):
    """等所有跑完的任务都生成通知，返回等了几秒。"""
    begin = time.time()
    while int(mysql("SELECT COUNT(*) FROM task t WHERE status = 'SUCCESS' AND NOT EXISTS (SELECT 1 FROM notification n WHERE n.task_id = t.id)")[0][0]):
        if time.time() - begin > timeout:
            raise RuntimeError("通知没有发完")
        time.sleep(0.2)
    return round(time.time() - begin, 1)


class HttpError(RuntimeError):
    def __init__(self, path, status, text):
        super().__init__(f"{path} {status} {text}")
        self.status = status


class Api:
    """一条保持打开的连接。每个线程用自己的。"""

    def __init__(self, port, token):
        self.conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        self.headers = {"Content-Type": "application/json", "Authorization": "Bearer " + token}
        self.used = time.time()

    def call(self, path, body=None):
        if time.time() - self.used > 20:
            self.conn.close()       # 闲置 60 秒的连接会被平台关掉，接着用会报 BrokenPipe；关掉后下次请求自动重连
        self.conn.request("GET" if body is None else "POST", path, None if body is None else json.dumps(body), self.headers)
        res = self.conn.getresponse()
        data = res.read()
        self.used = time.time()
        if res.status >= 400:
            raise HttpError(path, res.status, data.decode(errors="replace"))
        return json.loads(data) if data else None


class Platform:
    """启动若干份平台，用完关掉。users: {名字: 限额}，workers: {名字: 卡数}"""

    def __init__(self, users, workers, ports=(PORT,), fresh=True, admins=(), resumable=False, **env):
        self.ports, self.procs = ports, []
        pin(CPUS)
        self.tokens = {n: secrets.token_hex(16) for n in [*users, *workers]}
        if fresh:
            mysql(f"DROP DATABASE IF EXISTS {DB}; CREATE DATABASE {DB} DEFAULT CHARSET utf8mb4;"
                  f"GRANT ALL ON {DB}.* TO 'gpu_task'@'127.0.0.1';", db="mysql")
            if ID:
                rabbit("delete_vhost", VHOST)
                rabbit("add_vhost", VHOST)
                rabbit("set_permissions", "-p", VHOST, "guest", ".*", ".*", ".*")
            for q in ("task.notify", "task.analysis", "task.label"):     # 上一次压测留下的消息，编号会和新数据库里的重复
                rabbit("purge_queue", "-p", VHOST, q)
        seed = {"users": [{"name": n, "role": "ADMIN" if n in admins else "MEMBER", "token": self.tokens[n], "maxGpu": g} for n, g in users.items()],
                "workers": [{"name": n, "token": self.tokens[n], "gpuTotal": g} for n, g in workers.items()],
                "scripts": [{**SIM_SCRIPT, "resumable": resumable}]}
        self.dir = tempfile.TemporaryDirectory()
        seed_file = Path(self.dir.name, "seed.json")
        seed_file.write_text(json.dumps(seed), encoding="utf-8")
        seed_file.chmod(0o600)
        secret = dict(line.split("=", 1) for line in (ROOT / "run" / ".env").read_text().split())
        self.env = {**os.environ, "DB_PASSWORD": secret["DB_PASSWORD"], "SEED_FILE": str(seed_file),
                    "DB_URL": f"jdbc:mysql://127.0.0.1:3306/{DB}?connectionTimeZone=%2B08:00&forceConnectionTimeZoneToSession=true",
                    "MQ_URL": f"amqp://127.0.0.1:5672/{VHOST}", "REDIS_URL": f"redis://127.0.0.1:6379/{2 + ID}",
                    "SUBMIT_PER_MINUTE": "100000000", **{k: str(v) for k, v in env.items()}}

    def __enter__(self):
        log = open(ROOT / "run" / "bench.log", "ab")
        try:
            for port in self.ports:
                self.procs.append(subprocess.Popen(
                    ["java", "-Xmx512m", "-jar", os.environ.get("JAR", str(ROOT / "server/target/gpu-task-server.jar"))],
                    env={**self.env, "PORT": str(port), "LC_ALL": "C.UTF-8"}, stdout=log, stderr=subprocess.STDOUT))
                self.wait_ready(port)
        except BaseException:
            self.__exit__()
            raise
        return self

    def wait_ready(self, port):
        for _ in range(200):
            if self.procs[-1].poll() is not None:
                break
            try:        # 端口先开放，用户和脚本后导入，所以要等到令牌能用
                Api(port, next(iter(self.tokens.values()))).call("/api/scripts")[0]
                return
            except (OSError, RuntimeError, IndexError):
                time.sleep(0.2)
        raise RuntimeError("平台没有启动成功，看 run/bench.log")

    def __exit__(self, *_):
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            p.wait(timeout=40)
        self.dir.cleanup()

    def api(self, name, i=0):
        return Api(self.ports[i % len(self.ports)], self.tokens[name])


def percentile(values, p):
    v = sorted(values)
    return v[min(len(v) - 1, int(p * len(v)))] if v else 0
