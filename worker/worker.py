"""执行机：不停地领任务、跑任务、续租、交结果。只用 Python 标准库，Linux。

环境变量：
  SERVER_URL    平台地址，部署了多份就用逗号隔开，连不上时自动换下一个
  WORKER_TOKEN  执行机令牌
  GPU_IDS       这台机器能用的显卡编号，比如 0 或 0,1
  LOG_DIR       日志目录，完整日志留在本机
  CPU_SLOTS     同时最多跑几个不用显卡的任务，默认 2
  KEEP_DAYS     日志和检查点留几天，默认 30，0 表示一直留着
任务的其他环境变量（比如数据目录 DATA_DIR）会原样传给脚本。

借来的卡被收回时，脚本会收到 SIGTERM，有平台给的几十秒存检查点；存好后要以非 0 退出（不处理信号就是这样），
以 0 退出会被当成已经跑完。下一次在这台机器上执行时，TASK_PREV_OUTPUT_DIR 指向上次的输出目录。
"""
import json
import os
import re
import shutil
import signal
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

POLL_SECONDS = 2
RENEW_SECONDS = 5
KILL_AFTER_SECONDS = 10     # 先礼貌地请任务退出，过这么久还没退就强制结束
TAIL_BYTES = 16 * 1024
METRICS_BYTES = 16 * 1024
MAX_STEPS = 200             # 一次续租最多上报多少轮指标
REPORT_BYTES = 2_000_000
CODE_BYTES = 500_000


# 平台在续租的回答里要求停下的几种情况。STOP 时任务已经不归这台机器，结果不用交
STOP_REASONS = {"CANCEL": "用户取消或提前停止", "PREEMPT": "借用的卡要还，请任务存好检查点后退出", "STOP": "平台已收回"}


class Rejected(Exception):
    """平台明确拒绝了请求（4xx），重发也没用。"""


class Client:
    def __init__(self, urls, token):
        self.urls, self.token = list(urls), token

    def post(self, path, body):
        """挨个试每个平台地址；都不通就抛出 OSError，由调用方稍后重试。"""
        error = None
        for _ in range(len(self.urls)):
            req = urllib.request.Request(
                self.urls[0] + path, data=json.dumps(body).encode(), method="POST",
                headers={"Content-Type": "application/json", "Authorization": "Bearer " + self.token})
            try:
                with urllib.request.urlopen(req, timeout=5) as resp:
                    data = resp.read()
                    return json.loads(data) if data else None
            except urllib.error.HTTPError as e:
                if 400 <= e.code < 500:
                    raise Rejected(f"{e.code} {e.read().decode(errors='replace')}") from e
                error = e
            except OSError as e:
                error = e
            self.urls.append(self.urls.pop(0))
        raise error


def read_tail(path):
    """只读日志最后一段，日志有几个 GB 也不会占满内存。"""
    with open(path, "rb") as f:
        size = f.seek(0, os.SEEK_END)
        f.seek(max(0, size - TAIL_BYTES))
        return f.read().decode("utf-8", errors="replace")


def read_metrics(out_dir):
    """脚本把结果写进 metrics.json，比如 {"psnr": 31.2}，跑完一个任务就存一个。

    内容不对就当没有，只留正常的数字：nan 不是合法的 JSON，平台会拒收整份结果，任务就白跑了。
    """
    path = out_dir / "metrics.json"
    try:
        if path.stat().st_size > METRICS_BYTES:
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return None
    return numbers(data) if isinstance(data, dict) else None


def read_report(out_dir):
    """脚本写的 report.json，是给人确认时看的清单。没有、太大或格式不对就不交。"""
    path = out_dir / "report.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8")) if path.stat().st_size <= REPORT_BYTES else None
        json.dumps(data, allow_nan=False)
    except (OSError, ValueError, RecursionError):
        return None
    return data if isinstance(data, dict) else None


def read_code(command):
    """入口脚本，和它用到的同一目录下的文件，{文件名: 内容}。装在环境里的包不算；太大就不记。"""
    files, todo = {}, [Path(x) for x in command if x.endswith(".py")][:1]
    while todo:
        path = todo.pop()
        if path.name in files or not path.is_file():
            continue
        try:
            files[path.name] = text = path.read_text(encoding="utf-8")
        except (OSError, ValueError):
            continue
        todo += [path.with_name(name + ".py") for name in re.findall(r"^\s*(?:from|import)\s+(\w+)", text, re.M)]
        if sum(map(len, files.values())) > CODE_BYTES:
            return {}
    return files


def numbers(data):
    return {k: v for k, v in data.items() if type(v) in (int, float) and -1e300 < v < 1e300}


class Progress:
    """训练过程中的指标。脚本每跑完一轮，往 progress.jsonl 里加一行，比如 {"step": 3, "psnr": 28.1}。

    脚本写得再快也没关系：只在续租时上报一次，太多就均匀地挑 200 轮。平台存好才丢掉，没存成下次重发。
    """

    def __init__(self, out_dir):
        self.path, self.offset, self.steps = out_dir / "progress.jsonl", 0, {}

    def read(self):
        try:
            with open(self.path, "rb") as f:
                f.seek(self.offset)
                data = f.read(1 << 20)
        except OSError:
            return
        end = data.rfind(b"\n") + 1         # 最后一行可能只写了一半，留到下次
        self.offset += end
        for line in data[:end].splitlines():
            try:
                row = json.loads(line)
                step = row.pop("step")
            except (ValueError, KeyError, AttributeError, TypeError, RecursionError):
                continue
            if type(step) is int and 0 <= step < 1 << 31:
                self.steps[step] = numbers(row)

    def pending(self):
        self.read()
        steps = sorted(self.steps)
        n = len(steps)
        if n > MAX_STEPS:
            steps = [steps[(i + 1) * n // MAX_STEPS - 1] for i in range(MAX_STEPS)]      # 最后一轮一定在里面
        return [{"step": s, "metrics": self.steps[s]} for s in steps]

    def saved(self, step):
        if step is not None:
            self.steps = {s: m for s, m in self.steps.items() if s > step}


def start_time(pid):
    """进程的启动时间。进程号会被系统重复使用，要和启动时间一起才能认准是不是同一个进程。"""
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
    except OSError:
        return None


def signal_group(pid, sig):
    """给任务和它的所有子进程发信号。"""
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        pass


@dataclass
class Job:
    task: dict
    proc: subprocess.Popen
    gpus: list
    log_path: Path
    progress: Progress
    code: dict                  # 启动时的代码。跑到一半有人改了文件，记录的仍然是实际用的
    kill_at: float = None       # 正在停止：到这个时间还没退出就强制结束
    discard: bool = False       # 任务已经不归这台机器，结果不用交
    stuck: bool = False         # 太久没有新输出，被当作卡住停掉
    size: int = -1              # 日志和指标文件上次有多大
    changed_at: float = 0       # 上次变大是什么时候

    @property
    def key(self):
        return self.task["taskId"], self.task["attempt"]

    def idle_seconds(self):
        """多久没有新输出了。看文件大小，不看 CPU 或显卡占用：死循环和互相等待时，占用率也可能是满的。"""
        size = sum(p.stat().st_size for p in (self.log_path, self.progress.path) if p.exists())
        if size != self.size:
            self.size, self.changed_at = size, time.monotonic()
        return time.monotonic() - self.changed_at

    def stop(self, grace=None):
        """先发 SIGTERM，grace 秒后还没退出就强制结束。收回借用的卡时，平台会给更长的时间存检查点。"""
        self.kill_at = time.monotonic() + (grace or KILL_AFTER_SECONDS)
        signal_group(self.proc.pid, signal.SIGTERM)


class Worker:
    def __init__(self, client, gpu_ids, log_dir, cpu_slots=2, keep_days=0):
        self.client = client
        self.free = list(gpu_ids)       # 空闲的显卡编号
        self.cpu_slots = cpu_slots
        self.jobs = []                  # 正在跑的任务
        self.results = []               # 已经跑完、还没交成功的结果
        self.last_renew = 0
        self.keep_days, self.next_clean = keep_days, 0
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.state_file = self.log_dir / "running.json"
        self.kill_leftovers()

    def step(self):
        self.collect()
        self.renew()
        self.report()
        self.clean()
        self.claim()

    # ---------- 领取和启动 ----------

    def claim(self):
        cpu_jobs = sum(not j.gpus for j in self.jobs)
        task = self.client.post("/worker/claim", {"freeGpu": len(self.free), "freeCpu": max(0, self.cpu_slots - cpu_jobs)})
        if task:
            self.start(task)

    def start(self, task):
        gpus = [self.free.pop(0) for _ in range(task["gpuNeed"])]
        name = f"{task['taskId']}-{task['attempt']}"
        log_path, out_dir = self.log_dir / f"{name}.log", self.out_dir(task["taskId"], task["attempt"])
        out_dir.mkdir(exist_ok=True)
        # 只让任务看到分给它的显卡；执行机令牌不传给任务。
        # 输出目录每次执行都不同：同一个任务万一有两次执行同时在跑，也不会互相覆盖文件
        env = {k: v for k, v in os.environ.items() if k != "WORKER_TOKEN"}
        env.update(CUDA_VISIBLE_DEVICES=",".join(gpus), PYTHONUNBUFFERED="1", TASK_OUTPUT_DIR=str(out_dir.resolve()))
        env.pop("TASK_PREV_OUTPUT_DIR", None)
        env.pop("TASK_INPUT", None)
        if task.get("input"):
            (out_dir / "input.json").write_text(task["input"], encoding="utf-8")
            env["TASK_INPUT"] = str((out_dir / "input.json").resolve())
        last = self.last_output(task)
        if last:
            env["TASK_PREV_OUTPUT_DIR"] = str(last.resolve())
        print(f"开始 任务 {name}，显卡 {gpus}", flush=True)
        code = read_code(task["command"])
        with open(log_path, "wb") as log:
            try:
                # 命令是数组，不经过 shell；单独一个进程组，方便连同子进程一起结束
                proc = subprocess.Popen(task["command"], stdout=log, stderr=subprocess.STDOUT, env=env,
                                        start_new_session=True)
            except OSError as e:
                log.write(f"命令启动失败：{e}\n".encode())
                proc = None
        if proc is None:
            self.finish(task, 127, gpus, log_path, Progress(out_dir), code)
        else:
            self.jobs.append(Job(task, proc, gpus, log_path, Progress(out_dir), code))
            self.save_state()

    def out_dir(self, task_id, attempt):
        return self.log_dir / f"{task_id}-{attempt}-output"

    def last_output(self, task):
        """这个任务之前在这台机器上留下的文件，脚本可以从里面的检查点接着训练。换了机器就没有，除非日志目录是共享的。"""
        for attempt in range(task["attempt"] - 1, 0, -1):
            folder = self.out_dir(task["taskId"], attempt)
            if folder.is_dir() and any(folder.iterdir()):
                return folder
        return None

    # ---------- 执行中 ----------

    def renew(self):
        """告诉平台“这些任务我还在跑”。平台连不上时任务继续跑，不能因为平台重启就丢掉几小时的训练。"""
        if not self.jobs or time.monotonic() - self.last_renew < RENEW_SECONDS:
            return
        body = {"tasks": [{"taskId": j.task["taskId"], "attempt": j.task["attempt"], "logTail": read_tail(j.log_path),
                           "steps": j.progress.pending()} for j in self.jobs]}
        answers = {(r["taskId"], r["attempt"]): r for r in self.client.post("/worker/renew", body)}
        self.last_renew = time.monotonic()
        for job in self.jobs:
            answer = answers.get(job.key, {})
            job.progress.saved(answer.get("savedStep"))
            action = answer.get("action")
            if action in STOP_REASONS and job.kill_at is None:
                print(f"停止 任务 {job.key}：{STOP_REASONS[action]}", flush=True)
                job.discard = action == "STOP"
                job.stop(answer.get("graceSeconds") if action == "PREEMPT" else None)

    def collect(self):
        """找出已经结束的进程，释放显卡；停掉卡住的。"""
        still = []
        for job in self.jobs:
            if job.proc.poll() is None:
                limit = job.task.get("idleLimitS")
                if job.kill_at is not None:
                    if time.monotonic() > job.kill_at:
                        signal_group(job.proc.pid, signal.SIGKILL)
                elif limit and job.idle_seconds() > limit:
                    print(f"停止 任务 {job.key}：{limit} 秒没有新的输出", flush=True)
                    job.stuck = True
                    job.stop()
                still.append(job)
                continue
            signal_group(job.proc.pid, signal.SIGKILL)      # 主进程退出了，子进程可能还占着显卡
            if job.discard:
                self.free.extend(job.gpus)
                continue
            if job.stuck:       # 等进程退出了再写，否则会被它自己的输出盖掉。平台靠这一行认出是卡住
                with open(job.log_path, "ab") as log:
                    log.write(f"\n执行机：{job.task['idleLimitS']} 秒没有新的输出，当作卡住，已停止\n".encode())
            # 有的脚本收到停止信号会保存检查点、正常退出，但它并没有跑完，不能算成功
            exit_code = job.proc.returncode or int(job.stuck)
            self.finish(job.task, exit_code, job.gpus, job.log_path, job.progress, job.code)
        if len(still) != len(self.jobs):
            self.jobs = still
            self.save_state()

    # ---------- 交结果 ----------

    def finish(self, task, exit_code, gpus, log_path, progress, code):
        print(f"结束 任务 {task['taskId']}-{task['attempt']}，退出码 {exit_code}", flush=True)
        self.free.extend(gpus)
        out_dir = self.out_dir(task["taskId"], task["attempt"])
        self.results.append({"taskId": task["taskId"], "attempt": task["attempt"], "exitCode": exit_code,
                             "logTail": read_tail(log_path), "steps": progress.pending(),
                             "metrics": read_metrics(out_dir), "report": read_report(out_dir), "code": code})

    def report(self):
        """交结果。网络不通就留着下次再交；平台拒绝就丢掉。"""
        while self.results:
            try:
                self.client.post("/worker/finish", self.results[0])
            except Rejected as e:
                print(f"结果被拒绝：{e}", flush=True)
            self.results.pop(0)

    # ---------- 清理 ----------

    def clean(self):
        """每小时删一次过期的日志和检查点，不然磁盘迟早会满。正在跑的任务，以前几次的也不删，它可能正从里面的检查点接着训练。"""
        if not self.keep_days or time.monotonic() < self.next_clean:
            return
        self.next_clean = time.monotonic() + 3600
        running = {str(j.task["taskId"]) for j in self.jobs}
        for path in self.log_dir.iterdir():
            name = re.fullmatch(r"(\d+)-\d+(\.log|-output)", path.name)
            if name and name[1] not in running and path.stat().st_mtime < time.time() - self.keep_days * 86400:
                print(f"删除过期的 {path.name}", flush=True)
                if path.is_dir():
                    shutil.rmtree(path, ignore_errors=True)
                else:
                    path.unlink(missing_ok=True)

    # ---------- 退出和恢复 ----------

    def save_state(self):
        """记下正在跑的进程。执行机自己崩溃后重新启动时，靠它找到没人管的训练进程。"""
        state = [{"pid": j.proc.pid, "start": start_time(j.proc.pid)} for j in self.jobs]
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(state))
        tmp.replace(self.state_file)

    def kill_leftovers(self):
        """上次崩溃时留下的训练进程已经没人能交结果了，却还占着显卡，结束掉。平台会把任务重新排队。"""
        if not self.state_file.exists():
            return
        for p in json.loads(self.state_file.read_text()):
            if p["start"] is not None and start_time(p["pid"]) == p["start"]:
                print(f"结束上次留下的进程 {p['pid']}", flush=True)
                signal_group(p["pid"], signal.SIGKILL)
        self.state_file.unlink()

    def stop(self):
        """正常退出：停掉手上的任务，不交结果；租约到期后平台会把它们交给别的执行机。"""
        for job in self.jobs:
            signal_group(job.proc.pid, signal.SIGTERM)
        deadline = time.monotonic() + KILL_AFTER_SECONDS
        for job in self.jobs:
            try:
                job.proc.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                pass
            signal_group(job.proc.pid, signal.SIGKILL)
        self.jobs = []
        self.save_state()
        self.report()


def main():
    client = Client(os.environ.get("SERVER_URL", "http://127.0.0.1:8070").split(","), os.environ["WORKER_TOKEN"])
    worker = Worker(client, os.environ.get("GPU_IDS", "0").split(","), os.environ.get("LOG_DIR", "run/task-logs"),
                    int(os.environ.get("CPU_SLOTS", "2")), float(os.environ.get("KEEP_DAYS", "30")))
    stopping = []
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(1))
    signal.signal(signal.SIGINT, lambda *_: stopping.append(1))
    print("执行机已启动", flush=True)
    while not stopping:
        try:
            worker.step()
        except (OSError, Rejected) as e:      # URLError、超时都是 OSError
            print(f"这一轮没成功，稍后再试：{e}", flush=True)
        time.sleep(POLL_SECONDS)
    try:
        worker.stop()
    except OSError as e:
        print(f"退出前没能交上结果：{e}", flush=True)


if __name__ == "__main__":
    main()
