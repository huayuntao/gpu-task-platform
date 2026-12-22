"""python -m unittest discover -s worker/tests（要在 Linux 上跑）"""
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import worker as w  # noqa: E402
from worker import Client, Rejected, Worker  # noqa: E402

w.RENEW_SECONDS = 0
w.KILL_AFTER_SECONDS = 0.5


class FakeClient:
    def __init__(self, tasks=(), action="CONTINUE", grace=None):
        self.tasks, self.finished, self.fail, self.action, self.renewed, self.grace = list(tasks), [], [], action, [], grace

    def post(self, path, body):
        if path == "/worker/claim":
            need = self.tasks[0]["gpuNeed"] if self.tasks else None
            fits = self.tasks and (need <= body["freeGpu"] if need else body["freeCpu"] > 0)
            return self.tasks.pop(0) if fits else None
        if path == "/worker/renew":
            self.renewed.append(body)
            return [{"taskId": t["taskId"], "attempt": t["attempt"], "action": self.action, "graceSeconds": self.grace,
                     "savedStep": max((s["step"] for s in t["steps"]), default=None)} for t in body["tasks"]]
        if self.fail:
            raise self.fail.pop(0)
        self.finished.append(body)


def task(task_id, code, gpu=1, idle=0):
    return {"taskId": task_id, "attempt": 1, "gpuNeed": gpu, "command": [sys.executable, "-c", code], "idleLimitS": idle}


def alive(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


class WorkerTest(unittest.TestCase):
    def loop(self, client, done, gpus=("0",)):
        self.dir = tempfile.mkdtemp()
        self.worker = Worker(client, gpus, self.dir)
        deadline = time.time() + 20
        while not done() and time.time() < deadline:
            try:
                self.worker.step()
            except OSError:
                pass
            time.sleep(0.02)
        self.assertTrue(done(), "超时")

    def run_until(self, client, count, gpus=("0",)):
        self.loop(client, lambda: len(client.finished) >= count, gpus)
        return client.finished

    def test_reports_exit_code_and_log(self):
        done = self.run_until(FakeClient([task(1, "print('hello')"), task(2, "raise SystemExit(3)")]), 2)
        self.assertEqual([(d["taskId"], d["exitCode"]) for d in done], [(1, 0), (2, 3)])
        self.assertIn("hello", done[0]["logTail"])
        self.assertEqual(self.worker.free, ["0"])

    def test_task_sees_only_its_gpu_and_no_token(self):
        os.environ["WORKER_TOKEN"] = "secret-token"
        code = "import os;print(os.environ['CUDA_VISIBLE_DEVICES'], 'WORKER_TOKEN' in os.environ)"
        self.assertEqual(self.run_until(FakeClient([task(1, code)]), 1, ("3",))[0]["logTail"].strip(), "3 False")

    def test_steps_are_sent_once_and_the_rest_comes_with_the_result(self):
        code = """
import os, time
f = open(os.environ['TASK_OUTPUT_DIR'] + '/progress.jsonl', 'a')
def write(text):
    f.write(text); f.flush()
write('{"step": 1, "psnr": 20, "note": "x"}\\nbad\\n[1]\\n{"step": 2, "ps')
time.sleep(1)
write('nr": 21}\\n')
time.sleep(1)
write('{"step": 3, "psnr": NaN}\\n{"step": 4, "psnr": 23}\\n')
"""
        client = FakeClient([task(1, code)])
        result = self.run_until(client, 1)[0]
        sent = [s for body in client.renewed for t in body["tasks"] for s in t["steps"]] + result["steps"]
        self.assertEqual(sent, [{"step": 1, "metrics": {"psnr": 20}}, {"step": 2, "metrics": {"psnr": 21}},
                                {"step": 3, "metrics": {}}, {"step": 4, "metrics": {"psnr": 23}}])

    def test_too_many_steps_are_thinned_and_unsaved_ones_are_kept(self):
        folder = Path(tempfile.mkdtemp())
        (folder / "progress.jsonl").write_text("".join('{"step": %d, "loss": 1}\n' % i for i in range(1, 5001)))
        progress = w.Progress(folder)
        steps = [s["step"] for s in progress.pending()]
        self.assertEqual((len(steps), steps[-1], steps), (200, 5000, sorted(steps)))
        progress.saved(None)                                        # 平台没存成，下次重发同样的内容
        self.assertEqual([s["step"] for s in progress.pending()], steps)
        progress.saved(5000)
        self.assertEqual(progress.pending(), [])

    def test_cpu_tasks_run_beside_the_gpu_but_not_too_many(self):
        code = "import os, time; print(repr(os.environ['CUDA_VISIBLE_DEVICES'])); time.sleep(0.5)"
        client = FakeClient([task(1, code), task(2, code, 0), task(3, code, 0), task(4, code, 0)])
        most = []
        self.loop(client, lambda: most.append(sum(not j.gpus for j in self.worker.jobs)) or len(client.finished) == 4)
        self.assertEqual(max(most), 2)                              # 显卡被占着也能跑，同时最多 2 个
        self.assertEqual(sorted(d["logTail"].strip() for d in client.finished), ["''", "''", "''", "'0'"])

    def test_input_file_and_report(self):
        code = """
import json, os
out = os.environ['TASK_OUTPUT_DIR']
given = json.load(open(os.environ['TASK_INPUT'], encoding='utf-8'))
json.dump({'items': given['remove'] * 2}, open(out + '/report.json', 'w'))
"""
        done = self.run_until(FakeClient([{**task(1, code, 0), "input": '{"remove": ["图一"]}'},
                                          task(2, "import os; print('TASK_INPUT' in os.environ)")]), 2)
        self.assertEqual(done[0]["report"], {"items": ["图一", "图一"]})
        self.assertEqual((done[1]["report"], done[1]["logTail"].strip()), (None, "False"))

    def test_code_is_recorded_as_it_was_at_start(self):
        folder = Path(tempfile.mkdtemp())
        (folder / "net.py").write_text("import json\nWIDTH = 16\n")
        (folder / "other.py").write_text("没有用到\n", encoding="utf-8")
        text = "import os, sys\nfrom net import WIDTH\nopen(__file__, 'a').write('# 跑到一半被改了')\nprint(WIDTH)\n"
        (folder / "train.py").write_text(text, encoding="utf-8")
        done = self.run_until(FakeClient([{**task(1, ""), "command": [sys.executable, str(folder / "train.py"), "--x", "1"]},
                                          task(2, "print('没有脚本文件')")]), 2)
        self.assertEqual(done[0]["code"], {"train.py": text, "net.py": "import json\nWIDTH = 16\n"})
        self.assertEqual(done[1]["code"], {})
        (folder / "net.py").write_text("#" * w.CODE_BYTES)
        self.assertEqual(w.read_code(["python", str(folder / "train.py")]), {})       # 太大，不记

    def test_bad_report_is_dropped(self):
        folder = Path(tempfile.mkdtemp())
        for text in ("[1]", "{bad", '{"a": NaN}', '{"a": "' + "x" * w.REPORT_BYTES + '"}'):
            (folder / "report.json").write_text(text)
            self.assertIsNone(w.read_report(folder))

    def test_network_error_keeps_result(self):
        client = FakeClient([task(1, "pass")])
        client.fail = [urllib.error.URLError("断网"), TimeoutError()]
        self.assertEqual(len(self.run_until(client, 1)), 1)

    def test_rejected_result_is_dropped(self):
        client = FakeClient([task(1, "pass"), task(2, "pass")])
        client.fail = [Rejected("409")]
        self.assertEqual([d["taskId"] for d in self.run_until(client, 1)], [2])

    def test_bad_command_does_not_kill_worker(self):
        bad = {"taskId": 1, "attempt": 1, "gpuNeed": 1, "command": ["/no/such/program"]}
        done = self.run_until(FakeClient([bad, task(2, "pass")]), 2)
        self.assertEqual([d["exitCode"] for d in done], [127, 0])
        self.assertIn("命令启动失败", done[0]["logTail"])

    def test_metrics_are_reported_and_bad_ones_never_lose_the_result(self):
        write = "import os;open(os.environ['TASK_OUTPUT_DIR'] + '/metrics.json', 'w').write('''%s''')"
        contents = ['{"psnr": 31.5, "loss": NaN, "ms": Infinity, "note": "x", "big": 1' + "0" * 400 + '}', '{"psnr": ', "[1]", "[" * 9000]
        tasks = [task(i, write % c) for i, c in enumerate(contents)] + [task(9, "pass")]
        done = self.run_until(FakeClient(tasks), 5)
        self.assertEqual([d["exitCode"] for d in done], [0] * 5)
        self.assertEqual([d["metrics"] for d in done], [{"psnr": 31.5}, None, None, None, None])

    def test_next_attempt_can_read_the_last_checkpoint(self):
        save = "import os;open(os.environ['TASK_OUTPUT_DIR'] + '/last.pt', 'w').write('epoch 7');raise SystemExit(1)"
        load = ("import os;d = os.environ.get('TASK_PREV_OUTPUT_DIR');"
                "print(open(d + '/last.pt').read() if d else '从头开始')")
        second = {**task(1, load), "attempt": 2}
        empty = {**task(1, "pass"), "attempt": 3}         # 第 3 次什么也没留下，第 4 次应该去找第 1 次的
        fourth = {**task(1, load), "attempt": 4}
        done = self.run_until(FakeClient([task(1, save), second, empty, fourth, task(2, load)]), 5)
        self.assertEqual([done[i]["logTail"].strip() for i in (1, 3, 4)], ["epoch 7", "epoch 7", "从头开始"])

    def test_preempted_task_gets_time_to_save_a_checkpoint_and_resumes_from_it(self):
        """收到 PREEMPT：按平台给的时间等脚本存好检查点；比取消的等待时间长。下一次执行从检查点接着跑。"""
        code = ("import os,signal,sys,time\n"
                "out = os.environ['TASK_OUTPUT_DIR']\n"
                "def save(*_):\n"
                "    time.sleep(1)\n"                                     # 存检查点要一会儿，比取消的 0.5 秒长
                "    open(out + '/last.pt', 'w').write('epoch 3')\n"
                "    sys.exit(143)\n"
                "signal.signal(signal.SIGTERM, save)\n"
                "prev = os.environ.get('TASK_PREV_OUTPUT_DIR')\n"
                "print(open(prev + '/last.pt').read() if prev else '从头开始', flush=True)\n"
                "time.sleep(0 if prev else 60)\n")
        client = FakeClient([task(1, code)], grace=5)
        self.loop(client, lambda: any(r["tasks"][0]["logTail"].strip() for r in client.renewed))
        client.action = "PREEMPT"
        while not client.finished:
            self.worker.step()
            time.sleep(0.02)
        self.assertEqual(client.finished[0]["exitCode"], 143)
        self.assertEqual(self.worker.free, ["0"])
        client.action, client.tasks = "CONTINUE", [{**task(1, code), "attempt": 2}]
        while len(client.finished) < 2:
            self.worker.step()
            time.sleep(0.02)
        self.assertEqual(client.finished[1]["logTail"].strip(), "epoch 3")

    def test_two_gpus_run_two_tasks_together(self):
        client = FakeClient([task(1, "import time;time.sleep(30)"), task(2, "import time;time.sleep(30)")])
        self.loop(client, lambda: len(getattr(self, "worker", None).jobs) == 2, ("0", "1"))
        self.assertEqual(self.worker.free, [])
        self.worker.stop()

    def test_renew_carries_live_log(self):
        client = FakeClient([task(1, "import time;print('epoch 1', flush=True);time.sleep(30)")])
        self.loop(client, lambda: any("epoch 1" in r["tasks"][0]["logTail"] for r in client.renewed))
        self.worker.stop()

    def test_cancel_kills_stubborn_task_and_its_children(self):
        code = ("import os,signal,subprocess,time;signal.signal(signal.SIGTERM, signal.SIG_IGN);"
                "print(subprocess.Popen(['sleep','60']).pid, flush=True);time.sleep(60)")
        client = FakeClient([task(1, code)])
        self.loop(client, lambda: any(r["tasks"][0]["logTail"].strip() for r in client.renewed))
        child = int(client.renewed[-1]["tasks"][0]["logTail"])
        client.action = "CANCEL"
        deadline = time.time() + 10
        while not client.finished and time.time() < deadline:
            self.worker.step()
            time.sleep(0.02)
        self.assertEqual(client.finished[0]["exitCode"], -9)
        self.assertFalse(alive(child))

    def test_stuck_task_is_stopped_and_never_counted_as_success(self):
        """收到停止信号后正常退出的脚本，退出码是 0，但它没有跑完。"""
        done = self.run_until(FakeClient([task(1, "import signal, sys, threading; signal.signal(signal.SIGTERM, lambda *_: (print('保存'), sys.exit(0)));"
                                                  "print('epoch 1', flush=True); threading.Event().wait()", idle=0.5)]), 1)[0]
        self.assertNotEqual(done["exitCode"], 0)
        self.assertIn("epoch 1", done["logTail"])
        self.assertIn("没有新的输出", done["logTail"].splitlines()[-1])
        self.assertEqual(self.worker.free, ["0"])

    def test_slow_task_that_still_writes_metrics_is_not_stuck(self):
        code = ("import os, time\nfor i in range(8):\n    time.sleep(0.2)\n"
                "    open(os.environ['TASK_OUTPUT_DIR'] + '/progress.jsonl', 'a').write('{\"step\": %d, \"loss\": 1}\\n' % i)")
        self.assertEqual(self.run_until(FakeClient([task(1, code, idle=1)]), 1)[0]["exitCode"], 0)

    def test_old_outputs_are_removed_but_not_those_of_running_tasks(self):
        self.dir = tempfile.mkdtemp()
        old = time.time() - 40 * 86400
        for name in ("5-1", "6-1", "7-1"):
            folder = Path(self.dir, f"{name}-output")
            folder.mkdir()
            (folder / "model.pt").write_text("x")
            log = Path(self.dir, f"{name}.log")
            log.write_text("x")
            if name != "7-1":
                os.utime(folder, (old, old))
                os.utime(log, (old, old))
        Path(self.dir, "note.txt").write_text("x")
        os.utime(Path(self.dir, "note.txt"), (old, old))
        client = FakeClient([{**task(6, "import threading; threading.Event().wait()"), "attempt": 2}])
        worker = Worker(client, ("0",), self.dir, keep_days=30)
        worker.claim()          # 任务 6 重跑，可能正在用上一次的检查点
        worker.clean()
        left = {p.name for p in Path(self.dir).iterdir()}
        worker.stop()
        self.assertFalse({"5-1-output", "5-1.log"} & left)
        self.assertTrue({"6-1-output", "6-1.log", "7-1-output", "7-1.log", "note.txt"} <= left)

    def test_lost_lease_discards_result(self):
        client = FakeClient([task(1, "import time;time.sleep(30)")], action="STOP")
        self.loop(client, lambda: bool(client.renewed) and not self.worker.jobs)
        self.assertEqual((client.finished, self.worker.free), ([], ["0"]))

    def test_restart_kills_only_leftover_process(self):
        leftover = subprocess.Popen(["sleep", "60"], start_new_session=True)
        other = subprocess.Popen(["sleep", "60"], start_new_session=True)
        folder = Path(tempfile.mkdtemp())
        # 第二条的进程号对得上、启动时间对不上：号码被别的进程用了，不能杀
        (folder / "running.json").write_text(
            f'[{{"pid": {leftover.pid}, "start": "{w.start_time(leftover.pid)}"}}, {{"pid": {other.pid}, "start": "1"}}]')
        Worker(FakeClient(), ["0"], folder)
        self.assertEqual(leftover.wait(timeout=5), -9)
        self.assertTrue(alive(other.pid))
        other.kill()
        other.wait()

    def test_client_switches_to_the_next_server(self):
        class Ok(BaseHTTPRequestHandler):
            def do_POST(self):
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"ok": 1}')

            def log_message(self, *_):
                pass

        server = HTTPServer(("127.0.0.1", 0), Ok)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        good = f"http://127.0.0.1:{server.server_port}"
        client = Client(["http://127.0.0.1:1", good], "t")
        self.assertEqual(client.post("/x", {}), {"ok": 1})
        self.assertEqual(client.urls[0], good)
        server.shutdown()


if __name__ == "__main__":
    unittest.main()
