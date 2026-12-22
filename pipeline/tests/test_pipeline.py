"""python -m unittest discover -s pipeline/tests：像平台那样，一步一步把六个脚本真的跑一遍。"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parents[1]
STEPS = {1: ("check.py", {"plan": 40}), 2: ("crop.py", {"size": 128}), 3: ("motion.py", {"threshold": 8.0}),
         4: ("denoise.py", {"frames": 8, "strength": 0.4}), 5: ("sample.py", {"samples": 2}), 6: ("publish.py", {})}


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = Path(tempfile.mkdtemp())
        cls.env = {**os.environ, "DATA_DIR": str(cls.data)}
        subprocess.run([sys.executable, HERE / "make_raw.py", "demo", "--n", "120"], env=cls.env, check=True, stdout=subprocess.DEVNULL)
        cls.truth = json.loads((cls.data / "truth" / "demo.json").read_text(encoding="utf-8"))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.data)

    def step(self, n, run, remove=(), ok=True, **params):
        out = Path(tempfile.mkdtemp(dir=self.data))
        (out / "in.json").write_text(json.dumps({"source": "demo", "run": run, "step": n, "remove": list(remove)}), encoding="utf-8")
        script, default = STEPS[n]
        args = [x for k, v in {**default, **params}.items() for x in (f"--{k}", str(v))]
        r = subprocess.run([sys.executable, HERE / script, *args], capture_output=True, text=True,
                           env={**self.env, "TASK_INPUT": str(out / "in.json"), "TASK_OUTPUT_DIR": str(out)})
        self.assertEqual(r.returncode == 0, ok, r.stderr)
        path = out / "report.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else r.stderr

    def folder(self, run, n):
        return self.data / "runs" / str(run) / str(n)

    def test_whole_pipeline(self):
        before = {f: f.read_bytes() for f in (self.data / "raw").rglob("*.npy")}
        checked = self.step(1, 1)
        bad = [i["id"] for i in checked["items"]]
        self.assertEqual(sorted(bad), sorted(self.truth["bad"]))            # 故意放的坏文件全部找到，没有冤枉好的
        self.step(2, 1, bad)
        self.assertEqual(len(list(self.folder(1, 2).iterdir())), checked["counts"]["total"])
        motion = self.step(3, 1)
        auto = {i["id"] for i in motion["items"] if i["checked"]}
        truth = set(self.truth["moving"])
        self.assertGreater(len(auto & truth) / len(truth), 0.7)
        self.step(4, 1, truth)                                              # 人看图以后改成正确的
        self.assertEqual({f.name for f in self.folder(1, 4).iterdir()} & truth, set())
        sampled = self.step(5, 1)
        self.assertEqual(len(sampled["items"]), 6)
        dropped = sampled["items"][0]["id"]
        done = self.step(6, 1, [dropped])
        manifest = (self.folder(1, 6) / "manifest.json").read_bytes()
        self.assertEqual(done["digest"], hashlib.sha256(manifest).hexdigest())
        names = json.loads(manifest)
        self.assertEqual(len(names), done["counts"]["total"])
        self.assertNotIn(dropped, names)
        self.assertEqual(sum(v for k, v in done["counts"].items() if k != "total"), done["counts"]["total"])
        for name, digest in names.items():
            self.assertEqual(hashlib.sha256((self.folder(1, 6) / name).read_bytes()).hexdigest(), digest)
        self.assertEqual(np.load(self.folder(1, 6) / next(iter(names))).shape, (128, 128))
        for n, remove in ((4, truth), (5, ()), (6, [dropped])):             # 重跑：结果完全一样，也不留多余的目录
            again = self.step(n, 1, remove)
        self.assertEqual(again["digest"], done["digest"])
        self.assertEqual(sorted(p.name for p in self.folder(1, 6).parent.iterdir()), list("123456"))
        self.assertEqual({f: f.read_bytes() for f in (self.data / "raw").rglob("*.npy")}, before)      # 原始数据没有动过

    def test_failed_step_leaves_nothing_and_keeps_the_old_result(self):
        checked = self.step(1, 2)
        bad = [i["id"] for i in checked["items"]]
        self.assertIn("裁不出", self.step(2, 2, bad, ok=False, size=999))
        self.assertEqual([p.name for p in self.folder(2, 1).parent.iterdir()], ["1"])
        self.step(2, 2, bad)
        self.step(2, 2, bad, ok=False, size=999)                            # 重跑失败，上一次的结果还在
        self.assertEqual(len(list(self.folder(2, 2).iterdir())), checked["counts"]["total"])
        self.assertIn("同名", self.step(2, 2, [b for b in bad if self.truth["bad"][b] != "同名"], ok=False))

    def test_strength_trades_noise_for_detail(self):
        bad = [i["id"] for i in self.step(1, 3)["items"]]
        self.step(2, 3, bad)
        self.step(3, 3)
        result = {}
        for strength in (0.4, 2.0):
            self.step(4, 3, self.truth["moving"], strength=strength)
            self.step(5, 3)
            out = max(self.data.glob("tmp*"), key=lambda p: p.stat().st_mtime_ns)
            result[strength] = json.loads((out / "metrics.json").read_text())
        self.assertLess(result[0.4]["noise_after"], result[0.4]["noise_before"] / 2)
        self.assertGreater(result[0.4]["edges_kept"], 0.8)
        self.assertLess(result[2.0]["edges_kept"], 0.5)                     # 强度太大，边缘没了



class LabelTest(unittest.TestCase):
    """预标注和导出。用三张自己画的图：两张有发热的目标，一张没有。"""

    def setUp(self):
        self.data = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.data)
        folder = self.data / "runs/1/6"
        folder.mkdir(parents=True)
        noise = np.random.default_rng(0)
        self.truth = {"a.npy": [20, 30, 50, 60], "b.npy": [90, 10, 110, 40], "c.npy": None}
        for name, box in self.truth.items():
            img = 6000 + noise.normal(size=(128, 160)) * 20
            if box:
                img[box[1]:box[3], box[0]:box[2]] += 900
            np.save(folder / name, img.astype(np.uint16))
        hashes = {n: hashlib.sha256((folder / n).read_bytes()).hexdigest() for n in self.truth}
        (folder / "manifest.json").write_text(json.dumps(hashes))
        self.task = {"job": 7, "dataset": "runs/1/6", "digest": hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()}

    def run_script(self, script, ok=True, **more):
        out = Path(tempfile.mkdtemp(dir=self.data))
        (out / "in.json").write_text(json.dumps({**self.task, **more}), encoding="utf-8")
        r = subprocess.run([sys.executable, HERE / script], capture_output=True, text=True, env={
            **os.environ, "DATA_DIR": str(self.data), "TASK_INPUT": str(out / "in.json"), "TASK_OUTPUT_DIR": str(out)})
        self.assertEqual(r.returncode == 0, ok, r.stderr)
        return json.loads((out / "report.json").read_text(encoding="utf-8")) if ok else r.stderr

    def test_prelabel_then_export(self):
        pre = self.run_script("prelabel.py")
        self.assertEqual((pre["width"], pre["height"]), (160, 128))
        for box, truth in zip(pre["boxes"], self.truth.values()):
            if truth is None:
                continue
            self.assertLessEqual(max(abs(p - q) for p, q in zip(box, truth)), 4, (box, truth))
        self.assertEqual(sorted(p.name for p in (self.data / "labels/7/preview").iterdir()), ["000000.jpg", "000001.jpg", "000002.jpg"])

        boxes = list(self.truth.values())
        done = self.run_script("export_labels.py", boxes=boxes)
        out = self.data / "labels/7/data"
        self.assertEqual(done["counts"], {"total": 3, "有目标": 2})
        self.assertEqual(json.loads((out / "labels.json").read_text()), self.truth)
        manifest = (out / "manifest.json").read_bytes()
        self.assertEqual(done["digest"], hashlib.sha256(manifest).hexdigest())
        for name, digest in json.loads(manifest).items():
            self.assertEqual(hashlib.sha256((out / name).read_bytes()).hexdigest(), digest)
        self.assertEqual(self.run_script("export_labels.py", boxes=boxes)["digest"], done["digest"])        # 重跑结果一样
        self.assertIn("个框", self.run_script("export_labels.py", ok=False, boxes=boxes[:2]))

    def test_changed_data_is_refused(self):
        (self.data / "runs/1/6/manifest.json").write_text("{}")
        self.assertIn("和发布时不一样", self.run_script("prelabel.py", ok=False))


if __name__ == "__main__":
    unittest.main()
