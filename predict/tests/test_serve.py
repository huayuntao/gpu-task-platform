"""推理服务的协议和缓存。真实模型的测试要显卡和模型文件：SAM2=<模型目录> python -m unittest discover -s predict/tests"""
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))
import serve


class Served(unittest.TestCase):

    def start(self, model, cache):
        self.service = serve.Service(model, cache)
        server = ThreadingHTTPServer(("127.0.0.1", 0), serve.handler(self.service))
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}"

    def ask(self, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        try:
            with urllib.request.urlopen(urllib.request.Request(self.url + path, data), timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            return e.code


class ServeTest(Served):

    def test_features_are_kept_and_the_least_used_go_first(self):
        self.start(serve.Fake("0,0,0"), 2)
        self.assertEqual(self.ask("/decode", {"items": [["1/0", 50, 40]]}), {"boxes": ["miss"]})
        self.ask("/encode", {"images": ["1/0", "1/1"]})
        self.assertEqual(self.ask("/decode", {"items": [["1/0", 50, 40]]}), {"boxes": [[40, 30, 60, 50]]})
        self.ask("/encode", {"images": ["1/2"]})                                # 放不下了，扔掉最久没用的 1/1
        self.assertEqual(self.ask("/decode", {"items": [["1/1", 5, 5], ["1/0", 50, 40], ["1/2", 50, 40]]})["boxes"],
                         ["miss", [40, 30, 60, 50], [40, 30, 60, 50]])
        self.assertEqual(self.ask("/health"), {"model": "fake", "cached": 2, "encoded": 3, "decoded": 3, "batches": 2})

    def test_many_requests_for_one_image_compute_it_once(self):
        self.start(serve.Fake("50,0,0"), 5)
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda _: self.ask("/encode", {"images": ["1/0"]}), range(8)))
        self.assertEqual(self.service.encoded, 1)

    def test_bad_requests_do_not_stop_it(self):
        self.start(serve.Fake("0,0,0"), 5)
        self.assertEqual([self.ask("/encode", {}), self.ask("/decode", {"items": [[1]]}), self.ask("/nope", {}), self.ask("/nope")], [400, 400, 404, 404])
        self.assertEqual(self.ask("/health")["cached"], 0)
        with self.assertRaises(ValueError):
            serve.image_path("../../etc/passwd")


@unittest.skipUnless(os.environ.get("SAM2"), "没有指定模型目录")
class Sam2Test(Served):

    def test_real_model_finds_the_object(self):
        import numpy as np
        from PIL import Image
        serve.DATA = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, serve.DATA)
        folder = serve.DATA / "labels/1/preview"
        folder.mkdir(parents=True)
        noise = np.random.default_rng(0)
        truth = [[30, 40, 80, 70], [100, 20, 130, 90]]
        for i, (x1, y1, x2, y2) in enumerate(truth):
            img = noise.normal(90, 6, (128, 160))                               # 宽和高不一样，坐标写反了会发现
            img[y1:y2, x1:x2] += 110
            Image.fromarray(np.clip(img, 0, 255).astype(np.uint8)).save(folder / f"{i:06d}.jpg", quality=90)
        self.start(serve.Sam2(os.environ["SAM2"]), 5)
        self.ask("/encode", {"images": ["1/0", "1/1"]})
        boxes = self.ask("/decode", {"items": [["1/1", 115, 55], ["1/0", 55, 55], ["1/1", 110, 40]]})["boxes"]
        for box, want in zip(boxes, [truth[1], truth[0], truth[1]]):
            self.assertLessEqual(max(abs(a - b) for a, b in zip(box, want)), 2, (box, want))
        self.assertEqual(self.ask("/encode", {"images": ["1/7"]}), 400)         # 没有这张图


if __name__ == "__main__":
    unittest.main()
