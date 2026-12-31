"""意图路由回归测试：用注入的正交向量验证层级、双闸门与 abstain，不依赖真实模型。"""

import copy
import unittest

from router import IntentRouter, load_spec

SPEC = load_spec()
# 组合向量在每层只命中一个 label，幅度为 1/sqrt(命中层数)，测试专用降低阈值
CASCADE_SPEC = copy.deepcopy(SPEC)
for _layer in CASCADE_SPEC["layers"]:
    _layer["threshold"] = 0.45
LABELS = sorted({label for layer in SPEC["layers"] for label in layer["labels"]})
DIM = len(LABELS)
BASIS = {name: [1.0 if i == j else 0.0 for i in range(DIM)]
         for j, name in enumerate(LABELS)}


def unit(*names):
    vec = [0.0] * DIM
    for name in names:
        for i, v in enumerate(BASIS[name]):
            vec[i] += v
    norm = sum(v * v for v in vec) ** 0.5
    return [v / norm for v in vec]


class FakeEmbedder:
    """把样例文本映射为所属 label 的正交向量；query 由测试注入。"""

    name = "fake:orthogonal"

    def __init__(self):
        self.mapping, self.calls = {}, []

    def register_spec(self, spec):
        for layer in spec["layers"]:
            for label, samples in layer["labels"].items():
                for sample in samples:
                    self.mapping[sample] = BASIS[label]

    def encode(self, texts):
        self.calls.append(list(texts))
        return [self.mapping.get(t, unit("risk") if False else [0.0] * DIM)
                for t in texts]


class RouterTest(unittest.TestCase):
    def setUp(self):
        self.embedder = FakeEmbedder()
        self.embedder.register_spec(SPEC)
        self.router = IntentRouter(self.embedder, SPEC)

    def result(self, *labels):
        self.embedder.mapping["__query__"] = unit(*labels)
        return self.router.classify("__query__")

    def test_spec_has_3_to_5_layers(self):
        info = self.router.info()
        self.assertEqual(len(info["layers"]), 4)
        self.assertTrue(3 <= len(info["layers"]) <= 5)
        self.assertTrue(all(len(x["labels"]) >= 2 for x in info["layers"]))
        self.assertGreater(info["sample_count"], 100)

    def test_risk_stops_at_first_layer(self):
        out = self.result("risk")
        self.assertEqual(out["priority"], "review")
        self.assertEqual(out["route"], ["safety:risk"])
        self.assertEqual(len(out["layers"]), 1)
        self.assertIsNone(out["intent_detail"])

    def test_cascade_by_injected_query(self):
        """逐层注入：每次只让当前层的一个 label 命中，验证级联顺序。"""
        layers = SPEC["layers"]
        for path, expected in [
            (["normal", "business", "price_purchase"], "high"),
            (["normal", "business", "cooperation"], "high"),
            (["normal", "casual", "quality"], "optional"),
            (["normal", "casual", "shallow"], "none"),
        ]:
            mapping = dict(self.embedder.mapping)
            query = unit(*path)
            # 用同一 query 走完整级联：所有命中 label 的组合向量在每层都有唯一最大者
            self.embedder.mapping["__cascade__"] = query
            out = IntentRouter(self.embedder, CASCADE_SPEC).classify("__cascade__")
            self.assertEqual(out["priority"], expected, (path, out["route"]))
            self.assertEqual(len(out["layers"]), len(path))
            self.assertTrue(all(x["confident"] for x in out["layers"]))
            self.assertGreaterEqual(out["confidence"], 0.45)
            self.embedder.mapping = mapping

    def test_business_detail_label_is_reported(self):
        self.embedder.mapping["__cascade__"] = unit("normal", "business", "cooperation")
        out = IntentRouter(self.embedder, CASCADE_SPEC).classify("__cascade__")
        self.assertEqual(out["intent_detail"]["label"], "cooperation")
        self.assertEqual(out["intent_detail"]["layer"], "business_type")

    def test_margin_gate_forces_abstain(self):
        # normal 与 risk 等距：best_score 达标但 margin 不足
        self.embedder.mapping["__tie__"] = unit("normal", "risk")
        out = self.router.classify("__tie__")
        self.assertEqual(out["priority"], "unknown")
        self.assertEqual(out["route"][0], "safety:abstain")
        self.assertTrue(all(x.endswith("abstain") for x in out["route"]))
        self.assertFalse(out["layers"][0]["confident"])
        self.assertEqual(len(out["layers"]), 3)  # 漏斗：不自信则继续下一层

    def test_threshold_gate_forces_abstain(self):
        self.embedder.mapping["__weak__"] = [0.0] * DIM
        out = self.router.classify("__weak__")
        self.assertEqual(out["priority"], "unknown")
        self.assertEqual(out["route"][0], "safety:abstain")
        self.assertEqual(len(out["layers"]), 3)

    def test_reference_vectors_built_once(self):
        self.router.classify("__query__")
        first = len(self.embedder.calls)
        self.router.classify("__query__")
        self.assertEqual(len(self.embedder.calls) - first, 1)  # 只编码 query 一次

    def test_no_backend_abstains_without_keywords(self):
        cold = IntentRouter(None, SPEC)
        out = cold.classify("这个多少钱")
        self.assertFalse(out["available"])
        self.assertEqual(out["priority"], "unknown")
        self.assertEqual(out["error"], "no_embedding_backend")

    def test_embedder_error_is_fail_closed(self):
        class Broken(FakeEmbedder):
            def encode(self, texts):
                raise RuntimeError("embedding 服务不可达")

        broken = Broken()
        broken.register_spec(SPEC)
        out = IntentRouter(broken, SPEC).classify("随便一句话")
        self.assertEqual(out["priority"], "unknown")
        self.assertIn("不可达", out["error"])


if __name__ == "__main__":
    unittest.main()
