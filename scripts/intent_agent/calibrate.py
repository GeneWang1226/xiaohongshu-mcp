"""真实向量后端的意图分级校准（可选运行，不参与单测）。

用法：uv run python calibrate.py
输出每条样本的判定、置信度、margin 与逐层轨迹，以及总体准确率。
调参原则是补充代表性样例/易混淆对照样例，而不是加关键词规则。
"""

from embedder import create_embedder
from router import IntentRouter

CASES = [
    ("这个卖多少钱呀，有价目表吗", "high"),
    ("想问一下怎么下单，能包邮吗", "high"),
    ("品牌方想找你合作一期，方便对接吗", "high"),
    ("可以预约下周三吗，还有名额吗", "high"),
    ("能按我的情况定制一份方案吗", "high"),
    ("买了以后有问题该找谁跟进", "high"),
    ("你们这是虚假宣传，我要投诉", "review"),
    ("加个微信私聊，我把二维码发你", "review"),
    ("能保证一定有效吗，敢写进合同吗", "review"),
    ("写得太好了，收藏了", "none"),
    ("哈哈哈", "none"),
    ("蹲", "none"),
    ("点赞收藏", "none"),
    ("太赞了", "none"),
    ("请问第二步具体怎么操作，能展开讲讲吗", "optional"),
    ("我试了一周，早上做效果更明显，分享一下", "optional"),
    ("求更新下一期，等很久了", "optional"),
    ("这个和之前那篇的方法有什么区别呀", "optional"),
    ("有没有适合新手的简化版本", "optional"),
]


def main():
    router = IntentRouter(create_embedder())
    print("backend:", router.info()["backend"], "samples:", router.info()["sample_count"])
    print("warmup:", router.warmup())
    ok = 0
    for text, expected in CASES:
        out = router.classify(text)
        hit = out["priority"] == expected
        ok += hit
        detail = (out.get("intent_detail") or {}).get("label", "")
        print(f"{'OK ' if hit else 'BAD'} expect={expected:<8} got={out['priority']:<8} "
              f"score={out['confidence']:.3f} margin={out['margin']:.3f} "
              f"detail={detail:<16} route={'/'.join(out['route'])} | {text}")
    print(f"\naccuracy: {ok}/{len(CASES)} = {ok / len(CASES):.0%}")


if __name__ == "__main__":
    main()
