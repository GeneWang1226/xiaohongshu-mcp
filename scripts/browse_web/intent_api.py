"""意图 Agent 的只读 HTTP 代理（Web 管理接口与 Agent 测试区共用）。

不含应用级单例、不启线程、不写文件，可独立导入做单元测试。
所有请求只转发到 18062 的 /classify、/calibrate 等纯意图接口，
不触碰收件箱、回复账本，也不会向小红书发出任何请求。
"""

import json
import urllib.request

from fastapi import HTTPException

from message_center import intent_agent_url


def agent_request(method, path, body=None, timeout=10):
    """直接转发，异常由调用方决定如何处理。"""
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(intent_agent_url() + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def agent_call(method, path, body=None, timeout=60):
    """转发并把不可达/超时转成可读的 502。"""
    try:
        return agent_request(method, path, body, timeout=timeout)
    except Exception as exc:
        raise HTTPException(status_code=502,
                            detail=f"意图 Agent 不可达: {str(exc)[:200]}")


def test_texts(raw):
    """清洗测试文本：去空行、限长、限条数。"""
    if isinstance(raw, str):
        items = raw.splitlines()
    elif isinstance(raw, list):
        items = raw
    else:
        raise HTTPException(status_code=400, detail="texts 须为数组或换行分隔的文本")
    out = []
    for item in items:
        text = str(item or "").strip()
        if not text:
            continue
        if len(text) > 2000:
            raise HTTPException(status_code=400, detail="单条测试文本最多 2000 字")
        out.append(text)
    if not out:
        raise HTTPException(status_code=400, detail="测试文本不能为空")
    if len(out) > 50:
        raise HTTPException(status_code=400, detail="一次最多测试 50 条文本")
    return out
