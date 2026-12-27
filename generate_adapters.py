#coding:utf-8
"""由 etf_mom/qmt_adapter.py.tmpl 渲染生成 qmt_adapter_stk.py / qmt_adapter_opt.py。

两个 QMT 适配器共用同一份模板：公共逻辑只维护一处，账户差异用条件块
（#__IF_STK__ / #__IF_OPT__ / #__ELSE__ / #__ENDIF__）和占位符表达。

QMT 沙箱禁止 import 本地 .py，所以这两个适配器必须在构建期"展开"成
单文件——本脚本就是那个展开器。改动适配器逻辑时编辑 etf_mom/qmt_adapter.py.tmpl，
再运行：python generate_adapters.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
TPL_PATH = os.path.join(HERE, "etf_mom", "qmt_adapter.py.tmpl")

from etf_mom.project_config import merge_settings, read_config, strategy_id
from etf_mom.shm_protocol import PROTO_VERSION, TAG_SECRET

_ACCOUNT_DEFAULTS = {
    "stk": {"account": "", "account_type": "STOCK"},
    "opt": {"account": "", "account_type": "STOCK_OPTION"},
}

_MARKERS = ("#__IF_STK__", "#__IF_OPT__", "#__ELSE__", "#__ENDIF__")
_PLACEHOLDERS = ("__PROFILE__", "__ACCOUNT_NAME__", "__ACCOUNT__", "__ACCOUNT_TYPE__",
                 "__TAG_SECRET__", "__STRATEGY_ID__", "__PROTO_VERSION__")


def adapter_values(config):
    sid = strategy_id(config)
    accounts = merge_settings(_ACCOUNT_DEFAULTS, config["qmt"], "qmt")
    return {profile: dict(accounts[profile], profile=profile, account_name=name, strategy_id=sid)
            for profile, name in (("stk", "股票"), ("opt", "股票期权"))}


def render(template, vals):
    """按 profile 展开条件块并替换占位符，返回生成后的源码文本。"""
    template = template.replace("\r\n", "\n").replace("\r", "\n")
    out = []
    stack = []  # 条件栈：True 表示当前分支命中该 profile
    for raw in template.split("\n"):
        line = raw.rstrip("\n")
        marker = line.strip()
        if marker in _MARKERS:
            if marker == "#__IF_STK__":
                stack.append(vals["profile"] == "stk")
            elif marker == "#__IF_OPT__":
                stack.append(vals["profile"] == "opt")
            elif marker == "#__ELSE__":
                stack[-1] = not stack[-1]
            else:  # #__ENDIF__
                stack.pop()
            continue
        if stack and not all(stack):
            continue
        out.append(line)

    text = "\n".join(out) + "\n"
    text = text.replace("__PROFILE__", vals["profile"])
    text = text.replace("__ACCOUNT_NAME__", vals["account_name"])
    text = text.replace("__ACCOUNT_TYPE__", json.dumps(vals["account_type"]))
    text = text.replace("__ACCOUNT__", json.dumps(vals["account"]))
    text = text.replace("__TAG_SECRET__", TAG_SECRET)
    text = text.replace("__STRATEGY_ID__", json.dumps(vals["strategy_id"]))
    text = text.replace("__PROTO_VERSION__", str(PROTO_VERSION))

    # 自检：确保没有遗漏的占位符或条件块标记
    for ph in _PLACEHOLDERS:
        assert ph not in text, "占位符 %s 未替换" % ph
    for mk in _MARKERS:
        assert mk not in text, "条件块标记 %s 残留" % mk
    return text


def main():
    values = adapter_values(read_config())
    with open(TPL_PATH, "r", encoding="utf-8") as f:
        template = f.read()
    for prof in ("stk", "opt"):
        body = render(template, values[prof])
        target = os.path.join(HERE, "qmt_adapter_%s.py" % prof)
        with open(target, "w", encoding="utf-8", newline="\n") as f:
            f.write(body)
        print("generated %-20s %d bytes" % (os.path.basename(target),
                                            len(body.encode("utf-8"))))


if __name__ == "__main__":
    main()
