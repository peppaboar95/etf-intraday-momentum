"""引擎控制台排版。只接收展示数据，不读取策略状态。"""
import os
import shutil
import sys
import unicodedata
from itertools import zip_longest


def columns():
    # 留一格，避免 Windows 终端写满最后一列后自动再换一次行。
    return max(40, min(120, shutil.get_terminal_size((111, 25)).columns - 1))


def width(text):
    return sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in text)


def pad(text, size):
    return text + " " * (size - width(text))


def wrap(text, size):
    """尽量在词间换行。长编号和异常详情保留全部字符。"""
    while text:
        used = split = boundary = 0
        for i, c in enumerate(text):
            used += width(c)
            if used > size:
                break
            if c == " ":
                split = i
                if i and text[i - 1] == " ":
                    boundary = i
        else:
            break
        if boundary >= i // 2 and boundary:
            split = boundary
        cut = split if split and split >= i // 2 else max(i, 1)
        yield text[:cut].rstrip()
        text = text[cut:].lstrip()
    yield text


def table(books, size):
    """每列一个标的。不同标的可有独立的对冲、估值和成交附注。"""
    per_row = max(1, (size - 10) // 34)
    for start in range(0, len(books), per_row):
        group = books[start:start + per_row]
        cell = (size - 10) // len(group) - 3
        rule = ("  " + "-" * 9 + ("+" + "-" * (cell + 2)) * len(group))[:size]
        if not start:
            yield rule
        for key in group[0]:
            values = [book[key] or "" for book in group]
            if not any(values):
                continue
            if any(width(v) > cell for v in values):
                compact = [v.replace(" / ", "/") for v in values]
                values = [v.replace("  ", " ") if width(v.replace("  ", " ")) <= cell else v
                          for v in compact]
            # 同行的多组指标按中文显示宽度对齐；空间不足时保留紧凑原文。
            parts = [v.split("  ") for v in values]
            if len(parts) > 1 and len(parts[0]) > 1 and all(len(v) == len(parts[0]) for v in parts):
                widths = [max(map(width, col)) for col in zip(*parts)]
                if sum(widths) + 2 * (len(widths) - 1) <= cell:
                    values = ["  ".join(pad(s, w) for s, w in zip(row, widths)).rstrip() for row in parts]
            label = key
            for row in zip_longest(*(wrap(v or "-", cell) for v in values), fillvalue=""):
                yield ("  " + pad(label, 8) + " | " + " | ".join(pad(v, cell) for v in row)).rstrip()
                label = ""
        yield rule


def dashboard(header, summary, books, details):
    size = columns()
    if width(header) > size - 11:
        header = header.replace("  |  ", "  ")
    lines = list(wrap(header, size - 11))
    for line in summary:
        lines.extend("  " + s for s in wrap(line, size - 2))
    lines.extend(table(books, size))
    for label, detail in details:
        if width(detail) > size - 13:
            detail = detail.replace("   ", " ")
        for part in wrap(detail, size - 13):
            lines.append("  " + pad(label, 8) + " | " + part)
            label = ""
    return "\n".join(lines)


def supports_color():
    if "NO_COLOR" in os.environ or os.environ.get("TERM") == "dumb":
        return False
    if not getattr(sys.stdout, "isatty", lambda: False)():
        return False
    if os.name != "nt":
        return True
    # 只检测当前 stdout，不改变宿主的控制台模式。
    try:
        import ctypes
        import msvcrt
        mode = ctypes.c_uint()
        handle = ctypes.c_void_p(msvcrt.get_osfhandle(sys.stdout.fileno()))
        return bool(ctypes.windll.kernel32.GetConsoleMode(handle, ctypes.byref(mode))
                    and mode.value & 4)
    except (AttributeError, OSError, ValueError):
        return False


def message(stamp, msg):
    color = supports_color()

    def paint(text, style):
        return f"\033[{style}m{text}\033[0m" if color else text

    prefix = paint(f"[{stamp}]", "90") + " "
    if msg.startswith("[心跳]"):
        if not color:
            return prefix + msg
        lines = []
        for line in msg.splitlines():
            if line.startswith(("  ---", "  通道", "  行情", "  落盘")):
                line = paint(line, "90")
            elif line.startswith(("  标的", "  累计", "  盈亏")):
                line = paint(line, "1;36")
            elif line.startswith("  风险") or "禁交易" in line:
                line = paint(line, "1;33")
            elif line.startswith("[心跳]"):
                line = paint(line, "1")
            lines.append(line)
        return prefix + "\n".join(lines)

    tag, sep, body = msg.partition("] ")
    if not sep or not tag.startswith("[") or width(tag) > 11:
        tag, body = "[引擎", msg
    warning = any(word in msg for word in ("警告", "拒单", "失败", "异常", "超时", "暂停", "!!!"))
    size = columns() - 11
    label = pad(tag + "]", 10) + " "
    indent = "\n" + " " * (11 + width(label))
    parts = [p for line in body.split("\n") for p in wrap(line, size - width(label))]
    return prefix + paint(label, "1;33" if warning else "36") + indent.join(parts)
