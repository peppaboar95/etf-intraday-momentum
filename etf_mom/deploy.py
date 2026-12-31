"""分享包与联网安装入口。仅依赖标准库，不导入引擎或读取本机配置。"""

import os
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "ETF日内动量"

# 新增部署文件时显式列入清单。不要遍历项目目录或复制本机的示例文件。
FILES = (
    "一键启动.cmd", "一键安装依赖.cmd", "README.md", "docs/控制台预览.html",
    "engine.py", "market_adapter.py", "generate_adapters.py",
    "requirements.in", "requirements.txt", "etf_mom/qmt_adapter.py.tmpl",
    *(f"etf_mom/{name}.py" for name in (
        "__init__", "account_guard", "alerts", "console_view", "deploy", "exposure", "market_store",
        "operations", "order_pricing", "portfolio", "project_config", "recovery",
        "shm_protocol", "trading_fees",
    )),
    "tests/__init__.py",
    *(f"tests/test_{name}.py" for name in (
        "account_guard", "console_view", "deploy", "engine", "exposure", "fast_market", "operations",
        "order_pricing", "portfolio", "safety", "trade_amounts",
    )),
)

EXAMPLE = '''# 复制为 config_local.py 后再填写。请勿分享填好的文件或生成的账户脚本。
# 以下标的和金额仅为示例，启用前请核对自己的参数。
CONFIG = {
    "engine": {
        "strategy_id": "etf_mom",
        "instruments": [
            {"index_code": "000905.SH", "etf_code": "510500.SH", "opt_underlying": "510500.SH",
             "priority": 1, "strategy_capital": 300000, "enabled": True},
            {"index_code": "399006.SZ", "etf_code": "159915.SZ", "opt_underlying": "159915.SZ",
             "priority": 2, "strategy_capital": 300000, "enabled": True},
        ],
    },
    "market": {"TQ_AUTH_USER": "", "TQ_AUTH_PASSWORD": ""},
    "qmt": {
        "stk": {"account": "", "account_type": "STOCK"},
        "opt": {"account": "", "account_type": "STOCK_OPTION"},
    },
    # 自行设置随机通道后缀，仅用英文字母、数字、下划线和短横线。更改后重新生成适配器。
    "ipc": {"tag_secret": ""},
}
'''


def pack(root):
    root = root.resolve()
    for name in FILES:
        src = root / name
        if not src.is_file() or src.resolve() != src or src.stat().st_nlink != 1:
            raise ValueError(f"必要文件缺失或为链接：{name}")

    out = root / "dist"
    out.mkdir(exist_ok=True)
    if out.resolve() != out:
        raise ValueError("dist 不能是链接目录")
    stem = f"{PROJECT}_分享部署_{datetime.now():%Y%m%d_%H%M%S}"
    with tempfile.TemporaryDirectory(dir=out) as staging:
        temp = Path(staging) / "package.zip"
        with ZipFile(temp, "w", compression=ZIP_DEFLATED) as archive:
            for name in FILES:
                archive.write(root / name, f"{PROJECT}/{name}")
            archive.writestr(f"{PROJECT}/config_example.py", EXAMPLE)
        with ZipFile(temp) as archive:
            bad = archive.testzip()
            if bad:
                raise BadZipFile(f"文件校验失败：{bad}")
        target = out / f"{stem}.zip"
        index = 1
        while target.exists():
            index += 1
            target = out / f"{stem}_{index}.zip"
        temp.rename(target)
    return target


def install(root):
    lock = root / "requirements.txt"
    if not lock.is_file():
        raise ValueError("缺少 requirements.txt，请重新解压完整分享包")
    env = root / ".venv"
    python = env / "Scripts" / "python.exe"
    if not env.exists():
        if sys.version_info[:2] != (3, 13) or sys.maxsize <= 2**32 or sys.implementation.name != "cpython":
            raise ValueError("请安装 Windows x64 CPython 3.13，并检查 IM_PYTHON")
        print("正在创建项目虚拟环境…", flush=True)
        subprocess.run([sys.executable, "-I", "-m", "venv", env], check=True)
    if not python.is_file() or not (env / "pyvenv.cfg").is_file():
        raise ValueError(".venv 不完整，请检查该目录后重试")

    # 复用时也要验证虚拟环境，避免意外安装到系统 Python。
    check = subprocess.run([python, "-I", "-c", (
        "import sys, pathlib; sys.exit(not (sys.version_info[:2] == (3, 13) "
        "and sys.implementation.name == 'cpython' and sys.maxsize > 2**32 "
        "and sys.prefix != sys.base_prefix and pathlib.Path(sys.prefix).samefile(sys.argv[1])))"
    ), env])
    if check.returncode:
        raise ValueError(".venv 必须是项目内的 64 位 CPython 3.13 虚拟环境")
    print(f"安装到 {python}", flush=True)
    pip = [python, "-I", "-m", "pip", "--disable-pip-version-check"]
    subprocess.run([*pip, "install", "--require-hashes", "-r", lock], check=True)
    subprocess.run([*pip, "check"], check=True)
    print("依赖安装及检查通过。")
    if (root / "config_local.py").exists():
        print("已保留现有 config_local.py。")
    elif (root / "config_example.py").exists():
        print("请复制 config_example.py 为 config_local.py，填写后选择菜单 3、4。")
    override = os.environ.get("IM_PYTHON")
    if override and Path(override).resolve() != python.resolve():
        print(f"[提示] 启动器优先使用 IM_PYTHON={override}。要使用项目环境，请清除该变量或改为 {python}")


def main(action):
    try:
        if action == "pack":
            print(f"分享部署包已生成：{pack(ROOT)}")
        elif action == "install":
            install(ROOT)
        else:
            raise ValueError("请选择 pack 或 install")
    except subprocess.CalledProcessError as exc:
        print(f"[失败] 安装步骤退出码 {exc.returncode}，请查看上方错误信息。", file=sys.stderr)
        return 1
    except (OSError, ValueError, BadZipFile) as exc:
        print(f"[失败] {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) == 2 else ""))
