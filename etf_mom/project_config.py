"""Read and validate the project's local configuration without logging values."""

import ast
import datetime
import json
import math
import os
import sys
from pathlib import Path


CONFIG_PATH = Path(__file__).resolve().parents[1] / "config_local.py"
_LEGACY_CONFIG_PATH = CONFIG_PATH.with_name("config.local.json")
SECTIONS = ("engine", "market", "qmt", "ipc")
OPTION_DATA_DEFAULTS = {
    "option_quote_sec": 5.0, "delta_max_age": 10.0, "delta_refresh_sec": 1.0,
    "delta_input_lag_sec": 1.0, "delta_etf_move": 0.002, "delta_option_move": 0.03,
    "preheat_strikes": 3, "chain_edge_refresh_sec": 60.0,
}


def validate_option_data(cfg):
    for key in OPTION_DATA_DEFAULTS:
        value = cfg[key]
        if key == "preheat_strikes":
            valid = type(value) is int and value >= 0
        elif key in ("delta_etf_move", "delta_option_move"):
            valid = type(value) in (int, float) and 0 <= value < 1
        else:
            valid = type(value) in (int, float) and 0 < value < math.inf
        if not valid:
            raise ValueError("期权行情参数无效 " + key)


MARKET_CHECK_DEFAULTS = {
    **OPTION_DATA_DEFAULTS,
    "index_code": "000905.SH", "etf_code": "510500.SH", "risk_free_rate": 0.02,
    "lookback_days": 14, "min_hist_days": 14, "stop_rate_n": 250,
    "opt_month_mode": "front", "min_days_expiry": 3,
    "opt_contract_override": {"C": "", "P": ""},
}


def warn_dependency_versions():
    """安装锁只作启动参考，实际可用性由导入和行情预检判断。"""
    try:
        from importlib.metadata import PackageNotFoundError, version
        lines = CONFIG_PATH.with_name("requirements.txt").read_text(encoding="utf-8").splitlines()
    except Exception as exc:
        print(f"[警告] 无法读取依赖版本基准 ({type(exc).__name__})，继续启动", file=sys.stderr)
        return
    for line in lines:
        if not line.strip() or line.lstrip().startswith(("#", "-")):
            continue
        name, sep, expected = line.split()[0].partition("==")
        if not sep:
            continue
        try:
            installed = version(name)
        except PackageNotFoundError:
            installed = "未找到安装记录"
        except Exception as exc:
            installed = f"无法读取版本 ({type(exc).__name__})"
        if installed != expected:
            print(f"[警告] {name} 当前版本 {installed}，参考版本 {expected}，继续启动", file=sys.stderr)


def pick_option_month(day, mode, min_days):
    first = day.replace(day=1)
    fourth_wednesday = first + datetime.timedelta(days=(2 - first.weekday()) % 7 + 21)
    if str(mode).lower() != "next" and (fourth_wednesday - day).days >= min_days:
        return day.strftime("%y%m")
    return (first + datetime.timedelta(days=32)).strftime("%y%m")


def _read_python_config():
    source = CONFIG_PATH.read_text(encoding="utf-8-sig")
    try:
        body = ast.parse(source, filename=CONFIG_PATH.name).body
    except SyntaxError as exc:
        raise ValueError(f"配置文件第 {exc.lineno} 行的 Python 语法有误") from None
    if (len(body) != 1 or not isinstance(body[0], ast.Assign)
            or len(body[0].targets) != 1 or not isinstance(body[0].targets[0], ast.Name)
            or body[0].targets[0].id != "CONFIG"):
        raise ValueError("config_local.py 应只包含 CONFIG 字典赋值及注释")
    try:
        return ast.literal_eval(body[0].value)
    except (TypeError, ValueError, SyntaxError):
        raise ValueError("CONFIG 的值须使用 Python 字面量，例如字符串、数字和 True/False") from None


def read_config():
    try:
        config = _read_python_config()
    except FileNotFoundError:
        try:
            with _LEGACY_CONFIG_PATH.open(encoding="utf-8-sig") as handle:
                config = json.load(handle)
        except FileNotFoundError:
            config = {}
        except (OSError, UnicodeError, json.JSONDecodeError):
            raise ValueError("无法读取旧版 JSON 配置，请检查文件权限、编码和格式") from None
    except (OSError, UnicodeError):
        raise ValueError("无法读取 config_local.py，请检查文件权限和编码") from None
    if (not isinstance(config, dict) or config.keys() - set(SECTIONS)
            or any(not isinstance(section, dict) for section in config.values())):
        raise ValueError("配置只接受 engine、market、qmt 和 ipc 字典")
    return {name: config.get(name, {}) for name in SECTIONS}


def merge_settings(defaults, overrides, section):
    if overrides.keys() - defaults.keys():
        raise ValueError(f"配置的 {section} 含有未知配置项")
    result = dict(defaults)
    for key, value in overrides.items():
        default = defaults[key]
        name = f"{section}.{key}"
        if isinstance(default, dict) and isinstance(value, dict):
            result[key] = merge_settings(default, value, name)
        elif (isinstance(default, tuple) and isinstance(value, (list, tuple))
              and all(isinstance(v, str) for v in value)):
            result[key] = tuple(value)
        elif isinstance(default, float) and type(value) in (int, float) and math.isfinite(value):
            result[key] = value
        elif type(default) is type(value) and not isinstance(value, (dict, float, tuple)):
            result[key] = value
        else:
            raise ValueError(f"配置的 {name} 格式无效")
    return result


def strategy_id(config):
    name = os.getenv("IM_STRATEGY_ID", config["engine"].get("strategy_id", "default"))
    if not isinstance(name, str) or not name.strip():
        raise ValueError("策略标识 strategy_id 必须是非空字符串")
    return name
