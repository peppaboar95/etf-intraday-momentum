# 复制为 config_local.py 后再填写。请勿分享填好的文件或生成的账户脚本。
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
