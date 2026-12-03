from __future__ import annotations

import json
import os
import sys

from bakery_ingredient_recall.copurchase_receipt_audit import ReceiptGovernanceError
from bakery_ingredient_recall.commands import main


def _configure_stdio() -> None:
    os.environ.setdefault("PYTHONUTF8", "1")
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(encoding="utf-8")
            except OSError:
                pass


def run_cli() -> int:
    _configure_stdio()
    try:
        return main(sys.argv[1:])
    except KeyboardInterrupt:
        return 130
    except BrokenPipeError:
        return 0
    except ReceiptGovernanceError as exc:
        # 共购小票治理领域错误：输出与 HTTP 一致的错误契约，并按状态码映射退出码
        print(json.dumps({"ok": False, **exc.to_dict()}, ensure_ascii=False, indent=2, sort_keys=True))
        status = int(getattr(exc, "http_status", 400) or 400)
        return 3 if status == 409 else 2


if __name__ == "__main__":
    raise SystemExit(run_cli())
