"""verify_board.py 하네스의 뼈대 검사 — 브라우저 없이 도는 부분만 확인한다.

목적: 보드를 개편할 때 하네스가 조용히 어긋나지 않게 한다(선택자·검사 집계·탭 이름).
브라우저를 띄우는 실행 자체는 `python3 scripts/verify_board.py` 로 따로 돌린다.
"""
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "verify_board.py"


def load_harness():
    spec = importlib.util.spec_from_file_location("verify_board", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class VerifyBoardHarnessTest(unittest.TestCase):
    def setUp(self):
        self.mod = load_harness()

    def test_checklist_summary(self):
        checks = self.mod.Checklist()
        checks.add("통과", True)
        checks.add("실패", False, {"why": 1})
        self.assertEqual(checks.summary(), {"total": 2, "passed": 1, "failed": 1, "ok": False})
        self.assertEqual([item["name"] for item in checks.failures], ["실패"])
        self.assertEqual(checks.failures[0]["detail"], {"why": 1})

    def test_probe_selectors_match_shell(self):
        """하네스가 의존하는 하단 독·엑셀 버튼 선택자가 실제 문서에 있는지."""
        html = (ROOT / "docs" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="pickle-bottom-dock"', html)
        self.assertIn('id="exportXlsxBtn"', html)
        self.assertEqual(self.mod.DOCK_SIZE, 7)
        self.assertIn("pickle-bottom-dock .pdk-i", self.mod.METRICS_JS)

    def test_tab_labels_present(self):
        html = (ROOT / "docs" / "index.html").read_text(encoding="utf-8")
        for label in ("한눈에 보기", "개인 수급 TOP 20", "기간별 수익률 TOP 20"):
            self.assertIn(label, html)

    def test_pixel_helper(self):
        self.assertEqual(self.mod._px("102px"), 102.0)
        self.assertEqual(self.mod._px(""), 0.0)
        self.assertEqual(self.mod._px("n/a"), 0.0)


if __name__ == "__main__":
    unittest.main()
