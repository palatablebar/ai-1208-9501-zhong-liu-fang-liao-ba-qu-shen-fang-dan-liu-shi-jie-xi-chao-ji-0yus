from __future__ import annotations

import base64
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from onco_plan_stream.cli import main as cli_main
from onco_plan_stream.coordinator import OncoPlanReviewCoordinator
from onco_plan_stream.http_api import create_http_server


def _http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_cli_http_")
        self.data_dir = Path(self._tmp.name)
        self.coord = OncoPlanReviewCoordinator(data_dir=self.data_dir / "srv")
        self.server = create_http_server("127.0.0.1", 0, self.coord)
        self.port = self.server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=3)
        self.coord.close()
        self._tmp.cleanup()

    def test_cli_demo_returns_ok_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["demo", "--data-dir", str(self.data_dir / "cli_demo")])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["ok"])
        self.assertTrue(data["three_way_equivalence_ok"])
        self.assertGreaterEqual(data["overdose_early_intercepts"], 1)

    def test_cli_bench_completes_fast_with_metrics(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "120", "--data-dir", str(self.data_dir / "cli_bench")])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["ok"])
        self.assertEqual(data["items"], 120)
        self.assertLess(data["wall_seconds"], 5.0)

    def test_cli_fuzz_passes_invariants(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(
                ["fuzz", "--seed", "19", "--iterations", "8", "--data-dir", str(self.data_dir / "cli_fuzz")]
            )
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["ok"])
        self.assertEqual(data["equivalence_failed"], 0)

    def test_http_healthz_and_routes_on_ephemeral_port(self) -> None:
        status_h, health = _http_json(f"{self.base_url}/healthz")
        self.assertEqual(status_h, 200)
        self.assertTrue(health["ok"])
        self.assertEqual(health["db_wal_mode"], "wal")

        status_r, routes = _http_json(f"{self.base_url}/routes")
        self.assertEqual(status_r, 200)
        paths = {entry["path"] for entry in routes["routes"]}
        self.assertIn("/api/v1/protocols", paths)
        self.assertIn("/api/v1/sessions", paths)
        self.assertIn("/api/v1/quarantine", paths)

    def test_http_session_streaming_approve_and_overdose_intercept(self) -> None:
        st_open, opened = _http_json(
            f"{self.base_url}/api/v1/sessions",
            method="POST",
            body={"patient_mrn": "MRN-HTTP-1", "plan_uid": "PLAN-HTTP-1", "session_id": "HTTP-S1"},
        )
        self.assertEqual(st_open, 201)
        self.assertEqual(opened["session"]["session_id"], "HTTP-S1")

        raw = (
            b"\xef\xbb\xbf"
            + (
                '<rationale stage="dvh">左腮腺与脊髓剂量复核。</rationale>'
                '<dose_call id="DC-OK" action="SET_TARGET_DOSE" target="鼻咽GTVnx" '
                'dose_cgy="6,600" fractions="30" modality="VMAT">'
                '<oar_check organ="脊髓" planned_cgy="4,100" fractions="30" />'
                "</dose_call>"
                '<dose_call id="DC-BAD" action="BOOST_PTV" target="鼻咽GTVnx" '
                'dose_cgy="7,400" fractions="30" modality="VMAT">'
                '<oar_check organ="脊髓" planned_cgy="5,100" fractions="30" />'
                "</dose_call>"
            ).encode("utf-8")
        )
        mid = len(raw) // 2
        st1, res1 = _http_json(
            f"{self.base_url}/api/v1/sessions/HTTP-S1/chunks",
            method="POST",
            body={"chunk_b64": base64.b64encode(raw[:mid]).decode("ascii"), "eof": False},
        )
        self.assertEqual(st1, 200)
        self.assertGreaterEqual(res1["arbiter"]["early_emitted_count"], 1)

        st2, res2 = _http_json(
            f"{self.base_url}/api/v1/sessions/HTTP-S1/chunks",
            method="POST",
            body={"chunk_b64": base64.b64encode(raw[mid:]).decode("ascii"), "eof": True},
        )
        self.assertEqual(st2, 200)
        self.assertEqual(res2["arbiter"]["intercepted_count"], 1)

        st_get, overview = _http_json(f"{self.base_url}/api/v1/sessions/HTTP-S1")
        self.assertEqual(st_get, 200)
        self.assertEqual(overview["session"]["status"], "CLOSED")
        self.assertGreaterEqual(len(overview["committed_events"]), 2)
        self.assertEqual(len(overview["quarantine_entries"]), 1)

    def test_http_protocol_rollback_freezes_stale_session_with_409(self) -> None:
        _, protos = _http_json(f"{self.base_url}/api/v1/protocols")
        base_proto = protos["protocols"][0]
        base_rev = protos["global_lock_rev"]

        _http_json(
            f"{self.base_url}/api/v1/sessions",
            method="POST",
            body={"patient_mrn": "MRN-RB", "plan_uid": "PLAN-RB", "session_id": "HTTP-RB"},
        )
        _http_json(
            f"{self.base_url}/api/v1/sessions/HTTP-RB/chunks",
            method="POST",
            body={"chunk_text": '<dose_call id="HALF" action="SET_TARGET_DOSE"', "eof": False},
        )

        new_proto = dict(base_proto)
        new_proto["version_id"] = "RTOG-2026.9-HTTP"
        new_proto["expected_lock_rev"] = base_rev
        st_pub, pub = _http_json(f"{self.base_url}/api/v1/protocols", method="POST", body=new_proto)
        self.assertEqual(st_pub, 200)
        self.assertIn("HTTP-RB", pub["frozen_session_ids"])

        st_stale, err_body = _http_json(
            f"{self.base_url}/api/v1/sessions/HTTP-RB/chunks",
            method="POST",
            body={"chunk_text": ' target="PTV"/>', "eof": True},
        )
        self.assertEqual(st_stale, 409)
        self.assertFalse(err_body["ok"])

    def test_http_session_cancel_and_quarantine_query(self) -> None:
        _http_json(
            f"{self.base_url}/api/v1/sessions",
            method="POST",
            body={"patient_mrn": "MRN-CAN", "plan_uid": "PLAN-CAN", "session_id": "HTTP-CAN"},
        )
        _http_json(
            f"{self.base_url}/api/v1/sessions/HTTP-CAN/chunks",
            method="POST",
            body={"chunk_text": '<dose_call id="OPEN-CANCEL" target="PTV"', "eof": False},
        )
        st_c, cancelled = _http_json(
            f"{self.base_url}/api/v1/sessions/HTTP-CAN/cancel",
            method="POST",
            body={"reason": "physicist_abort"},
        )
        self.assertEqual(st_c, 200)
        self.assertEqual(cancelled["session"]["status"], "CANCELLED")

        st_q, q_list = _http_json(f"{self.base_url}/api/v1/quarantine?session_id=HTTP-CAN")
        self.assertEqual(st_q, 200)
        self.assertGreaterEqual(q_list["count"], 1)


if __name__ == "__main__":
    unittest.main()
