# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0
"""Exercise the experiment launcher's HTTP contract without GPUs."""

import concurrent.futures
import http.client
import importlib
import json
import os
import threading
import unittest
from unittest.mock import patch


class LauncherTest(unittest.TestCase):
    def setUp(self):
        with (
            patch.dict(os.environ, POD_UID="worker", LWS_WORKER_INDEX="1", DP_SIZE="2"),
            patch("pathlib.Path.read_text", return_value="fixture-key"),
        ):
            self.launcher = importlib.reload(importlib.import_module("launcher"))
        server = self.launcher.ThreadingHTTPServer(("127.0.0.1", 0), self.launcher.Handler)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.port = server.server_port
        self.request = {"pod_uid": "worker", "request_id": "grow", "master_ip": "127.0.0.1", "rpc_port": 13345}

    def send(self, body=None, key="fixture-key"):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET" if data is None else "POST", "/ranks/1", data, headers)
            with conn.getresponse() as response:
                return response.status, response.read()
        finally:
            conn.close()

    def test_concurrent_replay(self):
        with patch.object(self.launcher.subprocess, "Popen") as start, patch("pathlib.Path.write_text"):
            start.return_value.poll.return_value = None
            self.assertEqual(json.loads(self.send()[1])["local_dp_size"], 1)
            self.assertEqual(self.send(key="wrong")[0], 401)
            self.assertEqual(self.send({**self.request, "pod_uid": "old"})[0], 409)
            with concurrent.futures.ThreadPoolExecutor(4) as pool:
                results = list(pool.map(self.send, [self.request] * 4))
            self.assertEqual([status for status, _ in results], [202] * 4)
            self.assertEqual(self.send({**self.request, "request_id": "other"})[0], 409)
            start.assert_called_once()
            command = start.call_args.args[0]
            reported = json.loads(self.send()[1])["local_dp_size"]
            self.assertEqual(command[command.index("--data-parallel-size-local") + 1], str(reported))
            self.assertEqual(json.loads(self.send()[1])["request_id"], "grow")
            start.return_value.poll.return_value = 1
            self.assertEqual(json.loads(self.send()[1])["state"], "dead")

    def test_pid_file_failure_after_spawn(self):
        with (
            patch.object(self.launcher.subprocess, "Popen") as start,
            patch("pathlib.Path.write_text", side_effect=OSError("read-only")),
        ):
            self.assertEqual(self.send(self.request)[0], 409)
            self.assertEqual(self.send(self.request)[0], 202)
            start.assert_called_once()
