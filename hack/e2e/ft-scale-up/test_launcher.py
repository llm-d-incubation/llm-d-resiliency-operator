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

    def send(self, body=None, key="fixture-key", path="/ranks/1"):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET" if data is None else "POST", path, data, headers)
            with conn.getresponse() as response:
                return response.status, response.read()
        finally:
            conn.close()

    def test_concurrent_replay(self):
        with patch.object(self.launcher.subprocess, "Popen") as start, patch("pathlib.Path.write_text"):
            start.return_value.poll.return_value = None
            self.assertEqual(self.send(key="wrong")[0], 401)
            self.assertEqual(self.send({**self.request, "pod_uid": "old"})[0], 409)
            with concurrent.futures.ThreadPoolExecutor(4) as pool:
                results = list(pool.map(self.send, [self.request] * 4))
            self.assertEqual([status for status, _ in results], [202] * 4)
            self.assertEqual(self.send({**self.request, "request_id": "other"})[0], 409)
            start.assert_called_once()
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

    def test_restart_one_rank_in_place(self):
        self.launcher.PER_POD = 2
        self.launcher.RANKS = {number: self.launcher.Rank(number) for number in (1, 2)}
        restart = {"pod_uid": "worker", "generation": 0}
        with (
            patch.object(self.launcher.subprocess, "Popen") as start,
            patch.object(self.launcher.os, "killpg") as kill,
            patch("pathlib.Path.write_text"),
        ):
            start.return_value.poll.return_value = None
            self.assertEqual(self.send(self.request)[0], 202)
            self.assertEqual(self.send({**restart, "pod_uid": "old"}, path="/ranks/1/restart")[0], 409)
            self.assertEqual(start.call_args.kwargs["env"]["UCX_CUDA_IPC_CACHE"], "n")
            self.assertEqual(self.send(restart, path="/ranks/1/restart")[0], 200)
            self.assertEqual(self.send(restart, path="/ranks/1/restart")[0], 200)
            kill.assert_called_once()
            status = json.loads(self.send()[1])
            self.assertEqual((status["state"], status["request_id"], status["generation"]), ("standby", "", 1))
            self.assertEqual(json.loads(self.send(path="/ranks/2")[1])["generation"], 0)
            self.assertEqual(self.send({**self.request, "request_id": "regrow"})[0], 202)
            self.assertEqual(start.call_count, 2)
            self.assertEqual(self.send(path="/ranks/3")[0], 404)
