import asyncio
import json
import math
import os
import unittest

from tiana_sdk import Client, ConnectError

from tiana_sdk_sqlite import MAX_BODY_BYTES, Error, Session, TransactionMode

from .peer import ENDPOINT, FIXTURES, TOKEN, Peer, closed, http, result


class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.deadline = asyncio.timeout(10)
        await self.deadline.__aenter__()

    async def asyncTearDown(self):
        await self.deadline.__aexit__(None, None, None)

    async def test_configuration_rejects_invalid_timeouts(self):
        async with Peer() as peer:
            for timeout in [0, -1, True, "5", math.inf, math.nan, 10**1000]:
                with self.assertRaises(Error) as caught:
                    Session(peer.client, request_timeout=timeout)
                self.assertEqual(caught.exception.code, "INVALID_TIMEOUT")
            self.assertEqual(peer.connects, 0)

    async def test_typed_values_batons_and_explicit_close(self):
        wire = [
            {"type": "null"},
            {"type": "integer", "value": str(-(2**63))},
            {"type": "float", "value": 1.25},
            {"type": "text", "value": "中文\0"},
            {"type": "blob", "base64": "AP8"},
        ]
        async with Peer([result(baton="1", values=wire), result(baton="2"), closed()]) as peer:
            session = Session(peer.client)
            self.assertTrue(session.autocommit)
            values = (None, -(2**63), 1.25, "中文\0", b"\0\xff")
            output = await session.query("SELECT ?,?,?,?,?", values)
            self.assertEqual(output.rows, (values,))
            self.assertEqual(output.last_insert_rowid, 2**63 - 1)
            self.assertEqual(output.affected_row_count, 1)
            self.assertNotIn("中文", repr(output))
            self.assertTrue(session.request_id.startswith("req-"))
            await session.execute("SELECT :v", {"v": True})
            await session.aclose()
            await session.aclose()
            self.assertFalse(peer.client._tunnels)
            self.assertFalse(session.is_usable)
            self.assertIsNone(session.autocommit)
            self.assertEqual(peer.connects, 1)
            self.assertEqual(peer.server_names, [ENDPOINT])
            self.assertEqual([r["baton"] for r in peer.requests], [None, "1", "2"])
            self.assertEqual(peer.requests[0]["requests"][0]["stmt"]["args"], wire)
            self.assertTrue(peer.requests[0]["requests"][0]["stmt"]["want_rows"])
            self.assertEqual(
                peer.requests[1]["requests"][0]["stmt"]["named_args"],
                [{"name": "v", "value": {"type": "integer", "value": "1"}}],
            )

    async def test_transactions_failed_commit_and_raw_savepoints(self):
        busy = result(autocommit=False)
        busy["results"][0] = {
            "type": "error",
            "error": {"code": "SQLITE_BUSY", "message": "private SQL"},
        }
        async with Peer(
            [
                result(autocommit=False),
                result(autocommit=False),
                busy,
                result(),
                result(autocommit=False),
                result(),
                closed(),
            ]
        ) as peer:
            async with Session(peer.client) as session:
                with self.assertRaises(Error):
                    await session.commit()
                await session.begin(TransactionMode.IMMEDIATE)
                with self.assertRaises(Error):
                    await session.begin()
                await session.execute("SAVEPOINT inner")
                with self.assertRaises(Error) as caught:
                    await session.commit()
                self.assertEqual(caught.exception.code, "SQLITE_BUSY")
                self.assertEqual(caught.exception.message, "private SQL")
                self.assertFalse(caught.exception.outcome_unknown)
                self.assertIn("private SQL", str(caught.exception))
                self.assertFalse(session.autocommit)
                await session.rollback()
                await session.begin(TransactionMode.EXCLUSIVE)
                await session.commit()
            sql = [r["requests"][0]["stmt"]["sql"] for r in peer.requests[:-1]]
            self.assertEqual(
                sql,
                [
                    "BEGIN IMMEDIATE",
                    "SAVEPOINT inner",
                    "COMMIT",
                    "ROLLBACK",
                    "BEGIN EXCLUSIVE",
                    "COMMIT",
                ],
            )

    async def test_invalid_inputs_preserve_fresh_and_active_sessions(self):
        async with Peer([result(autocommit=False), closed()]) as peer:
            async with Session(peer.client) as session:
                invalid = [
                    (None, ()),
                    ("x" * (MAX_BODY_BYTES + 1), ()),
                    ("\0" * (MAX_BODY_BYTES // 4), ()),
                    ("select", "string"),
                    ("select", [2**63]),
                    ("select", [-(2**63) - 1]),
                    ("select", [math.nan]),
                    ("select", [math.inf]),
                    ("select", ["\ud800"]),
                    ("select", {"": 1}),
                    ("select", [b"x" * MAX_BODY_BYTES]),
                ]
                for sql, params in invalid:
                    with self.assertRaises(Error) as caught:
                        await session.execute(sql, params)
                    self.assertFalse(caught.exception.outcome_unknown)
                    self.assertTrue(session.is_usable)
                self.assertEqual(peer.connects, 0)
                await session.begin()
                with self.assertRaises(Error):
                    await session.query("select ?", [math.nan])
                self.assertFalse(session.autocommit)
                self.assertTrue(session.is_usable)
        async with Peer() as peer:
            session = Session(peer.client)
            await session.aclose()
            self.assertEqual(peer.connects, 0)

    async def test_cancel_and_timeout_poison_without_replay(self):
        for timeout in [False, True]:
            async with Peer([None]) as peer:
                session = Session(peer.client, request_timeout=0.1 if timeout else 3)
                task = asyncio.create_task(session.execute("INSERT INTO t VALUES ('private')"))
                await peer.observed.get()
                if timeout:
                    with self.assertRaises(Error) as caught:
                        await task
                    self.assertEqual(caught.exception.code, "TIMEOUT")
                    self.assertTrue(caught.exception.outcome_unknown)
                else:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                self.assertFalse(session.is_usable)
                self.assertIsNone(session.autocommit)
                await peer.disconnected.wait()
                for operation in [session.aclose(), session.execute("SELECT 1")]:
                    with self.assertRaises(Error) as caught:
                        await operation
                    self.assertEqual(caught.exception.code, "SESSION_UNUSABLE")
                self.assertEqual(len(peer.requests), 1)
                self.assertFalse(peer.client._tunnels)

    async def test_busy_is_rejected_without_disrupting_owner(self):
        async with Peer([None]) as peer:
            session = Session(peer.client)
            task = asyncio.create_task(session.execute("INSERT INTO t VALUES(1)"))
            await peer.observed.get()
            with self.assertRaises(Error) as caught:
                await session.query("SELECT 1")
            self.assertEqual(caught.exception.code, "SESSION_BUSY")
            self.assertFalse(task.done())
            session.abort()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(len(peer.requests), 1)

    async def test_reset_and_unknown_sql_errors_are_terminal(self):
        for code in [
            "SQLITE_IOERR",
            "RESULT_TOO_LARGE",
            "RESPONSE_TOO_LARGE",
            "UNTRUSTED_private",
            "reset",
        ]:
            reply = result()
            reply["results"][0] = {"type": "error", "error": {"code": code, "message": "private"}}
            async with Peer(["reset" if code == "reset" else reply]) as peer:
                session = Session(peer.client)
                with self.assertRaises(Error) as caught:
                    await session.execute("INSERT INTO t VALUES (1)")
                self.assertTrue(caught.exception.outcome_unknown)
                if code == "reset":
                    self.assertEqual(caught.exception.code, "TRANSPORT_ERROR")
                    self.assertIsNone(caught.exception.message)
                else:
                    self.assertEqual(caught.exception.code, code)
                    self.assertEqual(caught.exception.message, "private")
                    self.assertIn(code, str(caught.exception))
                    self.assertIn("private", str(caught.exception))
                self.assertFalse(session.is_usable)
                with self.assertRaises(Error):
                    await session.execute("SELECT 1")
                self.assertEqual(peer.connects, 1)

    async def test_raw_protocol_error_passthrough(self):
        duplicate_col = result()
        duplicate_col["results"][0] = {
            "type": "error",
            "error": {
                "code": "SQLITE_ERROR",
                "message": "duplicate column name: merchant_id",
            },
        }
        async with Peer([duplicate_col, closed()]) as peer:
            async with Session(peer.client) as session:
                with self.assertRaises(Error) as caught:
                    await session.execute("ALTER TABLE t ADD COLUMN merchant_id TEXT")
                self.assertEqual(caught.exception.code, "SQLITE_ERROR")
                self.assertEqual(caught.exception.message, "duplicate column name: merchant_id")
                self.assertIn("SQLITE_ERROR", str(caught.exception))
                self.assertIn("duplicate column", str(caught.exception))
                self.assertIn("duplicate column name: merchant_id", str(caught.exception))
                self.assertFalse(caught.exception.outcome_unknown)
                self.assertTrue(session.is_usable)

        parse_err = result(baton="b1")
        parse_err["results"][0] = {
            "type": "error",
            "error": {
                "code": "SQL_PARSE_ERROR",
                "message": 'SQL could not be parsed: near "FROM": syntax error at line: 1, column: 8',
            },
        }
        follow_up = result(baton="b2", values=[{"type": "integer", "value": "1"}])
        async with Peer([parse_err, follow_up, closed()]) as peer:
            async with Session(peer.client) as session:
                with self.assertRaises(Error) as caught:
                    await session.execute("SELECT FROM")
                self.assertEqual(caught.exception.code, "SQL_PARSE_ERROR")
                self.assertEqual(
                    caught.exception.message,
                    'SQL could not be parsed: near "FROM": syntax error at line: 1, column: 8',
                )
                self.assertIn("SQL_PARSE_ERROR", str(caught.exception))
                self.assertIn('near "FROM": syntax error', str(caught.exception))
                self.assertFalse(caught.exception.outcome_unknown)
                self.assertTrue(session.is_usable)
                output = await session.query("SELECT 1")
                self.assertEqual(output.rows, ((1,),))
            self.assertEqual(len(peer.requests), 3)

        custom_err = result()
        custom_err["results"][0] = {
            "type": "error",
            "error": {
                "code": "CUSTOM_BACKEND_CODE",
                "message": "raw backend failure detail",
            },
        }
        async with Peer([custom_err]) as peer:
            session = Session(peer.client)
            with self.assertRaises(Error) as caught:
                await session.execute("SELECT 1")
            self.assertEqual(caught.exception.code, "CUSTOM_BACKEND_CODE")
            self.assertNotEqual(caught.exception.code, "SQLITE_UNKNOWN")
            self.assertEqual(caught.exception.message, "raw backend failure detail")
            self.assertIn("CUSTOM_BACKEND_CODE", str(caught.exception))
            self.assertIn("raw backend failure detail", str(caught.exception))
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertFalse(session.is_usable)

    async def test_protocol_error_code_only_and_message_only_boundaries(self):
        code_only = result()
        code_only["results"][0] = {"type": "error", "error": {"code": "SQLITE_CONSTRAINT"}}
        async with Peer([code_only, closed()]) as peer:
            async with Session(peer.client) as session:
                with self.assertRaises(Error) as caught:
                    await session.execute("INSERT INTO t VALUES (1)")
                self.assertEqual(caught.exception.code, "SQLITE_CONSTRAINT")
                self.assertIsNone(caught.exception.message)
                self.assertIn("SQLITE_CONSTRAINT", str(caught.exception))
                self.assertFalse(caught.exception.outcome_unknown)
                self.assertTrue(session.is_usable)

        for err_payload in [
            {"message": "only remote message"},
            {"code": None, "message": "only remote message"},
            {"code": "", "message": "only remote message"},
        ]:
            msg_only = result()
            msg_only["results"][0] = {"type": "error", "error": err_payload}
            async with Peer([msg_only]) as peer:
                session = Session(peer.client)
                with self.assertRaises(Error) as caught:
                    await session.execute("SELECT 1")
                self.assertEqual(caught.exception.code, "")
                self.assertEqual(caught.exception.message, "only remote message")
                self.assertIn("only remote message", str(caught.exception))
                self.assertTrue(caught.exception.outcome_unknown)
                self.assertFalse(session.is_usable)

        for bad_err in [
            {},
            {"code": "", "message": ""},
            {"code": None, "message": None},
            {"code": 123, "message": "oops"},
            {"code": "SQLITE_ERROR", "message": 17},
            {"code": "SQLITE_ERROR", "message": ["bad"]},
            {"code": True, "message": "oops"},
            {"code": "SQLITE_ERROR", "message": "\ud800"},
            {"code": "\ud800", "message": "oops"},
        ]:
            empty_err = result()
            empty_err["results"][0] = {"type": "error", "error": bad_err}
            async with Peer([empty_err]) as peer:
                session = Session(peer.client)
                with self.assertRaises(Error) as caught:
                    await session.execute("SELECT 1")
                self.assertEqual(caught.exception.code, "INVALID_RESPONSE")
                self.assertTrue(caught.exception.outcome_unknown)
                self.assertFalse(session.is_usable)

    async def test_non_execute_pipeline_step_errors_preserve_raw_error(self):
        # SQL ok + get_autocommit error
        autocommit_err = result()
        autocommit_err["results"][1] = {
            "type": "error",
            "error": {"code": "AUTOCOMMIT_ERR", "message": "autocommit failed"},
        }
        async with Peer([autocommit_err]) as peer:
            session = Session(peer.client)
            with self.assertRaises(Error) as caught:
                await session.execute("SELECT 1")
            self.assertEqual(caught.exception.code, "AUTOCOMMIT_ERR")
            self.assertEqual(caught.exception.message, "autocommit failed")
            self.assertEqual(caught.exception.request_id, session.request_id)
            self.assertIn("AUTOCOMMIT_ERR", str(caught.exception))
            self.assertIn("autocommit failed", str(caught.exception))
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertFalse(session.is_usable)

        # SQL ok + close error (execute_and_close)
        close_err = result(baton=None, closing=True)
        close_err["results"][2] = {
            "type": "error",
            "error": {"code": "CLOSE_ERR", "message": "close failed"},
        }
        async with Peer([close_err]) as peer:
            session = Session(peer.client)
            with self.assertRaises(Error) as caught:
                await session.execute_and_close("SELECT 1")
            self.assertEqual(caught.exception.code, "CLOSE_ERR")
            self.assertEqual(caught.exception.message, "close failed")
            self.assertEqual(caught.exception.request_id, session.request_id)
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertFalse(session.is_usable)

        # Standalone aclose() receiving type:error
        aclose_err = {
            "baton": None,
            "results": [
                {
                    "type": "error",
                    "error": {"code": "STREAM_CLOSE_ERR", "message": "stream close rejected"},
                }
            ],
        }
        async with Peer([result(), aclose_err]) as peer:
            session = Session(peer.client)
            await session.execute("SELECT 1")
            with self.assertRaises(Error) as caught:
                await session.aclose()
            self.assertEqual(caught.exception.code, "STREAM_CLOSE_ERR")
            self.assertEqual(caught.exception.message, "stream close rejected")
            self.assertEqual(caught.exception.request_id, session.request_id)
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertFalse(session.is_usable)

        # SQL error + trailing get_autocommit error: primary SQL error preserved, cause chained
        both_err = result()
        both_err["results"][0] = {
            "type": "error",
            "error": {"code": "SQLITE_CONSTRAINT", "message": "UNIQUE constraint failed: t.id"},
        }
        both_err["results"][1] = {
            "type": "error",
            "error": {"code": "AUTOCOMMIT_ERR", "message": "secondary failure"},
        }
        async with Peer([both_err]) as peer:
            session = Session(peer.client)
            with self.assertRaises(Error) as caught:
                await session.execute("INSERT INTO t VALUES (1)")
            self.assertEqual(caught.exception.code, "SQLITE_CONSTRAINT")
            self.assertEqual(caught.exception.message, "UNIQUE constraint failed: t.id")
            self.assertEqual(caught.exception.request_id, session.request_id)
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertIsInstance(caught.exception.__cause__, Error)
            self.assertEqual(caught.exception.__cause__.code, "AUTOCOMMIT_ERR")
            self.assertEqual(caught.exception.__cause__.message, "secondary failure")
            self.assertEqual(caught.exception.__cause__.request_id, session.request_id)
            self.assertTrue(caught.exception.__cause__.outcome_unknown)
            self.assertIsNone(caught.exception.__cause__.__cause__)
            self.assertFalse(session.is_usable)

        # SQL ok + get_autocommit error + close error: get_autocommit top-level, close chained
        autocommit_and_close_err = result(baton=None, closing=True)
        autocommit_and_close_err["results"][1] = {
            "type": "error",
            "error": {"code": "AUTOCOMMIT_ERR", "message": "autocommit failed"},
        }
        autocommit_and_close_err["results"][2] = {
            "type": "error",
            "error": {"code": "CLOSE_ERR", "message": "close also failed"},
        }
        async with Peer([autocommit_and_close_err]) as peer:
            session = Session(peer.client)
            with self.assertRaises(Error) as caught:
                await session.execute_and_close("SELECT 1")
            self.assertEqual(caught.exception.code, "AUTOCOMMIT_ERR")
            self.assertEqual(caught.exception.message, "autocommit failed")
            self.assertEqual(caught.exception.request_id, session.request_id)
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertIsInstance(caught.exception.__cause__, Error)
            self.assertEqual(caught.exception.__cause__.code, "CLOSE_ERR")
            self.assertEqual(caught.exception.__cause__.message, "close also failed")
            self.assertEqual(caught.exception.__cause__.request_id, session.request_id)
            self.assertTrue(caught.exception.__cause__.outcome_unknown)
            self.assertIsNone(caught.exception.__cause__.__cause__)
            self.assertFalse(session.is_usable)

        # All 3 steps fail: SQL -> get_autocommit -> close chained via __cause__
        all_three_err = result(baton=None, closing=True)
        all_three_err["results"][0] = {
            "type": "error",
            "error": {"code": "SQLITE_ERROR", "message": "no such table: missing"},
        }
        all_three_err["results"][1] = {
            "type": "error",
            "error": {"code": "AUTOCOMMIT_ERR", "message": "autocommit failed"},
        }
        all_three_err["results"][2] = {
            "type": "error",
            "error": {"code": "CLOSE_ERR", "message": "close also failed"},
        }
        async with Peer([all_three_err]) as peer:
            session = Session(peer.client)
            with self.assertRaises(Error) as caught:
                await session.execute_and_close("SELECT * FROM missing")
            self.assertEqual(caught.exception.code, "SQLITE_ERROR")
            self.assertEqual(caught.exception.message, "no such table: missing")
            self.assertEqual(caught.exception.request_id, session.request_id)
            self.assertTrue(caught.exception.outcome_unknown)
            second = caught.exception.__cause__
            self.assertIsInstance(second, Error)
            self.assertEqual(second.code, "AUTOCOMMIT_ERR")
            self.assertEqual(second.message, "autocommit failed")
            self.assertEqual(second.request_id, session.request_id)
            self.assertTrue(second.outcome_unknown)
            third = second.__cause__
            self.assertIsInstance(third, Error)
            self.assertEqual(third.code, "CLOSE_ERR")
            self.assertEqual(third.message, "close also failed")
            self.assertEqual(third.request_id, session.request_id)
            self.assertTrue(third.outcome_unknown)
            self.assertIsNone(third.__cause__)
            self.assertFalse(session.is_usable)

    async def test_client_credentials_and_baton_not_leaked_in_errors(self):
        async with Peer([result(baton="baton-secret-value"), "reset"]) as peer:
            session = Session(peer.client)
            await session.execute("SELECT 1")
            with self.assertRaises(Error) as caught:
                await session.execute("SELECT 2")
            self.assertNotIn(TOKEN, str(caught.exception))
            self.assertNotIn(TOKEN, repr(caught.exception))
            self.assertNotIn("baton-secret-value", str(caught.exception))
            self.assertNotIn("baton-secret-value", repr(caught.exception))

    async def test_known_sql_error_reuse_and_context_does_not_mask_error(self):
        reply = result()
        reply["results"][0] = {"type": "error", "error": {"code": "SQLITE_CONSTRAINT"}}
        async with Peer([reply, closed()]) as peer:
            with self.assertRaises(Error) as caught:
                async with Session(peer.client) as session:
                    await session.execute("INSERT INTO t VALUES(1)")
            self.assertEqual(caught.exception.code, "SQLITE_CONSTRAINT")
            self.assertEqual(len(peer.requests), 2)
        async with Peer(["reset"]) as peer:
            with self.assertRaises(Error) as caught:
                async with Session(peer.client) as session:
                    await session.execute("INSERT INTO t VALUES(1)")
            self.assertEqual(caught.exception.code, "TRANSPORT_ERROR")

    async def test_http_rejections_and_limits(self):
        for body, headers, status, code, message, unknown in [
            (b'{"code":"BATON_INVALID"}', b"", 400, "BATON_INVALID", None, False),
            (
                b'{"code":"BATON_INVALID","message":"stale baton"}',
                b"",
                400,
                "BATON_INVALID",
                "stale baton",
                False,
            ),
            (b'{"code":"BATON_INVALID","message":""}', b"", 400, "BATON_INVALID", "", False),
            (b'{"code":"STREAM_EXPIRED"}', b"", 503, "STREAM_EXPIRED", None, True),
            (
                b'{"code":"CUSTOM_HTTP_ERR","message":"backend overloaded"}',
                b"",
                500,
                "CUSTOM_HTTP_ERR",
                "backend overloaded",
                True,
            ),
            (b'{"code":"CUSTOM","message":""}', b"", 500, "CUSTOM", "", True),
            (b'{"code":"","message":"detail"}', b"", 400, "", "detail", True),
            (b'{"message":"plain http rejection"}', b"", 400, "", "plain http rejection", True),
            (b'{"code":"BATON_INVALID","message":17}', b"", 400, "HTTP_REJECTED", None, True),
            (
                b'{"code":"BATON_INVALID","message":"\\ud800"}',
                b"",
                400,
                "HTTP_REJECTED",
                None,
                True,
            ),
            (b'{"code":123,"message":"oops"}', b"", 400, "HTTP_REJECTED", None, True),
            (b'{"code":"CUSTOM","message":["bad"]}', b"", 500, "HTTP_REJECTED", None, True),
            (b'{"code":true}', b"", 500, "HTTP_REJECTED", None, True),
            (b'{"code":"\\ud800","message":"oops"}', b"", 500, "HTTP_REJECTED", None, True),
            (b"{}", b"", 500, "HTTP_REJECTED", None, True),
            (b'{"code":"","message":""}', b"", 500, "HTTP_REJECTED", None, True),
            (b"", b"Location: https://example.com/\r\n", 302, "HTTP_REJECTED", None, True),
            (b"", b"Content-Encoding: gzip\r\n", 200, "INVALID_RESPONSE", None, True),
            (b"x" * (MAX_BODY_BYTES + 1), b"", 200, "RESPONSE_TOO_LARGE", None, True),
            (b"", b"X-Large: " + b"x" * 32768 + b"\r\n", 200, "INVALID_RESPONSE", None, True),
        ]:
            async with Peer([http(body, status=status, headers=headers)]) as peer:
                session = Session(peer.client)
                with self.assertRaises(Error) as caught:
                    await session.execute("select 1")
                self.assertEqual(caught.exception.code, code)
                self.assertEqual(caught.exception.message, message)
                if message:
                    self.assertIn(message, str(caught.exception))
                self.assertEqual(caught.exception.outcome_unknown, unknown)
                self.assertFalse(session.is_usable)

    async def test_chunked_and_connection_close(self):
        async with Peer(
            [http(json.dumps(result(None, closing=True)).encode(), chunked=True)]
        ) as peer:
            session = Session(peer.client)
            await session.execute_and_close("select 1")
            await session.aclose()
            self.assertFalse(session.is_usable)
        async with Peer([http(b"x" * (MAX_BODY_BYTES + 1), chunked=True)]) as peer:
            with self.assertRaises(Error) as caught:
                await Session(peer.client).execute("select 1")
            self.assertEqual(caught.exception.code, "RESPONSE_TOO_LARGE")
        async with Peer(
            [http(json.dumps(result()).encode(), headers=b"Connection: close\r\n")]
        ) as peer:
            session = Session(peer.client)
            self.assertEqual((await session.execute("select 1")).affected_row_count, 1)
            self.assertFalse(session.is_usable)
            self.assertIsNone(session.autocommit)

    async def test_malformed_shapes_types_and_json(self):
        bad = []
        v = result()
        v["base_url"] = "https://private.example"
        bad.append(v)
        for baton in [None, "", "x" * 4097, "\ud800"]:
            v = result(baton)
            bad.append(v)
        for field, value in [
            ("cols", None),
            ("rows", [[{"type": "null"}]]),
            ("affected_row_count", True),
            ("affected_row_count", 2**64),
            ("last_insert_rowid", str(2**63)),
        ]:
            v = result()
            v["results"][0]["response"]["result"][field] = value
            bad.append(v)
        v = result()
        v["results"][0]["error"] = {}
        bad.append(v)
        v = result()
        v["results"][1]["response"]["is_autocommit"] = 1
        bad.append(v)
        v = result()
        v["results"].pop()
        bad.append(v)
        for value in [
            None,
            {"type": "null", "value": 1},
            {"type": "integer", "value": 7},
            {"type": "integer", "value": str(2**63)},
            {"type": "float", "value": True},
            {"type": "blob", "base64": "AP8="},
            {"type": "blob", "base64": "AP9"},
            {"type": "text", "value": "\ud800"},
            {"type": "unknown"},
        ]:
            bad.append(result(values=[value]))
        bad.extend(
            [
                http(b"\xff"),
                http(b'{"results":[],"results":[]}'),
                http(b'{"value":NaN}'),
                http(json.dumps(result()).encode("utf-16")),
            ]
        )
        for index, response in enumerate(bad):
            with self.subTest(case=index):
                async with Peer([response]) as peer:
                    session = Session(peer.client)
                    with self.assertRaises(Error) as caught:
                        await session.query("select 'private'")
                    self.assertEqual(caught.exception.code, "INVALID_RESPONSE")
                    self.assertTrue(caught.exception.outcome_unknown)
                    self.assertFalse(session.is_usable)

    async def test_transaction_ack_and_close_ack_are_validated(self):
        async with Peer([result()]) as peer:
            session = Session(peer.client)
            with self.assertRaises(Error) as caught:
                await session.begin()
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertFalse(session.is_usable)
        async with Peer([result(closing=True)]) as peer:
            with self.assertRaises(Error):
                await Session(peer.client).execute_and_close("select 1")

    async def test_endpoint_validation_and_tls_verification(self):
        async with Peer() as peer:
            with self.assertRaises(ConnectError) as caught:
                Client("ep-01j5c9m7q2v8x4k6n3r0t1w2yz", gateway_address=peer.address)
            self.assertEqual(caught.exception.code, "INVALID_ENDPOINT")
            self.assertEqual(peer.server_names, [])
            for endpoint, ca_file in [
                (ENDPOINT, None),
                (
                    ENDPOINT.replace(".db.example.test", ".other.example.test"),
                    FIXTURES / "gateway.pem",
                ),
            ]:
                async with Client(
                    endpoint,
                    gateway_address=peer.address,
                    ca_file=ca_file,
                    use_system_roots=ca_file is None,
                ) as client:
                    with self.assertRaises(Error) as error:
                        await Session(client).execute("SELECT 1")
                    self.assertEqual(error.exception.code, "CONNECT_FAILED")
            self.assertEqual(peer.connects, 0)

    async def test_connect_failure_is_before_sql(self):
        server = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0)
        address = server.sockets[0].getsockname()[:2]
        server.close()
        await server.wait_closed()
        async with Client(ENDPOINT, gateway_address=address) as client:
            session = Session(client)
            with self.assertRaises(Error) as caught:
                await session.execute("INSERT INTO t VALUES(1)")
            self.assertEqual(caught.exception.code, "CONNECT_FAILED")
            self.assertFalse(caught.exception.outcome_unknown)
            self.assertFalse(session.is_usable)

    @unittest.skipUnless(
        os.environ.get("TIANA_SQLITE_TEST_ADDRESS"), "requires disposable loopback App SQLite"
    )
    async def test_real_app_sqlite(self):
        import ipaddress

        host, port = os.environ["TIANA_SQLITE_TEST_ADDRESS"].rsplit(":", 1)
        self.assertTrue(ipaddress.ip_address(host).is_loopback)
        async with Peer(backend=(host, int(port))) as peer:
            async with Session(peer.client) as a, Session(peer.client) as b:
                await a.execute(
                    "CREATE TABLE python_sdk_test(id INTEGER PRIMARY KEY, name TEXT, data BLOB)"
                )
                await a.begin(TransactionMode.IMMEDIATE)
                await a.execute("INSERT INTO python_sdk_test VALUES (1,'discard',NULL)")
                self.assertEqual(
                    (await b.query("SELECT count(*) FROM python_sdk_test")).rows, ((0,),)
                )
                await a.rollback()
                await a.begin()
                await a.execute(
                    "INSERT INTO python_sdk_test VALUES (:id,:name,:data)",
                    {"id": 2**63 - 1, "name": "中文\0", "data": b"\0\xff"},
                )
                await a.execute("SAVEPOINT nested")
                await a.execute("INSERT INTO python_sdk_test VALUES (2,'discard',NULL)")
                await a.execute("ROLLBACK TO nested")
                await a.execute("RELEASE nested")
                await a.commit()
                self.assertEqual(
                    (await b.query("SELECT * FROM python_sdk_test")).rows,
                    ((2**63 - 1, "中文\0", b"\0\xff"),),
                )
                with self.assertRaises(Error) as caught:
                    await a.execute("INSERT INTO python_sdk_test VALUES (?,NULL,NULL)", [2**63 - 1])
                self.assertEqual(caught.exception.code, "SQLITE_CONSTRAINT")
                self.assertTrue(a.is_usable)
                await a.begin()
                await a.execute("INSERT INTO python_sdk_test VALUES (3,'discard',NULL)")
                await a.aclose()
                self.assertEqual(
                    (await b.query("SELECT count(*) FROM python_sdk_test")).rows, ((1,),)
                )
            async with Session(peer.client) as reopened:
                self.assertEqual(
                    (await reopened.query("SELECT count(*) FROM python_sdk_test")).rows, ((1,),)
                )
