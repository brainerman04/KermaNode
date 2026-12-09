"""Person 3 acceptance tests using two TCP peers and pre-mined, signed fixtures."""
import asyncio
import json
import os
import sys
from pathlib import Path

import network
from config import GEN_BLOCK_ID
from object_hash import calculate_objectid
from tests.test_task3_integration import NodeTCPTestCase


FIXTURES = json.loads((Path(__file__).parent / "fixtures/task4.json").read_text())


class Task4IntegrationTests(NodeTCPTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.a = await self._connect()
        self.b = await self._connect()

    async def assert_tip(self, expected):
        await self._send(self.b, {"type": "getchaintip"})
        self.assertEqual(await self._receive(self.b), {"type": "chaintip", "blockid": expected})

    async def publish(self, name):
        obj = FIXTURES[name]
        await self._send(self.a, {"type": "object", "object": obj})
        for peer in (self.a, self.b):
            self.assertEqual(await self._receive(peer),
                             {"type": "ihaveobject", "objectid": calculate_objectid(obj)})

    async def assert_available(self, name):
        obj = FIXTURES[name]
        await self._send(self.b, {"type": "getobject", "objectid": calculate_objectid(obj)})
        self.assertEqual(await self._receive(self.b), {"type": "object", "object": obj})

    async def test_longest_chain_and_restart(self):
        await self.assert_tip(GEN_BLOCK_ID)
        for name, tip in (("reward", None), ("a1", "a1"), ("a2", "a2"), ("b1", "a2"),
                          ("b2", "a2"), ("b3", "b3"), ("short", "b3")):
            await self.publish(name)
            await self.assert_tip(calculate_objectid(FIXTURES[tip]) if tip else GEN_BLOCK_ID)
        await self.assert_available("a2")

        # Release the listener and start the real entry point against the same database.
        self.server.close()
        for _, writer in self.clients:
            writer.close()
        async with asyncio.timeout(5):
            await asyncio.gather(*list(self.tasks))
            await self.server.wait_closed()
        env = dict(os.environ, OBJECTS_FILE=str(self.store.file_path),
                   PEERS_FILE=str(self.manager.file_path))
        script = ("import config, runpy, sys; config.PORT = int(sys.argv[1]); "
                  "config.BOOTSTRAP_PEERS = []; runpy.run_module('main', run_name='__main__')")
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-B", "-c", script, str(self.port),
            cwd=Path(__file__).resolve().parents[1], env=env,
            stderr=asyncio.subprocess.DEVNULL)
        try:
            async with asyncio.timeout(8):
                while True:
                    self.assertIsNone(process.returncode, "Node exited during restart")
                    try:
                        self.b = await self._connect()
                        break
                    except ConnectionRefusedError:
                        await asyncio.sleep(0.05)
            await self.assert_tip(calculate_objectid(FIXTURES["b3"]))
            for name in ("a2", "reward", "short"):
                await self.assert_available(name)
            self.b[1].close()
            await self.b[1].wait_closed()
        finally:
            if process.returncode is None:
                process.terminate()
            await process.wait()

    async def test_concurrent_competing_blocks(self):
        await self.publish("reward")
        branches = [FIXTURES["a1"], FIXTURES["b1"]]
        ids = {calculate_objectid(block) for block in branches}
        await asyncio.gather(*(self._send(peer, {"type": "object", "object": block})
                               for peer, block in zip((self.a, self.b), branches)))
        for peer in (self.a, self.b):
            messages = [await self._receive(peer) for _ in branches]
            self.assertTrue(all(msg["type"] == "ihaveobject" for msg in messages))
            self.assertEqual({msg["objectid"] for msg in messages}, ids)
        await self._send(self.b, {"type": "getchaintip"})
        tip = await self._receive(self.b)
        self.assertEqual(tip["type"], "chaintip")
        self.assertIn(tip["blockid"], ids)
        await self.publish("b2")
        await self.assert_tip(calculate_objectid(FIXTURES["b2"]))

    async def test_pending_block_becomes_tip_only_after_validation(self):
        block = FIXTURES["a1"]
        await self._send(self.a, {"type": "object", "object": block})
        for peer in (self.a, self.b):
            self.assertEqual(await self._receive(peer),
                             {"type": "getobject", "objectid": block["txids"][0]})
        await self.assert_tip(GEN_BLOCK_ID)
        await self.publish("reward")
        for peer in (self.a, self.b):
            self.assertEqual(await self._receive(peer),
                             {"type": "ihaveobject", "objectid": calculate_objectid(block)})
        await self.assert_tip(calculate_objectid(block))

    async def test_unanswered_tip_expires(self):
        oid = calculate_objectid(FIXTURES["b3"])
        await self._send(self.a, {"type": "chaintip", "blockid": oid})
        for peer in (self.a, self.b):
            self.assertEqual(await self._receive(peer), {"type": "getobject", "objectid": oid})
        self.assertTrue(any(oid in peer.announced_tips for peer in network.peers.values()))
        async with asyncio.timeout(7):
            while any(oid in peer.announced_tips for peer in network.peers.values()):
                await asyncio.sleep(0.1)
        await self.assert_tip(GEN_BLOCK_ID)

    async def assert_rejection(self, block, expected, *, invalid_tx=None, missing_parent=False):
        oid = calculate_objectid(block)
        previous_tip = self.store.get_current_chain_tip()
        await self._send(self.a, {"type": "object", "object": block})
        first = await self._receive(self.a)
        requested = None
        if invalid_tx:
            requested = calculate_objectid(invalid_tx)
            self.assertEqual(first, {"type": "getobject", "objectid": requested})
            await self._send(self.a, {"type": "object", "object": invalid_tx})
            first = await self._receive(self.a)
        elif missing_parent and first["type"] == "getobject":
            requested = block["previd"]
            self.assertEqual(first["objectid"], requested)
            first = await self._receive(self.a, timeout=7)

        # Inspect every message on Grader 2 up to its lookup response.
        await self._send(self.b, {"type": "getobject", "objectid": oid})
        response = await self._receive(self.b)
        if requested:
            self.assertEqual(response, {"type": "getobject", "objectid": requested})
            response = await self._receive(self.b)
        self.assertEqual(response["type"], "error")
        self.assertEqual(response["name"], "UNKNOWN_OBJECT")
        await self.assert_tip(previous_tip)
        self.assertEqual(first["type"], "error")
        self.assertIn(first["name"], expected)
        if missing_parent:
            self.assertEqual(requested, block["previd"])

    async def test_5_1a_unavailable_parent(self):
        await self.assert_rejection(FIXTURES["orphan"], {"UNFINDABLE_OBJECT"}, missing_parent=True)

    async def test_5_1b_nonincreasing_timestamp(self):
        await self.assert_rejection(FIXTURES["equal_time"], {"INVALID_BLOCK_TIMESTAMP"})

    async def test_5_1c_year_2077(self):
        await self.assert_rejection(FIXTURES["future"], {"INVALID_BLOCK_TIMESTAMP"})

    async def test_5_1d_invalid_pow(self):
        await self.assert_rejection(dict(FIXTURES["b1"], nonce="0" * 64), {"INVALID_BLOCK_POW"})

    async def test_5_1e_alternative_genesis(self):
        await self.assert_rejection(FIXTURES["other_genesis"], {"INVALID_GENESIS"})

    async def test_5_1f_coinbase_height(self):
        await self.publish("reward")
        await self.publish("a1")
        await self.assert_rejection(FIXTURES["wrong_height"], {"INVALID_BLOCK_COINBASE"})

    async def test_5_1g_double_spend(self):
        for name in ("reward", "a1", "spend", "second_spend"):
            await self.publish(name)
        await self.assert_rejection(FIXTURES["double"], {"INVALID_TX_OUTPOINT"})

    async def test_5_1h_nonexistent_output(self):
        await self.publish("reward")
        await self.publish("a1")
        await self.assert_rejection(FIXTURES["outpoint"], {"INVALID_TX_OUTPOINT", "INVALID_ANCESTRY"},
                                    invalid_tx=FIXTURES["bad_index"])
