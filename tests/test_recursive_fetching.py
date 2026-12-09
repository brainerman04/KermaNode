"""Task 4 / Person 1: graph unit tests plus real TCP / validation integration."""
import asyncio
import copy
import json
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from block_processing import BlockProcessor
from config import GEN_BLOCK_ID, errorType
from object_hash import calculate_objectid
from protocol import ObjectValidationError
from test_task3_integration import Task3IntegrationTests, BLOCK, BLOCK_ID, COINBASE, COINBASE_ID


class Writer:
    def __init__(self):
        self.messages = []
        self.closed = False

    def write(self, data):
        self.messages.append(json.loads(data))

    async def drain(self):
        pass

    def close(self):
        self.closed = True


class FakeStore:
    def __init__(self):
        self.objects = {}

    def has_object(self, oid):
        return oid in self.objects


class FakeValidation:
    def __init__(self, store):
        self.store = store
        self.calls = []

    def check(self, obj):
        if obj.get('invalid'):
            raise ObjectValidationError(errorType.INV_FORM, 'invalid test object')
        return {oid for oid in obj['deps'] if not self.store.has_object(oid)}

    async def persist(self, obj):
        oid = calculate_objectid(obj)
        self.calls.append(oid)
        await asyncio.sleep(0)
        self.store.objects[oid] = obj
        return True


def obj(name, *deps, invalid=False):
    return {'name': name, 'deps': [calculate_objectid(dep) for dep in deps], 'invalid': invalid}


class FetchGraphTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = FakeStore()
        self.validation = FakeValidation(self.store)
        self.a, self.b = Writer(), Writer()
        self.gossip = []
        async def broadcast(oid):
            self.gossip.append(oid)
        async def send_error(writer, code, msg):
            writer.messages.append({'type': 'error', 'name': code.value, 'msg': msg})
        self.proc = BlockProcessor(self.store, broadcast, send_error, lambda: [self.a, self.b], validation=self.validation, timeout=.15)

    async def asyncTearDown(self):
        await self.proc.close()

    async def settle(self):
        for _ in range(100):
            if not self.proc.background_tasks:
                return
            await asyncio.sleep(.001)
        self.fail('Background tasks did not settle')

    def clean(self):
        self.assertFalse(self.proc.pending)
        self.assertFalse(self.proc.dependents)
        self.assertFalse(self.proc.requested_objects)

    async def test_parallel_requests_shared_dependencies_and_duplicates(self):
        c, d = obj('c'), obj('d')
        a, b = obj('a', c, d), obj('b', c)
        await self.proc.receive_object(a, self.a)
        await self.proc.receive_object(a, self.b)
        await self.proc.receive_object(b, self.b)
        await self.settle()
        for writer in (self.a, self.b):
            self.assertCountEqual([m['objectid'] for m in writer.messages], [calculate_objectid(c), calculate_objectid(d)])
        await asyncio.gather(self.proc.receive_object(c, self.a), self.proc.receive_object(c, self.b))
        await self.settle()
        self.assertFalse(self.store.has_object(calculate_objectid(a)))
        self.assertTrue(self.store.has_object(calculate_objectid(b)))
        await self.proc.receive_object(d, self.b)
        await self.settle()
        self.assertCountEqual(self.validation.calls, list(map(calculate_objectid, (a,b,c,d))))
        self.clean()

    async def test_receive_deadline_is_not_validation_deadline(self):
        c = obj('c'); b = obj('b', c); a = obj('a', b)
        await self.proc.receive_object(a, self.a)
        await asyncio.sleep(.09)
        await self.proc.receive_object(b, self.b)
        self.assertIsNone(self.proc.pending[calculate_objectid(a)].timer)
        await asyncio.sleep(.09)  # total > .15, but each direct fetch < .15
        await self.proc.receive_object(c, self.a)
        await self.settle()
        self.assertEqual(self.gossip, list(map(calculate_objectid, (c,b,a))))
        self.clean()

    async def test_timeout_propagates_and_retry_works(self):
        c = obj('c'); b = obj('b', c); a = obj('a', b)
        await self.proc.receive_object(a, self.a)
        await self.proc.receive_object(b, self.b)
        await asyncio.sleep(.19)
        await self.settle()
        for w in (self.a, self.b):
            self.assertEqual([m['name'] for m in w.messages if m['type']=='error'], ['UNFINDABLE_OBJECT'])
            self.assertFalse(w.closed)
        self.clean()
        await self.proc.receive_object(a, self.a)
        await self.proc.receive_object(b, self.b)
        await self.proc.receive_object(c, self.a)
        await self.settle()
        self.assertTrue(self.store.has_object(calculate_objectid(a)))
        self.clean()

    async def test_invalid_ancestor_propagates_diamond_once(self):
        c = obj('c', invalid=True); b = obj('b', c); d = obj('d', c); a = obj('a', b, d)
        await self.proc.receive_object(a, self.a)
        await self.proc.receive_object(b, self.a)
        await self.proc.receive_object(d, self.a)
        await self.proc.receive_object(c, self.b)
        await self.settle()
        self.assertEqual([m['name'] for m in self.a.messages if m['type']=='error'], ['INVALID_ANCESTRY']*3)
        self.assertEqual([m['name'] for m in self.b.messages if m['type']=='error'], ['INVALID_FORMAT'])
        self.assertTrue(self.a.closed and self.b.closed)
        self.assertFalse(self.store.objects)
        self.clean()

    async def test_already_pending_dependency_does_not_get_second_timer(self):
        c = obj('c'); b = obj('b', c); a = obj('a', b)
        await self.proc.receive_object(b, self.a)
        await self.proc.receive_object(a, self.b)
        self.assertIsNone(self.proc.pending[calculate_objectid(a)].timer)
        await self.proc.receive_object(c, self.a)
        await self.settle()
        self.assertTrue(self.store.has_object(calculate_objectid(a)))
        self.clean()

    async def test_shared_missing_request_survives_other_timeout(self):
        c, d = obj('c'), obj('d')
        a, b = obj('a', c, d), obj('b', c)
        await self.proc.receive_object(a, self.a)
        await asyncio.sleep(.09)
        await self.proc.receive_object(b, self.b)
        await asyncio.sleep(.09)
        self.assertNotIn(calculate_objectid(a), self.proc.pending)
        self.assertIn(calculate_objectid(c), self.proc.requested_objects)
        await self.proc.receive_object(c, self.a)
        await self.settle()
        self.assertTrue(self.store.has_object(calculate_objectid(b)))
        self.clean()


def signed_spend(key, parent, *, index=0, value=1):
    pub = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
    tx = {'type':'transaction', 'inputs':[{'outpoint':{'txid':calculate_objectid(parent), 'index':index}, 'sig':None}], 'outputs':[{'pubkey':pub,'value':value}]}
    tx['inputs'][0]['sig'] = key.sign(json.dumps(tx, sort_keys=True, separators=(',',':')).encode()).hex()
    return tx


# Reuse the real TCP fixture without re-running inherited tests in discovery.
class RecursiveTCPTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = Task3IntegrationTests.asyncSetUp
    asyncTearDown = Task3IntegrationTests.asyncTearDown
    _accept = Task3IntegrationTests._accept
    _receive = Task3IntegrationTests._receive
    _send = Task3IntegrationTests._send
    _connect = Task3IntegrationTests._connect
    _expect = Task3IntegrationTests._expect

    async def test_out_of_order_signed_transactions(self):
        a, b = await self._connect(), await self._connect()
        key = Ed25519PrivateKey.generate()
        pub = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
        c = {'type':'transaction','height':2,'outputs':[{'pubkey':pub,'value':10}]}
        p = signed_spend(key, c, value=9)
        q = signed_spend(key, p, value=8)
        await self._send(a, {'type':'object','object':q})
        for client in (a,b):
            await self._expect(client, 'getobject', objectid=calculate_objectid(p))
        await self._send(b, {'type':'getobject','objectid':calculate_objectid(q)})
        await self._expect(b, 'error', error='UNKNOWN_OBJECT')
        await self._send(b, {'type':'object','object':p})
        for client in (a,b):
            await self._expect(client, 'getobject', objectid=calculate_objectid(c))
        await self._send(a, {'type':'object','object':c})
        for client in (a,b):
            for tx in (c,p,q):
                await self._expect(client, 'ihaveobject', objectid=calculate_objectid(tx))
        self.assertTrue(self.store.has_object(calculate_objectid(q)))

    async def test_invalid_transaction_propagates_to_block_and_descendant(self):
        a,b = await self._connect(), await self._connect()
        invalid = copy.deepcopy(COINBASE)
        invalid['outputs'][0]['value'] = -1
        parent = copy.deepcopy(BLOCK); parent['txids'] = [calculate_objectid(invalid)]
        child = copy.deepcopy(BLOCK); child['txids'] = []; child['previd'] = calculate_objectid(parent); child['created'] += 1
        # Only PoW is bypassed here; all other real block checks remain active.
        with patch('block.BlockValidator.validate_proof_of_work'):
            await self._send(a, {'type':'object','object':child})
            await self._expect(a, 'getobject', objectid=calculate_objectid(parent))
            await self._send(a, {'type':'object','object':parent})
            await self._expect(a, 'getobject', objectid=calculate_objectid(invalid))
            await self._send(b, {'type':'object','object':invalid})
            await self._expect(b, 'error', error='INVALID_FORMAT')
            for _ in range(2):
                await self._expect(a, 'error', error='INVALID_ANCESTRY')
        for item in (invalid,parent,child):
            self.assertFalse(self.store.has_object(calculate_objectid(item)))

    async def test_missing_parent_and_transactions_requested_in_parallel(self):
        a,b = await self._connect(), await self._connect()
        child = copy.deepcopy(BLOCK); child['previd'] = BLOCK_ID; child['created'] += 1
        cb = copy.deepcopy(COINBASE); cb['height'] = 2
        child['txids'] = [calculate_objectid(cb)]
        # Pre-mined nonce for this exact child: exercise real PoW validation.
        child['nonce'] = '0' * 59 + '1f100'
        await self._send(a, {'type':'object','object':child})
        for client in (a,b):
            received = [await self._expect(client, 'getobject') for _ in range(2)]
            self.assertCountEqual([m['objectid'] for m in received], [BLOCK_ID, calculate_objectid(cb)])
        await self._send(a, {'type':'object','object':cb})
        await self._send(b, {'type':'object','object':BLOCK})
        await self._expect(a, 'getobject', objectid=COINBASE_ID)
        await self._send(a, {'type':'object','object':COINBASE})
        await self._expect(a, 'ihaveobject', objectid=calculate_objectid(child))
        self.assertTrue(self.store.has_object(calculate_objectid(child)))
        self.assertIsNotNone(self.store.get_utxo(calculate_objectid(child)))

    async def test_known_bad_signature_rejected_even_with_missing_input(self):
        a = await self._connect()
        key = Ed25519PrivateKey.generate()
        pub = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
        cb = {'type':'transaction','height':1,'outputs':[{'pubkey':pub,'value':5}]}
        await self._send(a, {'type':'object','object':cb})
        await self._expect(a, 'ihaveobject', objectid=calculate_objectid(cb))
        tx = signed_spend(key, cb)
        tx['inputs'].insert(0, {'outpoint':{'txid':'f'*64,'index':0},'sig':'0'*128})
        await self._send(a, {'type':'object','object':tx})
        await self._expect(a, 'error', error='INVALID_TX_SIGNATURE')
        self.assertFalse(self.store.has_object(calculate_objectid(tx)))


# unittest discovers imported TestCase classes as well; only run our own here.
del Task3IntegrationTests
