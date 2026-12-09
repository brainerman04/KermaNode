from block import BlockValidator
from config import errorType
from protocol import ObjectValidationError, validate_object
from utxo import execute_block


class ValidationAdapter:
    def __init__(self, store, transaction_validator=validate_object):
        self.store = store
        self.block = BlockValidator()
        self.transaction_validator = transaction_validator

    def check(self, obj):
        if obj['type'] == 'transaction':
            return set(self.transaction_validator(obj, self.store, allow_missing=True) or ())

        self.block.validate_block_format(obj)
        self.block.validate_genesis(obj)
        self.block.validate_proof_of_work(obj)
        missing = set()
        parent = None
        height = None
        if obj['previd'] is not None:
            if not self.store.has_object(obj['previd']):
                missing.add(obj['previd'])
            else:
                parent = self.block.resolve_parent(obj, self.store)
                height = self.block.calculate_block_height(obj, self.store)
                if self.store.get_utxo(obj['previd']) is None:
                    raise ObjectValidationError(errorType.INV_ANC, 'Parent has no validated UTXO state.')
        else:
            height = 0
        self.block.validate_timestamp(obj, parent)

        transactions = []
        all_transactions = True
        for index, txid in enumerate(obj['txids']):
            tx = self.store.get_object(txid)
            if tx is None:
                missing.add(txid)
                all_transactions = False
                continue
            if tx.get('type') != 'transaction':
                raise ObjectValidationError(errorType.INV_FORM, f'Object {txid} is not a transaction.')
            transactions.append(tx)
            if 'height' in tx:
                if index != 0:
                    raise ObjectValidationError(errorType.INV_BLOCK_CB, 'Coinbase must be at index 0.')
                if len(tx['outputs']) != 1:
                    raise ObjectValidationError(errorType.INV_FORM, 'Coinbase must have exactly one output.')
                if height is not None and tx['height'] != height:
                    raise ObjectValidationError(errorType.INV_BLOCK_CB, 'Coinbase height does not match block height.')

        # Fees can be checked without the parent UTXO once all txs are validated.
        if all_transactions and transactions and 'height' in transactions[0]:
            fees = sum(
                sum(self.store.get_object(i['outpoint']['txid'])['outputs'][i['outpoint']['index']]['value']
                    for i in tx['inputs']) - sum(o['value'] for o in tx['outputs'])
                for tx in transactions[1:]
            )
            self.block.validate_coinbase_reward(transactions[0], fees)
        return missing

    async def persist(self, obj):
        """Called only after check() returns no missing dependencies."""
        if obj['type'] == 'transaction':
            return await self.store.add_and_save_if_new(obj)
        transactions = [self.store.get_object(txid) for txid in obj['txids']]
        height = self.block.calculate_block_height(obj, self.store)
        coinbase = self.block.validate_block_coinbase(transactions, height, self.store)
        coinbase_id = obj['txids'][0] if coinbase is not None else None
        parent_utxo = {} if obj['previd'] is None else self.store.get_utxo(obj['previd'])
        if parent_utxo is None:
            raise ObjectValidationError(errorType.INV_ANC, 'Missing parent UTXO state.')
        updated, fees = execute_block(parent_utxo, transactions, coinbase_id, self.store)
        self.block.validate_coinbase_reward(coinbase, fees)
        await self.store.add_validated_block(obj, updated)
        return True
