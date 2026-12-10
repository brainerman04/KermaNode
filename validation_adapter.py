"""Task 4: dependency-aware validation of transactions and blocks.

The network coordinator calls check() as soon as an object arrives, then again
when its dependencies become valid. Only after check() returns an empty set is
persist() allowed to publish the object and its UTXO state.

No network I/O occurs here: the coordinator owns recursive fetching and timeouts.
"""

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
        """Run every check possible now; return IDs that need fetching.

        Raises ObjectValidationError immediately for an invalid known part.
        An object is NOT valid merely because some of its dependencies are
        missing; those must be received, checked and persisted first.
        """
        if not isinstance(obj, dict):
            raise ObjectValidationError(errorType.INV_FORM, 'Object must be a JSON object.')
        kind = obj.get('type')
        if kind == 'transaction':
            return set(self.transaction_validator(obj, self.store, allow_missing=True) or ())
        if kind == 'block':
            return self._check_block(obj)
        raise ObjectValidationError(errorType.INV_FORM, 'Unknown object type.')

    def _check_block(self, block):
        # These checks cannot depend on the order in which the peer sends data.
        self.block.validate_block_format(block)
        self.block.validate_genesis(block)
        self.block.validate_proof_of_work(block)

        missing = set()
        parent = None
        height = None
        parent_id = block['previd']
        if parent_id is None:
            height = 0
        else:
            parent = self.store.get_object(parent_id)
            if parent is None:
                missing.add(parent_id)
            else:
                # In a valid store, all stored blocks have valid ancestry.
                parent = self.block.resolve_parent(block, self.store)
                height = self.block.calculate_block_height(block, self.store)
                if self.store.get_utxo(parent_id) is None:
                    raise ObjectValidationError(
                        errorType.INV_ANC, 'Parent lacks a validated UTXO state.'
                    )

        # A future timestamp is invalid even when the parent has not arrived.
        # If the parent is present, also check strict timestamp ordering.
        self.block.validate_timestamp(block, parent)

        transactions = []  # Preserve block order, using None for unknown txids.
        coinbase = None
        for index, txid in enumerate(block['txids']):
            tx = self.store.get_object(txid)
            transactions.append(tx)
            if tx is None:
                missing.add(txid)
                continue
            if not isinstance(tx, dict) or tx.get('type') != 'transaction':
                raise ObjectValidationError(
                    errorType.INV_FORM, f'Object {txid} is not a transaction.'
                )

            # The transaction was previously validated before being stored.
            # Recheck dependencies that are available so malformed or legacy
            # database entries are not silently accepted as block contents.
            missing.update(
                self.transaction_validator(tx, self.store, allow_missing=True) or ()
            )

            if 'height' in tx:
                # This also catches a second coinbase even if txids[0] is not
                # a coinbase. Do it before calculating fees (no 'inputs' key).
                if index != 0 or coinbase is not None:
                    raise ObjectValidationError(
                        errorType.INV_BLOCK_CB,
                        'At most one coinbase is allowed, and only at index 0.'
                    )
                coinbase = tx
                if len(tx['outputs']) != 1:
                    raise ObjectValidationError(
                        errorType.INV_FORM, 'Coinbase must have exactly one output.'
                    )
                if height is not None and tx['height'] != height:
                    raise ObjectValidationError(
                        errorType.INV_BLOCK_CB,
                        'Coinbase height does not match block height.'
                    )

        # These constraints do not require knowing the parent UTXO set. They
        # can reject a block immediately, even when its parent is missing.
        spent = set()
        for tx in transactions:
            if tx is None or 'height' in tx:
                continue
            for tx_input in tx['inputs']:
                outpoint = tx_input['outpoint']
                key = (outpoint['txid'], outpoint['index'])
                if key in spent:
                    raise ObjectValidationError(
                        errorType.INV_TX_OUT,
                        'Two block transactions spend the same outpoint.'
                    )
                spent.add(key)
                if coinbase is not None and key[0] == block['txids'][0]:
                    raise ObjectValidationError(
                        errorType.INV_TX_OUT,
                        'Cannot spend this block\'s coinbase in the same block.'
                    )

        # The fee upper bound does not require the parent UTXO set. Perform it
        # already when all referenced transactions and their inputs are known,
        # even if the parent block is not yet available.
        if coinbase is not None and all(tx is not None for tx in transactions):
            if not missing.difference({parent_id}):
                total_fees = self._calculate_fees(transactions)
                self.block.validate_coinbase_reward(coinbase, total_fees)

        return missing

    def _calculate_fees(self, transactions):
        """Compute fees only after all referenced input transactions are valid."""
        total_fees = 0
        for tx in transactions:
            if 'height' in tx:
                continue
            input_sum = 0
            for tx_input in tx['inputs']:
                outpoint = tx_input['outpoint']
                parent = self.store.get_object(outpoint['txid'])
                # Missing or structurally bad references must not crash the node.
                if parent is None:
                    raise ObjectValidationError(
                        errorType.UNKNOWN_OBJ,
                        f"Referenced transaction {outpoint['txid']} is missing."
                    )
                if (not isinstance(parent, dict) or parent.get('type') != 'transaction'
                        or not isinstance(parent.get('outputs'), list)
                        or outpoint['index'] >= len(parent['outputs'])):
                    raise ObjectValidationError(
                        errorType.INV_TX_OUT,
                        'Referenced output is invalid.'
                    )
                input_sum += parent['outputs'][outpoint['index']]['value']
            output_sum = sum(output['value'] for output in tx['outputs'])
            total_fees += input_sum - output_sum
        return total_fees

    async def persist(self, obj):
        """Persist an object after check() accepts it; avoid duplicate TX validation."""
        # The coordinator has already called check() before persist().
        # Do not validate transactions twice (including legacy mock validators).
        if obj['type'] == 'transaction':
            return await self.store.add_and_save_if_new(obj)

        # Blocks are additionally rechecked before changing UTXO state.
        missing = self.check(obj)
        if missing:
            raise ObjectValidationError(
                errorType.UNKNOWN_OBJ,
                'Dependencies are not yet valid: ' + ', '.join(sorted(missing))
            )

        transactions = [self.store.get_object(txid) for txid in obj['txids']]
        height = self.block.calculate_block_height(obj, self.store)
        coinbase = self.block.validate_block_coinbase(transactions, height, self.store)
        coinbase_id = obj['txids'][0] if coinbase is not None else None
        parent_utxo = {} if obj['previd'] is None else self.store.get_utxo(obj['previd'])
        if parent_utxo is None:
            raise ObjectValidationError(errorType.INV_ANC, 'Missing parent UTXO state.')

        # execute_block copies the parent state; a validation failure therefore
        # cannot mutate the stored UTXO state of the parent or of another fork.
        new_utxo, fees = execute_block(
            parent_utxo, transactions, coinbase_id, self.store
        )
        self.block.validate_coinbase_reward(coinbase, fees)
        await self.store.add_validated_block(obj, new_utxo)
        return True
