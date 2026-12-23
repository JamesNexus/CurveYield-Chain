"""Pure publication scheduling policy; no RPC, private keys or transaction submission.

Candidate for integration with mainnet-handoff-v3.py. Physical slots remain
the existing 1/2 alternation; position is logical, durable, and independent.
This module deliberately does not authorize or execute transactions.
"""
from dataclasses import dataclass
from itertools import product
import unittest

@dataclass(frozen=True)
class Decision:
    next_position: int
    due: bool
    fee_eligible: bool

FEE_CAP_PERCENT=105

def total_fee_cap(minimum_fee_wei: int | None) -> int | None:
    if type(minimum_fee_wei) is not int or minimum_fee_wei<=0:return None
    return minimum_fee_wei*FEE_CAP_PERCENT//100

def decide(position: int, pending: bool, unpublished: bool,
           minimum_fee_wei: int | None, base_fee_wei: int | None,
           predecessor_reconciled: bool) -> Decision:
    if type(position) is not int or not 1 <= position <= 4:
        raise ValueError("invalid cycle position")
    due = pending or (position == 4 and unpublished)
    valid = (type(minimum_fee_wei) is int and minimum_fee_wei > 0
             and type(base_fee_wei) is int and base_fee_wei >= 0)
    return Decision(position % 4 + 1, due,
                    bool(due and valid and base_fee_wei <= total_fee_cap(minimum_fee_wei)
                         and predecessor_reconciled))

def fee_cap_policy(minimum_fee_wei: int | None, base_fee_wei: int | None,
                   max_fee_per_gas: int, max_priority_fee_per_gas: int) -> bool:
    """Pure numeric predicate only; no submission or signing.
    
    The total fee cap is 105% of the verified on-chain minimum, rounded down
    to integer wei. The actual base fee cannot exceed that cap at execution. A tip ceiling is independent,
    but effective tip is zero if the base fee equals the total fee cap.
    """
    values = (minimum_fee_wei, base_fee_wei, max_fee_per_gas, max_priority_fee_per_gas)
    if not all(type(x) is int and x >= 0 for x in values):
        return False
    return bool(minimum_fee_wei > 0
                and 0 <= base_fee_wei <= max_fee_per_gas <= total_fee_cap(minimum_fee_wei)
                and 0 <= max_priority_fee_per_gas <= min(100_000,max_fee_per_gas))

def pending_after(due: bool, canonical_target_confirmed: bool) -> bool:
    """Only positively reconciled canonical completion clears an obligation."""
    return due and not canonical_target_confirmed

@dataclass(frozen=True)
class PublicationTarget:
    number: int
    block_hash: str

def carry_target(position: int, previous: PublicationTarget | None,
                 scheduled_head: PublicationTarget | None,
                 canonical_number: int,
                 exact_target_confirmed: bool) -> PublicationTarget | None:
    """Retain the complete publication watermark, not a batch count.

    The caller must independently verify whether the canonical chain contains
    the target's exact hash. A partial publication may advance canonical_number
    but cannot clear the prior target. A later scheduled cycle may extend it.
    This function never determines authority or broadcasts.
    """
    if not 1 <= position <= 4:
        raise ValueError("invalid position")
    target = previous
    if position == 4 and scheduled_head is not None:
        if target is None or scheduled_head.number > target.number:
            target = scheduled_head
            # Confirmation applies to the old target, never a new extension.
            exact_target_confirmed = False
        elif (scheduled_head.number == target.number
              and scheduled_head.block_hash != target.block_hash):
            raise ValueError("conflicting target hashes")
    if target is not None and exact_target_confirmed and canonical_number >= target.number:
        return None
    return target

class PolicyTests(unittest.TestCase):
    def test_multiple_batches(self):
        target=PublicationTarget(250,"target250")
        self.assertEqual(carry_target(4,None,target,150,False),target)
        self.assertEqual(carry_target(1,target,None,200,False),target)
        self.assertEqual(carry_target(2,target,None,249,False),target)
        self.assertEqual(carry_target(2,target,None,250,False),target)
        self.assertIsNone(carry_target(2,target,None,250,True))
        self.assertIsNone(carry_target(3,target,None,300,True))
        higher=PublicationTarget(300,"target300")
        self.assertEqual(carry_target(4,target,higher,250,True),higher)
        with self.assertRaises(ValueError):
            carry_target(4,target,PublicationTarget(250,"wrong"),250,True)

    def test_matrix(self):
        for pos, pending, unposted, high, known, reconciled in product(
                range(1,5), *[(False,True)]*5):
            with self.subTest(pos=pos,pending=pending,unposted=unposted,
                              high=high,known=known,reconciled=reconciled):
                minimum = 20_000_000 if known else None
                base = 30_000_000 if high else 20_000_000
                d=decide(pos,pending,unposted,minimum,base,reconciled)
                self.assertEqual(d.next_position,pos%4+1)
                self.assertEqual(d.due,pending or (pos==4 and unposted))
                self.assertEqual(d.fee_eligible,
                                 d.due and known and not high and reconciled)
                self.assertEqual(pending_after(d.due,False),d.due)
                self.assertFalse(pending_after(d.due,True))
    def test_rotation(self):
        position,pending=1,False
        attempts=[]
        for n in range(1,10):
            fee=30_000_000 if n in (4,5) else 20_000_000
            d=decide(position,pending,True,20_000_000,fee,True)
            if d.fee_eligible: attempts.append(n)
            pending=pending_after(d.due,d.fee_eligible)
            position=d.next_position
        self.assertEqual(attempts,[6,8])
    def test_dynamic_floor(self):
        self.assertTrue(decide(4,False,True,40_000_000,40_000_000,True).fee_eligible)
        self.assertFalse(decide(4,False,True,10_000_000,20_000_000,True).fee_eligible)
        self.assertFalse(decide(4,False,True,None,20_000_000,True).fee_eligible)
        self.assertFalse(decide(4,False,True,20_000_000,None,True).fee_eligible)
    def test_strict_total_fee_policy(self):
        self.assertTrue(fee_cap_policy(20_000_000,20_000_000,20_000_000,100_000))
        self.assertTrue(fee_cap_policy(20_000_000,20_000_001,21_000_000,0))
        self.assertTrue(fee_cap_policy(20_000_000,21_000_000,21_000_000,100_000))
        self.assertFalse(fee_cap_policy(20_000_000,21_000_001,21_000_000,0))
        self.assertFalse(fee_cap_policy(20_000_000,20_000_000,21_000_001,0))
        self.assertEqual(total_fee_cap(20_000_000),21_000_000)
        self.assertEqual(total_fee_cap(30_000_000),31_500_000)
        self.assertEqual(total_fee_cap(101),106)
        self.assertIsNone(total_fee_cap(None))
        self.assertTrue(decide(4,False,True,20_000_000,21_000_000,True).fee_eligible)
        self.assertFalse(decide(4,False,True,20_000_000,21_000_001,True).fee_eligible)
        self.assertFalse(fee_cap_policy(20_000_000,20_000_000,20_000_000,100_001))
        self.assertFalse(fee_cap_policy(None,20_000_000,20_000_000,0))
        self.assertFalse(fee_cap_policy(20_000_000,None,20_000_000,0))
        self.assertTrue(fee_cap_policy(30_000_000,30_000_000,30_000_000,0))
        self.assertFalse(fee_cap_policy(10_000_000,10_000_000,20_000_000,0))

    def test_bad_position(self):
        for pos in (0,5,-1,True,None):
            with self.assertRaises(ValueError):
                decide(pos,False,True,20_000_000,20_000_000,True)

if __name__ == "__main__":
    unittest.main()
