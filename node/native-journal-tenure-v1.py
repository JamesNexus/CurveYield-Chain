"""Candidate sequencing-tenure journal lifecycle.
The existing native coordinator decides leadership. This module never changes
priorities, acquires locks, starts Nitro, handles credentials, or submits work.
"""
import time

class Tenure:
    def __init__(self,chosen,fresh_journal,clock=time.monotonic):
        self.chosen=chosen
        self.fresh_journal=fresh_journal
        self.clock=clock
        self.retry_at=0
        self.backoff=2
        self.journal=None
        self.stop_gateway=None

    def is_chosen(self):
        try:return self.chosen() is True
        except Exception:return False

    def tick(self):
        if not self.is_chosen():
            self.close()
            self.retry_at=0
            self.backoff=2
            return "standby"
        if self.journal is not None and self.stop_gateway is not None and self.journal.admitting:
            return "chosen_ready"
        if self.clock()<self.retry_at:
            return "reconciliation_backoff"
        # Reacquire from latest canonical durable state, not the prior
        # tenure's cached Git head. No gateway before full reconciliation.
        self.close()
        try:
            candidate=self.fresh_journal(self.is_chosen)
            if not self.is_chosen():return "standby"
            candidate.recover(seconds=68)
            if not self.is_chosen():return "standby"
            stop=candidate.start()
            self.journal=candidate
            self.stop_gateway=stop
            if not self.is_chosen():
                self.close()
                return "standby"
            self.retry_at=0
            self.backoff=2
            return "chosen_ready"
        except Exception:
            self.close()
            self.retry_at=self.clock()+self.backoff
            self.backoff=min(30,self.backoff*2)
            return "reconciliation_failed"

    def close(self):
        old=self.journal
        stop=self.stop_gateway
        self.journal=None
        self.stop_gateway=None
        if old is not None:old.admitting=False
        if stop is not None:stop()
