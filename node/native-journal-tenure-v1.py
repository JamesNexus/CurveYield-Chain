"""Candidate sequencing-tenure journal lifecycle.
The existing native coordinator decides leadership. This module never changes
priorities, acquires locks, starts Nitro, handles credentials, or submits work.
"""
class Tenure:
    def __init__(self,chosen,fresh_journal):
        self.chosen=chosen
        self.fresh_journal=fresh_journal
        self.journal=None
        self.stop_gateway=None

    def is_chosen(self):
        try:return self.chosen() is True
        except Exception:return False

    def tick(self):
        if not self.is_chosen():
            self.close()
            return "standby"
        if self.journal is not None and self.stop_gateway is not None and self.journal.admitting:
            return "chosen_ready"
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
            return "chosen_ready"
        except Exception:
            self.close()
            return "reconciliation_failed"

    def close(self):
        old=self.journal
        stop=self.stop_gateway
        self.journal=None
        self.stop_gateway=None
        if old is not None:old.admitting=False
        if stop is not None:stop()
