"""Optional metadata-only journal wake-up hint; Git remains authoritative."""
import json, os, re, threading, time
from urllib.parse import urlsplit

CHANNEL="curveyield:7333:journal-head:v1"
class HeadNotifier:
    def __init__(self,send,retry_seconds=2.0):
        self._send=send
        self._retry=max(0.1,retry_seconds)
        self._condition=threading.Condition()
        self._latest=None
        self._serial=0
        self._stopping=False
        self._thread=threading.Thread(target=self._run,daemon=True)
        self._thread.start()

    def offer(self,head,entries):
        # Accept only a verified commit identifier and a numeric entry count.
        # Never accept a whole journal entry or any transaction contents.
        if not isinstance(head,str) or not re.fullmatch(r"[0-9a-f]{40,64}",head) or type(entries) is not int or entries<0:
            return False
        with self._condition:
            if self._stopping:return False
            self._serial+=1
            self._latest=(self._serial,{"chainId":7333,"journalHead":head,"entries":entries})
            self._condition.notify()
        return True

    def _run(self):
        while True:
            with self._condition:
                self._condition.wait_for(lambda:self._stopping or self._latest is not None)
                if self._stopping:return
                item=self._latest
            try:
                self._send(item[1])
            except Exception:
                # Hint loss is harmless: readers reconcile on reconnect and
                # periodic fallback. No error message may contain credentials.
                with self._condition:
                    if self._stopping:return
                    self._condition.wait(timeout=self._retry)
                continue
            with self._condition:
                if self._latest is not None and self._latest[0]==item[0]:
                    self._latest=None

    def close(self):
        with self._condition:
            self._stopping=True
            self._condition.notify_all()
        self._thread.join(timeout=3)

def configured_notifier():
    # Inactive in the production config until explicit candidate rollout.
    if os.environ.get("CURVEYIELD_JOURNAL_NOTIFY")!="1":return None
    url=os.environ.get("SEQUENCER_LIST","")
    if not url or urlsplit(url).scheme!="rediss":
        raise ValueError("TLS coordinator URI required")
    import redis
    options={"socket_connect_timeout":2,"socket_timeout":2,
             "ssl_cert_reqs":"required","ssl_check_hostname":True}
    ca=os.environ.get("MAINNET_COORDINATOR_REDIS_CA","")
    if ca:options["ssl_ca_data"]=ca
    client=redis.Redis.from_url(url,**options)
    return HeadNotifier(lambda payload:client.publish(CHANNEL,json.dumps(payload,separators=(",",":"))))
