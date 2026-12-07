"""Advance broker reconciliation outside the market-data checkpoint lock."""

from datetime import datetime, timezone
from threading import Event, Lock, Thread

from .continuous_dispatch import dispatch_authority_epoch
from .native_shared_cash_dispatch import SharedCashDispatchJournal, SharedCashNoAttempt


class SharedCashRuntimeDriver:
    def __init__(self, path, deployment_id, *, project, lookup, prepare, submit, live, reporter=None):
        self.journal = SharedCashDispatchJournal(path)
        self.deployment_id = deployment_id
        self.project = project
        self.lookup = lookup
        self.prepare = prepare
        self.submit = submit
        self.live = live
        self.reporter = reporter
        self.status = {"status": "WAITING_OPEN"}
        self._lock = Lock()
        self._wake = Event()
        self._stop = Event()
        self._latest = None
        self._epoch = ""
        self._thread = Thread(target=self._run, name="live-shared-cash-rebalance", daemon=True)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._wake.set()

    def offer(self, observation, epoch):
        if not epoch or self._stop.is_set():
            return
        with self._lock:
            if self._latest is None or self._latest.opening <= observation.opening:
                self._latest = observation
                self._epoch = epoch
                self._wake.set()

    def _run(self):
        while not self._stop.is_set():
            self._wake.clear()
            try:
                self.advance_once()
            except Exception as error:
                # The coordinator's durable claim remains the source of
                # truth if an unavailable adapter interrupted any operation.
                self.status = {"status": "RECONCILIATION_REQUIRED", "reason": type(error).__name__}
            self._wake.wait(timeout=1)

    def advance_once(self):
        with self._lock:
            observation, epoch = self._latest, self._epoch
        projection = {}
        prepared = {}

        def project(exact_observation, terminal_sales):
            value = self.project(exact_observation, terminal_sales)
            projection.clear()
            projection.update(value)
            return value

        def eligible():
            return bool(not self._stop.is_set() and epoch and epoch == dispatch_authority_epoch() and self.live())

        def prepare(leg):
            if (not eligible() or observation is None
                    or datetime.fromisoformat(leg["opening"]) != observation.opening
                    or leg["boundaryHash"] != observation.evidence[leg["memberId"]]["boundaryHash"]):
                return False
            prepared[leg["intentKey"]] = self.prepare(observation, leg, projection)
            return True

        def submit(leg):
            if not eligible():
                return SharedCashNoAttempt(leg["roundId"], leg["intentKey"], epoch)
            return self.submit(prepared[leg["intentKey"]], epoch)

        previous_status = self.status
        self.status = self.journal.advance(
            observation, deployment_id=self.deployment_id,
            now=lambda: datetime.now(timezone.utc), project=project, lookup=self.lookup,
            prepare=prepare, submit=submit, eligible=eligible, authority_epoch=epoch,
        )
        if self.reporter is not None and (self.status != previous_status or self.reporter.retry_due()):
            self.reporter.offer(self.journal, self.deployment_id,
                                projection if "settlement" in self.status else None)
        return self.status
