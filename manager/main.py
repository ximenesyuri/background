import time
import threading
from datetime import datetime
import psutil
from typed import Str, Maybe, Int, Bool, Function, Nill, Dict, Any, List, Tuple
from utils import thread, log, cron as cron_
from utils.types import Cron
from manager.mods.helper import _parse_memory_limit, _normalize_path


Job = Nill
Job.__display__ = 'Job'

Process = Nill
Process.__display__ = 'Process'

class _RuntimeEntry:
    def __init__(
        self,
        fullname: Str,
        kind: Str,
        func: Function,
        sleep: Maybe(Int)=None,
        interval: Maybe(Int)=None,
        cron: Maybe(Cron)=None,
        max_cpu: Maybe(Int)=None,
        max_memory: Maybe(Str)=None,
    ):
        self.fullname = fullname
        self.kind = kind
        self.func = func

        # Process-specific
        self.sleep = sleep

        # Job-specific
        self.interval = interval
        self.cron = cron

        # Resource limits
        self.max_cpu = max_cpu
        self.max_memory_bytes = _parse_memory_limit(max_memory)

        # Runtime state
        self.stop_event = None
        self.state = "registered"
        self.last_exit_code = None

        now = datetime.now()
        self.created_at = now
        self.updated_at = now


class Manager:
    def __init__(
        self,
        max_cpu: Maybe(Int) = None,
        max_memory: Maybe(Str) = None,
    ):
        self._log = log()
        self._entries = {}
        self._executor = None
        self._initialized = False

        # Manager-wide resource limits
        self._max_cpu = max_cpu
        self._max_memory_bytes = _parse_memory_limit(max_memory)

        # Global throttle flag: when set, all runners pause between iterations.
        self._throttle = threading.Event()

        # Resource monitor thread
        self._monitor_thread = None
        self._monitor_stop = threading.Event()

        # psutil process handle
        self._ps_proc = psutil.Process()
        self._ps_ncpu = psutil.cpu_count(logical=True) or 1

    def process(
        self,
        path: Str,
        sleep: Int=0,
        max_cpu: Maybe(Int)=None,
        max_memory: Maybe(Str)=None,
    ):
        fullname = _normalize_path(path)

        def decorator(func: Function) -> Function:
            if fullname in self._entries:
                raise ValueError(f"Process/job with name '{fullname}' already registered")

            entry = _RuntimeEntry(
                fullname=fullname,
                kind='process',
                func=func,
                sleep=sleep,
                max_cpu=max_cpu,
                max_memory=max_memory,
            )
            self._entries[fullname] = entry
            self._log.debug(
                f"Registered process '{fullname}' (sleep={sleep}, "
                f"max_cpu={max_cpu}, max_memory={max_memory})"
            )
            return func

        return decorator

    def job(
        self,
        path: Str,
        interval: Maybe(Int)=None,
        cron: Maybe(Cron)=None,
        max_cpu: Maybe(Int)=None,
        max_memory: Maybe(Str)=None,
    ):
        fullname = _normalize_path(path)

        def decorator(func: Function) -> Function:
            if fullname in self._entries:
                raise ValueError(f"Process/job with name '{fullname}' already registered")

            entry = _RuntimeEntry(
                fullname=fullname,
                kind='job',
                func=func,
                interval=interval,
                cron=cron,
                max_cpu=max_cpu,
                max_memory=max_memory,
            )
            self._entries[fullname] = entry
            self._log.debug(
                f"Registered job '{fullname}' (interval={interval}, cron={cron!r}, "
                f"max_cpu={max_cpu}, max_memory={max_memory})"
            )
            return func

        return decorator

    def _make_process_runner(self, entry: _RuntimeEntry) -> Function:
        fullname = entry.fullname
        func = entry.func
        sleep = int(entry.sleep or 0)
        stop_event = entry.stop_event
        logger = self._log

        def runner(*args: Tuple, **kwargs: Dict) -> None:
            logger.info(f"[{fullname}] Process started.")
            try:
                while stop_event is not None and not stop_event.is_set():
                    while self._throttle.is_set() and not stop_event.is_set():
                        time.sleep(0.1)

                    try:
                        func(*args, **kwargs)
                    except Exception as e:
                        logger.error(f"[{fullname}] Unhandled exception in process: {e}")
                    if stop_event.is_set():
                        break
                    if sleep > 0:
                        logger.debug(f"[{fullname}] Sleeping '{sleep}' seconds...")
                        for _ in range(sleep):
                            if stop_event.is_set():
                                break
                            while self._throttle.is_set() and not stop_event.is_set():
                                time.sleep(0.1)
                            time.sleep(1)
            finally:
                logger.info(f"[{fullname}] Process terminated.")

        return runner

    def _make_job_runner(self, entry: _RuntimeEntry) -> Function:
        fullname = entry.fullname
        func = entry.func
        interval = entry.interval
        cron = entry.cron
        stop_event = entry.stop_event
        logger = self._log

        oneshot = (interval is None and cron is None)

        def runner(*args: Tuple, **kwargs: Dict) -> None:
            logger.info(f"[{fullname}] Job started.")
            try:
                while stop_event is not None and not stop_event.is_set():
                    while self._throttle.is_set() and not stop_event.is_set():
                        time.sleep(0.1)

                    try:
                        func(*args, **kwargs)
                    except Exception as e:
                        logger.error(f"[{fullname}] Unhandled exception in job: {e}")

                    if oneshot or stop_event.is_set():
                        break

                    if cron:
                        now = datetime.now()
                        next_time = cron_.next_run(cron, now)
                        delay = max(0.0, (next_time - now).total_seconds())
                    else:
                        delay = float(interval or 0)

                    logger.debug(f"[{fullname}] Next run in {delay} seconds...")
                    remaining = int(delay)
                    while remaining > 0 and not stop_event.is_set():
                        while self._throttle.is_set() and not stop_event.is_set():
                            time.sleep(0.1)
                        time.sleep(1)
                        remaining -= 1
            finally:
                logger.info(f"[{fullname}] Job terminated.")

        return runner

    def _start_entry(self, entry: _RuntimeEntry) -> None:
        if entry.state == 'running':
            return

        if self._executor is None:
            raise RuntimeError("Executor not initialized; call .start() first.")

        prev_state = entry.state

        self._log.info(f"Starting {entry.kind} '{entry.fullname}'...")

        entry.state = 'running'
        entry.last_exit_code = None
        entry.updated_at = datetime.now()

        entry.stop_event = threading.Event()

        if entry.kind == 'process':
            runner = self._make_process_runner(entry)
        elif entry.kind == 'job':
            runner = self._make_job_runner(entry)
        else:
            raise RuntimeError(f"Unknown entry kind '{entry.kind}' for '{entry.fullname}'")

        if prev_state in ('registered', 'killed'):
            self._executor.new(name=entry.fullname, task=runner)
        elif prev_state == 'stopped':
            self._executor.restart(name=entry.fullname, task=runner)
        else:
            raise RuntimeError(f"Unknown state '{prev_state}' for '{entry.fullname}'")

    def _monitor_resources(self) -> None:
        self._ps_proc.cpu_percent(interval=None)

        while not self._monitor_stop.is_set():
            time.sleep(1.0)
            if self._monitor_stop.is_set():
                break

            cpu_raw = self._ps_proc.cpu_percent(interval=None)
            cpu_pct = cpu_raw / self._ps_ncpu

            mem_info = self._ps_proc.memory_info()
            mem_bytes = mem_info.rss

            throttled = False

            if self._max_cpu is not None and cpu_pct > self._max_cpu:
                self._log.warning(
                    f"CPU usage {cpu_pct:.1f}% exceeds limit {self._max_cpu}%; throttling..."
                )
                throttled = True

            if self._max_memory_bytes is not None and mem_bytes > self._max_memory_bytes:
                self._log.warning(
                    f"Memory usage {mem_bytes} bytes exceeds limit "
                    f"{self._max_memory_bytes} bytes; throttling..."
                )
                throttled = True

            if throttled:
                self._throttle.set()
            else:
                self._throttle.clear()

    def _start_monitor(self) -> Nill:
        if self._monitor_thread is not None:
            return
        if self._max_cpu is None and self._max_memory_bytes is None:
            return

        self._monitor_stop.clear()
        self._monitor_thread = threading.Thread(
            target=self._monitor_resources,
            name="ManagerResourceMonitor",
            daemon=True,
        )
        self._monitor_thread.start()
        self._log.info("Resource monitor started.")

    def _ensure_executor(self, workers: Maybe(Int)=None) -> Nill:
        if self._executor is None:
            self._executor = thread(workers)

    def _resolve_targets(self, names) -> Dict:
        if not names:
            return dict(self._entries)

        targets = {}
        for name in names:
            fullname = _normalize_path(name)
            entry = self._entries.get(fullname)
            if entry is None:
                raise ValueError(f"No process/job with name '{fullname}'")
            targets[fullname] = entry
        return targets

    def start(self, *names: Str, workers: Maybe(Int)=None, block: Bool=False) -> Nill:
        self._ensure_executor(workers)
        if not self._entries:
            self._log.warning("No processes or jobs registered to start.")
        self._initialized = True

        targets = self._resolve_targets(names)

        for entry in targets.values():
            self._start_entry(entry)

        self._start_monitor()

        if block:
            self._block_forever()

    def _block_forever(self) -> None:
        self._log.info("Manager is now running. Press Ctrl+C to exit main thread.")
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            self._log.info("KeyboardInterrupt received. Exiting main thread.")
            self._monitor_stop.set()

    def kill(self, *names: Str, code: Int=0) -> Nill:
        if not self._initialized:
            raise RuntimeError("Manager has not been started yet (call .start() first).")
        if self._executor is None:
            raise RuntimeError("Executor not initialized; nothing to kill.")

        targets = self._resolve_targets(names)

        for fullname, entry in targets.items():
            if entry.state != "running":
                raise RuntimeError(
                    f"Cannot kill '{fullname}': it is not running."
                )

        for fullname, entry in targets.items():
            self._log.info(f"Killing {entry.kind} '{fullname}' with code {code}...")
            entry.last_exit_code = code
            if entry.stop_event is not None:
                entry.stop_event.set()
            self._executor.rm(fullname)
            entry.state = "killed"
            entry.updated_at = datetime.now()
            entry.stop_event = None

    def stop(self, *names: Str) -> Nill:
        if not self._initialized:
            raise RuntimeError("Manager has not been started yet (call .start() first).")

        targets = self._resolve_targets(names)

        # Validate
        for fullname, entry in targets.items():
            if entry.state != "running":
                raise RuntimeError(
                    f"Cannot stop '{fullname}': it is not running."
                )

        # Stop
        for fullname, entry in targets.items():
            self._log.info(f"Stopping {entry.kind} '{fullname}'...")
            if entry.stop_event is not None:
                entry.stop_event.set()
            entry.state = "stopped"
            entry.updated_at = datetime.now()
            entry.stop_event = None

    def list(self) -> List(Str):
        if not self._initialized:
            raise RuntimeError("Manager has not been started yet (call .start() first).")

        return sorted(self._entries.keys())

    def _entry_info(self, entry: _RuntimeEntry) -> Dict(Str, Any):
        return {
            "name": entry.fullname,
            "type": entry.kind,
            "created_at": entry.created_at,
            "updated_at": entry.updated_at,
            "status": entry.state,
        }

    def get(self, name: Maybe(Str)=None) -> Any:
        if not self._initialized:
            raise RuntimeError("Manager has not been started yet (call .start() first).")

        if name is None:
            return {
                fullname: self._entry_info(entry)
                for fullname, entry in self._entries.items()
            }

        fullname = _normalize_path(name)
        entry = self._entries.get(fullname)
        if entry is None:
            raise ValueError(f"No process/job with name '{fullname}'")

        return self._entry_info(entry)


class Stack:
    def __init__(
        self,
        man: Manager,
        prefix: Str,
        max_cpu: Maybe(Int)=None,
        max_memory: Maybe(Str)=None,
    ):
        self._man = man
        self._prefix = _normalize_path(prefix)
        self._max_cpu = max_cpu
        self._max_memory = max_memory

    def process(
        self,
        path: Str,
        sleep: Int=0,
        max_cpu: Maybe(Int)=None,
        max_memory: Maybe(Str)=None,
    ):
        fullname = self._prefix + _normalize_path(path)
        if max_cpu is None:
            max_cpu = self._max_cpu
        if max_memory is None:
            max_memory = self._max_memory
        return self._man.process(
            fullname,
            sleep=sleep,
            max_cpu=max_cpu,
            max_memory=max_memory,
        )

    def job(
        self,
        path: Str,
        interval: Maybe(Int)=None,
        cron: Maybe(Cron)=None,
        max_cpu: Maybe(Int)=None,
        max_memory: Maybe(Str)=None,
    ):
        fullname = self._prefix + _normalize_path(path)
        if max_cpu is None:
            max_cpu = self._max_cpu
        if max_memory is None:
            max_memory = self._max_memory
        return self._man.job(
            fullname,
            interval=interval,
            cron=cron,
            max_cpu=max_cpu,
            max_memory=max_memory,
        )

