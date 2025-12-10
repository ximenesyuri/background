# background.py

import time
import threading
from typed import (
    typed,
    Nill,
    name,
    Str,
    Int,
    Maybe,
    Function,
    Tuple,
    Dict,
    Any
)

from utils.mods.log import log
from utils.mods.thread import thread


# ---------------------------------------------------------------------------
# Marker type: Process
# ---------------------------------------------------------------------------

Process = Nill
Process.__display__ = "Process"


# ---------------------------------------------------------------------------
# Internal utilities
# ---------------------------------------------------------------------------

def _normalize_path(path: str) -> str:
    """
    Ensure paths are of the form '/foo/bar' (no trailing '/').
    """
    path = path.strip()
    if not path:
        return "/"
    if not path.startswith("/"):
        path = "/" + path
    if len(path) > 1 and path.endswith("/"):
        path = path[:-1]
    return path


class _ProcessDef:
    """
    Static definition of a process (path + function + sleep).
    """

    def __init__(self, path: Str, func: Function, sleep: Int):
        self.path = _normalize_path(path)
        self.func = func
        self.sleep = sleep


class _RuntimeProcess:
    """
    Runtime state of a process once registered into Background.
    """

    def __init__(
        self,
        fullname: Str,
        proc_def: _ProcessDef,
        executor: thread,
    ):
        self.fullname = fullname
        self.defn = proc_def
        self.executor = executor
        self.state = "registered"   # registered | running | stopped | killed
        self._stop_event = None
        self.last_exit_code = None


# ---------------------------------------------------------------------------
# Stack: group of processes
# ---------------------------------------------------------------------------

class Stack:
    def __init__(self, name: Maybe(Str)=None, desc: str = ""):
        self.name = name or ""
        self.desc = desc
        self._processes = []  # type: ignore[var-annotated]
        self._prefix = ""

    @property
    def processes(self):
        return list(self._processes)

    def process(self, path: Str, sleep: Int = 10):
        """
        Decorator to register a process on this stack.

        Example:
            stack_1 = Stack()

            @stack_1.process('/p1', sleep=20)
            def p1() -> Process:
                ...
        """
        norm_path = _normalize_path(path)

        def decorator(func: Function) -> Function:
            f_typed = typed(func)
            if f_typed.cod is not Process:
                raise TypeError(
                    "Codomain with wrong type.\n"
                    f"  ==> '{f_typed.__name__}': a process should return Process\n"
                    "      [expected_type] Process\n"
                    f"      [received_type] {name(f_typed.cod)}"
                )

            self._processes.append(_ProcessDef(norm_path, f_typed, sleep))
            return f_typed

        return decorator


# ---------------------------------------------------------------------------
# Background: main orchestrator
# ---------------------------------------------------------------------------

class Background:
    def __init__(self):
        self._log = log()

        self._global_defs = []
        self._stacks = []

        self._global_executor = None
        self._stack_executors = {}

        self._procs = {}  # fullname -> runtime
        self._initialized = False

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def process(self, path: Str, sleep: Int = 10):
        """
        Decorator to register a global background process.

        Example:
            bg = Background()

            @bg.process('/some_process', sleep=10)
            def some_process() -> Process:
                ...
        """
        norm_path = _normalize_path(path)

        def decorator(func: Function) -> Function:
            f_typed = typed(func)
            if f_typed.cod is not Process:
                raise TypeError(
                    "Codomain with wrong type.\n"
                    f"  ==> '{f_typed.__name__}': a process should return Process\n"
                    "      [expected_type] Process\n"
                    f"      [received_type] {name(f_typed.cod)}"
                )
            self._global_defs.append(_ProcessDef(norm_path, f_typed, sleep))
            return f_typed

        return decorator

    def include_stack(self, stack: Stack, prefix: Str = ""):
        """
        Include a Stack under an optional prefix.

        Example:
            stack_1 = Stack()

            @stack_1.process('/p1', sleep=20)
            def p1() -> Process: ...

            bg.include_stack(stack_1, prefix='/stack_1')
        """
        if self._initialized:
            raise RuntimeError("Cannot include stacks after Background.start() was initialized.")

        pref = _normalize_path(prefix) if prefix else ""
        stack._prefix = pref
        self._stacks.append((stack, pref))

    # ------------------------------------------------------------------
    # Internal initialization
    # ------------------------------------------------------------------

    def _ensure_initialized(self, workers: Maybe(Int)):
        if self._initialized:
            return

        self._log.info("Initializing background executors and process registry...")

        # Global executor
        self._global_executor = thread(workers=workers)

        # Register global processes
        for proc in self._global_defs:
            fullname = proc.path
            if fullname in self._procs:
                raise ValueError(f"Duplicate process name: '{fullname}'")
            rp = _RuntimeProcess(fullname, proc, self._global_executor)
            self._procs[fullname] = rp

        # Stack executors and processes
        for stack, pref in self._stacks:
            exec_ = thread(workers=workers)
            self._stack_executors[stack] = exec_

            for proc in stack.processes:
                if pref:
                    fullname = f"{pref.rstrip('/')}{proc.path}"
                else:
                    fullname = proc.path
                fullname = _normalize_path(fullname)
                if fullname in self._procs:
                    raise ValueError(f"Duplicate process name: '{fullname}'")
                rp = _RuntimeProcess(fullname, proc, exec_)
                self._procs[fullname] = rp

        self._initialized = True

    # ------------------------------------------------------------------
    # Runner factory
    # ------------------------------------------------------------------

    def _make_runner(
        self,
        fullname: Str,
        func: Function,
        sleep: Int,
        stop_event: threading.Event,
    ):
        logger = self._log

        def runner(*args: Tuple, **kwargs: Dict) -> Any:
            try:
                while not stop_event.is_set():
                    try:
                        func(*args, **kwargs)
                    except Exception as e:
                        logger.error(f"[{fullname}] Unhandled exception: {e}")

                    if stop_event.is_set():
                        break

                    logger.debug(f"[{fullname}] Sleeping '{sleep}' seconds...")
                    # Sleep in 1-second chunks so kill/stop is responsive
                    remaining = sleep
                    while remaining > 0 and not stop_event.is_set():
                        time.sleep(1)
                        remaining -= 1
            finally:
                logger.info(f"[{fullname}] Process terminated.")

        return runner

    # ------------------------------------------------------------------
    # Name resolution
    # ------------------------------------------------------------------

    def _resolve_targets(self, names):
        """
        Resolve given paths to runtime processes.

        - If names is empty: all processes.
        - If a name matches exactly, that process is included.
        - If a name is a prefix (e.g. '/stack_1'), all '/stack_1/...'
          are included.
        """
        if not self._initialized:
            raise RuntimeError("Background has not been started yet (call .start() first).")

        if not names:
            return dict(self._procs)

        result = {}

        for raw in names:
            pattern = _normalize_path(raw)
            matched = False
            for fullname, rp in self._procs.items():
                if fullname == pattern or fullname.startswith(pattern + "/"):
                    result[fullname] = rp
                    matched = True
            if not matched:
                raise ValueError(f"No process matches pattern '{pattern}'")
        return result

    # ------------------------------------------------------------------
    # Start
    # ------------------------------------------------------------------

    def _start_one(self, rp: _RuntimeProcess):
        """
        Start or restart a single runtime process according to its state.
        """
        if rp.state == "running":
            return  # already running

        stop_event = threading.Event()
        rp._stop_event = stop_event
        runner = self._make_runner(rp.fullname, rp.defn.func, rp.defn.sleep, stop_event)

        if rp.state in ("registered", "killed"):
            # First-time start or killed restart -> new() -> goes to end
            rp.executor.new(name=rp.fullname, task=runner)
        elif rp.state == "stopped":
            # Stopped restart -> keep position -> restart()
            rp.executor.restart(name=rp.fullname, task=runner)
        else:
            raise RuntimeError(f"Unknown state '{rp.state}' for process '{rp.fullname}'")

        rp.state = "running"
        rp.last_exit_code = None
        self._log.debug(f"Starting process '{rp.fullname}'...")

    def start(self, *names: Str, workers: Maybe(Int)=None, block: bool=True):
        """
        Start background processes.

        - First call creates executors with `workers` (for global and stack threads).
        - If no names: start all processes that are not currently running.
        - If names are provided:
            - '/some_process' starts that single process.
            - '/stack_1' starts all processes whose names start with '/stack_1/'.

        Example:
            bg.start()  # start everything
            bg.start('/stack_1/process_1', '/some_process')
            bg.start('/stack_1', workers=5)
        """
        self._ensure_initialized(workers)

        targets = self._resolve_targets(names)

        for fullname, rp in targets.items():
            if rp.state in ("registered", "stopped", "killed"):
                self._start_one(rp)
            else:
                self._log.debug(f"Process '{fullname}' is already running; skipping.")

        if block:
            self._block_forever()

    # ------------------------------------------------------------------
    # Kill & Stop
    # ------------------------------------------------------------------

    def kill(self, *names: Str, code: int = 0):
        """
        Kill (terminate and deregister) the given processes.

        - Only processes that are currently running can be killed.
        - The underlying runner loop exits via an internal stop_event.
        - The process is removed from its thread executor via thread.rm().
        - On restart via bg.start(...), the process will be appended at
          the end of that executor's order.
        """
        if not self._initialized:
            raise RuntimeError("Background has not been started yet (call .start() first).")

        targets = self._resolve_targets(names)

        for fullname, rp in targets.items():
            if rp.state != "running":
                raise RuntimeError(
                    f"Cannot kill process '{fullname}': it is not running."
                )

        for fullname, rp in targets.items():
            self._log.info(f"Killing process '{fullname}' with code {code}...")
            rp.last_exit_code = code
            if rp._stop_event is not None:
                rp._stop_event.set()
            # Remove from executor; if still running, cancel() best-effort
            rp.executor.rm(fullname)
            rp.state = "killed"
            rp._stop_event = None

    def stop(self, *names: Str):
        """
        Stop (gracefully terminate) the given processes without removing them
        from their thread.

        - Only processes that are currently running can be stopped.
        - The process exits, but its name entry remains in the thread's dict,
          preserving its position.
        - Restarting the process via bg.start(...) keeps its original order.
        """
        if not self._initialized:
            raise RuntimeError("Background has not been started yet (call .start() first).")

        targets = self._resolve_targets(names)

        for fullname, rp in targets.items():
            if rp.state != "running":
                raise RuntimeError(
                    f"Cannot stop process '{fullname}': it is not running."
                )

        for fullname, rp in targets.items():
            self._log.info(f"Stopping process '{fullname}'...")
            if rp._stop_event is not None:
                rp._stop_event.set()
            rp.state = "stopped"
            # We intentionally do NOT remove it from rp.executor._futures
            # so its position stays the same.
            rp._stop_event = None

    # ------------------------------------------------------------------
    # Block main thread
    # ------------------------------------------------------------------

    def _block_forever(self):
        """
        Keep the main thread alive. Does not do a graceful global shutdown.
        """
        self._log.info("Background is now running. Press Ctrl+C to exit.")
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            self._log.info("KeyboardInterrupt received. Exiting main thread.")


