"""Private JSON-lines process protocol. No web or model dependencies imported here."""

from contextlib import redirect_stdout
import importlib
import importlib.util
import json
import os
from pathlib import Path
import signal
import sys
import traceback


def main():
    output = sys.stdout

    def terminate(signum, frame):
        # Let the external detector release resources/export an interrupted run.
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)

    def send(message):
        output.write(json.dumps(message, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n")
        output.flush()

    detector = None
    try:
        # Model libraries often print during import/loading. Keep stdout for the protocol.
        with redirect_stdout(sys.stderr):
            # Expose just this package, not the agent environment's entire site-packages.
            # Otherwise a custom interpreter could accidentally load the agent's model dependencies.
            package_dir = Path(__file__).resolve().parent
            spec = importlib.util.spec_from_file_location("detector_agent", package_dir / "__init__.py",
                                                          submodule_search_locations=[str(package_dir)])
            package = importlib.util.module_from_spec(spec)
            sys.modules["detector_agent"] = package
            spec.loader.exec_module(package)
            sys.path.insert(0, os.getcwd())
            config = json.loads(sys.stdin.readline())
            module, name = config["factory"].split(":")
            detector = getattr(importlib.import_module(module), name)()
            # Context contains task identity only; the adapter owns all configuration.
            detector.prepare(config["context"], config["inputs"])
            send({"type": "ready"})
            for line in sys.stdin:
                command = json.loads(line)
                if command["type"] == "samples":
                    send({"type": "results", "results": detector.process(command["samples"])})
                elif command["type"] == "poll":
                    poll = getattr(detector, "poll", None)
                    send({"type": "results", "results": poll() if poll else []})
                elif command["type"] == "finish":
                    results = detector.finish(command["final_seq"])
                    send({"type": "finished", "results": results})
                    break
                else:
                    raise ValueError("unknown worker command")
    except Exception as exc:
        traceback.print_exc(file=sys.stderr)
        send({"type": "error", "error": f"{type(exc).__name__}: {exc}"[:1000]})
        return 1
    finally:
        if detector is not None:
            with redirect_stdout(sys.stderr):
                close = getattr(detector, "close", None)
                if close is not None:
                    close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
