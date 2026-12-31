"""Run a local workflow with synthetic data; no network or API key needed."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from workflow_engine import Queue

def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        q = Queue(root / "demo.sqlite", cap=25, stages=("prepare", "process", "verify"))
        try:
            q.add("demo")
            while (job := q.claim()) is not None:
                stage = q.stages[job["step"]]
                if not q.reserve(job, 5):
                    break
                path = root / (stage + ".json")
                path.write_text(json.dumps({"stage": stage, "example": True}), encoding="utf-8")
                q.complete(job, path.name)
            print(json.dumps(q.status(), indent=2))
        finally:
            q.close()

if __name__ == "__main__":
    main()
