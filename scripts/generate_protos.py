"""Generate the modules of the protos in ``src/asyncnacos/protocol/_proto``, each beside its proto.

Run with ``uv run --isolated --no-project --with grpcio-tools==1.66.2 python scripts/generate_protos.py``.
The pinned grpcio-tools sets the oldest protobuf runtime the generated modules accept; it stays out of the
project's lock, since it needs a protobuf older than the one the project requires.
"""

import pathlib
import subprocess
import sys

SRC = pathlib.Path(__file__).resolve().parent.parent / "src"
PROTOS = SRC / "asyncnacos" / "protocol" / "_proto"


def main() -> None:
    protos = sorted(path.relative_to(SRC).as_posix() for path in PROTOS.glob("*.proto"))
    subprocess.run(
        [
            sys.executable,
            "-m",
            "grpc_tools.protoc",
            f"--proto_path={SRC}",
            f"--python_out={SRC}",
            f"--pyi_out={SRC}",
            *protos,
        ],
        check=True,
    )


if __name__ == "__main__":
    main()
