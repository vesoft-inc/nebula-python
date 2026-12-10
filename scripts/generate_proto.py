import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from add_apache_headers import HeaderConfig, build_header, run

project_dir = Path(__file__).resolve().parents[1]
proto_dir = project_dir / "proto"
target_dir = project_dir / "src/nebulagraph_python/proto"


def load_protoc_compiler():
    """Load grpcio-tools, preferring the project's virtual environment."""
    try:
        import grpc_tools
        from grpc_tools import _protoc_compiler

        return grpc_tools, _protoc_compiler
    except ImportError as exc:
        # Allow `python3 scripts/generate_proto.py` to work when the dependency
        # is installed in the project environment rather than the system Python.
        venv_python = (
            project_dir
            / ".venv"
            / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
        )
        if (
            os.environ.get("NEBULA_PROTO_IN_PROJECT_VENV") != "1"
            and venv_python.exists()
        ):
            environment = os.environ.copy()
            environment["NEBULA_PROTO_IN_PROJECT_VENV"] = "1"
            os.execve(
                str(venv_python),
                [str(venv_python), str(Path(__file__).resolve()), *sys.argv[1:]],
                environment,
            )
        raise RuntimeError(
            "grpcio-tools is not installed in the project environment. "
            "Run 'pdm sync --dev' before generating protobuf files."
        ) from exc


def generate_proto_files():
    grpc_tools, protoc_compiler = load_protoc_compiler()
    bundled_proto_dir = Path(grpc_tools.__file__).parent / "_proto"

    # Get the directory containing the .proto files

    # Proto files to generate
    proto_files = [
        "nebula_common.proto",
        "vector.proto",
        "graph.proto",
    ]  # Order matters! Dependencies first

    for proto_file in proto_files:
        proto_path = proto_dir / proto_file
        if not proto_path.exists():
            print(f"Error: Proto file not found: {proto_path}")
            continue

        print(f"Generating Python files for {proto_file}...")

        # Command to generate Python code from proto file
        cmd = [
            "protoc",
            f"--proto_path={proto_dir}",
            f"--proto_path={bundled_proto_dir}",
            f"--python_out={target_dir}",
            f"--grpc_python_out={target_dir}",
            f"--pyi_out={target_dir}",
            "--experimental_allow_proto3_optional",  # Add this flag
            str(proto_path),
        ]

        try:
            # Run the protoc compiler
            return_code = protoc_compiler.run_main(
                [argument.encode() for argument in cmd]
            )
            if return_code != 0:
                raise RuntimeError(
                    f"protoc failed for {proto_file} with exit code {return_code}"
                )
            print(f"Successfully generated files for {proto_file}")

            # Fix imports in generated files
            file_name_base = proto_file.replace(".proto", "")
            for generated_file in [
                target_dir / f"{file_name_base}_pb2.py",
                target_dir / f"{file_name_base}_pb2_grpc.py",
                target_dir / f"{file_name_base}_pb2.pyi",
            ]:
                if generated_file.exists():
                    content = generated_file.read_text()
                    # Handle both the new nebula_common and backward compatibility
                    content = (
                        content.replace(
                            "import nebula_common_pb2",
                            "from . import nebula_common_pb2",
                        )
                        .replace(
                            "import common_pb2",
                            "from . import nebula_common_pb2 as common_pb2",
                        )
                        .replace(
                            "import vector_pb2",
                            "from . import vector_pb2",
                        )
                        .replace(
                            "import graph_pb2",
                            "from . import graph_pb2",
                        )
                    )

                    generated_file.write_text(content)

        except RuntimeError:
            print(f"Error generating files for {proto_file}:")
            raise

    header_config = HeaderConfig(
        root=target_dir,
        extensions=(".py", ".pyi"),
        header_lines=build_header(
            organization="vesoft-inc",
            year=datetime.now(tz=timezone.utc).year,
        ),
    )
    run(header_config, dry_run=False)


if __name__ == "__main__":
    try:
        generate_proto_files()
    except Exception as e:
        print(f"Error: {e!s}")
        sys.exit(1)
