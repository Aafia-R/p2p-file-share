
# tools/make_test_file.py

import random
from pathlib import Path

from common.settings import FILE_NAME, FILE_SIZE


def make_test_file(output_dir="data"):
    """Generate a deterministic test file of the configured size."""

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    file_path = output_path / FILE_NAME

    # Fixed seed makes generation repeatable within the same Python version.
    rng = random.Random(42)

    remaining = FILE_SIZE
    block_size = 1024 * 1024  # Generate 1 MiB at a time.

    with file_path.open("wb") as file:
        while remaining > 0:
            current_size = min(block_size, remaining)

            block = rng.randbytes(current_size)
            file.write(block)

            remaining -= current_size

    print(f"Test file created: {file_path}")
    print(f"File size: {file_path.stat().st_size:,} bytes")

    return file_path


if __name__ == "__main__":
    make_test_file()
