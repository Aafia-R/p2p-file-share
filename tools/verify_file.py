
# tools/verify_file.py

import hashlib
import json
import sys
from pathlib import Path

from common.settings import CHUNK_SIZE, HASH_ALGO


def verify_file(file_path, manifest_path="data/manifest.json"):
    """Verify a file against the hashes stored in its manifest."""

    file_path = Path(file_path)
    manifest_path = Path(manifest_path)

    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    if not manifest_path.exists():
        raise FileNotFoundError(f"Manifest not found: {manifest_path}")

    with manifest_path.open("r", encoding="utf-8") as file:
        manifest = json.load(file)

    expected_size = manifest["file_size"]
    expected_chunks = manifest["chunks"]
    expected_file_hash = manifest["file_hash"]

    if file_path.stat().st_size != expected_size:
        print("Verification failed: File size does not match.")
        return False

    file_hasher = hashlib.new(HASH_ALGO)
    corrupted_chunks = []

    with file_path.open("rb") as file:
        for chunk_info in expected_chunks:
            chunk_data = file.read(CHUNK_SIZE)

            chunk_hasher = hashlib.new(HASH_ALGO)
            chunk_hasher.update(chunk_data)

            file_hasher.update(chunk_data)

            actual_hash = chunk_hasher.hexdigest()
            expected_hash = chunk_info["hash"]

            if actual_hash != expected_hash:
                corrupted_chunks.append(chunk_info["index"])

    if corrupted_chunks:
        print(f"Verification failed: Corrupted chunks: {corrupted_chunks}")
        return False

    actual_file_hash = file_hasher.hexdigest()

    if actual_file_hash != expected_file_hash:
        print("Verification failed: Overall file hash does not match.")
        return False

    print("Verification successful!")
    print("All chunks are valid.")
    print("Overall file hash matches.")

    return True


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python -m tools.verify_file <file> [manifest.json]")
        sys.exit(2)

    manifest_arg = sys.argv[2] if len(sys.argv) > 2 else "data/manifest.json"

    # Exit code 1 must mean "the file is corrupted", so problems that stop the
    # check from running at all (missing file, broken manifest) exit with 2.
    try:
        ok = verify_file(sys.argv[1], manifest_arg)
    except FileNotFoundError as error:
        print(f"Error: {error}")
        sys.exit(2)
    except json.JSONDecodeError as error:
        print(f"Error: manifest is not valid JSON: {error}")
        sys.exit(2)
    except (KeyError, TypeError, ValueError) as error:
        print(f"Error: manifest is missing or has an invalid field: {error!r}")
        sys.exit(2)
    except OSError as error:
        print(f"Error: could not read a file: {error}")
        sys.exit(2)

    sys.exit(0 if ok else 1)
