
# tools/make_manifest.py

import hashlib
import json
from pathlib import Path

from common.settings import (
    FILE_NAME,
    FILE_SIZE,
    CHUNK_SIZE,
    NUM_CHUNKS,
    HASH_ALGO,
)


def make_manifest(input_dir="data"):
    """Generate a manifest containing hashes for every file chunk."""

    input_path = Path(input_dir)
    file_path = input_path / FILE_NAME
    manifest_path = input_path / "manifest.json"

    if not file_path.exists():
        raise FileNotFoundError(f"Test file not found: {file_path}")

    if file_path.stat().st_size != FILE_SIZE:
        raise ValueError(
            f"Expected {FILE_SIZE} bytes, "
            f"but found {file_path.stat().st_size} bytes."
        )

    chunks = []
    file_hasher = hashlib.new(HASH_ALGO)

    with file_path.open("rb") as file:
        for index in range(NUM_CHUNKS):
            chunk_data = file.read(CHUNK_SIZE)

            if len(chunk_data) != CHUNK_SIZE:
                raise ValueError(f"Chunk {index} has an unexpected size.")

            chunk_hasher = hashlib.new(HASH_ALGO)
            chunk_hasher.update(chunk_data)

            file_hasher.update(chunk_data)

            chunks.append({
                "index": index,
                "size": len(chunk_data),
                "hash": chunk_hasher.hexdigest(),
            })

    manifest = {
        "file_name": FILE_NAME,
        "file_size": FILE_SIZE,
        "chunk_size": CHUNK_SIZE,
        "num_chunks": NUM_CHUNKS,
        "hash_algorithm": HASH_ALGO,
        "file_hash": file_hasher.hexdigest(),
        "chunks": chunks,
    }

    with manifest_path.open("w", encoding="utf-8") as file:
        json.dump(manifest, file, indent=4)

    print(f"Manifest created: {manifest_path}")
    print(f"Total chunks: {len(chunks)}")
    print(f"File hash: {manifest['file_hash']}")

    return manifest


if __name__ == "__main__":
    make_manifest()
