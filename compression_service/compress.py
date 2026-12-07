import sys
from pathlib import Path

from PIL import Image, ImageOps


def compress(source: Path, destination: Path) -> None:
    """Demo compressor. The supplied compression function can replace this adapter."""
    with Image.open(source) as image:
        oriented = ImageOps.exif_transpose(image)
        oriented.convert("RGB").save(destination, format="JPEG", quality=75, optimize=True)


if __name__ == "__main__":
    try:
        compress(Path(sys.argv[1]), Path(sys.argv[2]))
    except (OSError, ValueError, Image.DecompressionBombError) as error:
        print(f"Compression failed: {type(error).__name__}", file=sys.stderr)
        sys.exit(1)
