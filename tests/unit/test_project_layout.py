from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
def test_key_directories_exist():
    for folder in ("ingestion", "streaming", "batch", "lakehouse", "orchestration", "monitoring"):
        assert (ROOT / folder).is_dir()
