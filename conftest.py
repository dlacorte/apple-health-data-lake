import sys
from pathlib import Path

# Make cli/ and lambdas/ importable in tests
sys.path.insert(0, str(Path(__file__).parent / "cli"))
sys.path.insert(0, str(Path(__file__).parent / "lambdas"))
