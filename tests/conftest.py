import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "origin"))
os.environ["DB_PATH"] = os.path.join(tempfile.mkdtemp(), "origin-test.db")
