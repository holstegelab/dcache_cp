"""Project metadata is in pyproject.toml; this only records the git commit in built packages."""

import sys
from pathlib import Path

from setuptools import setup
from setuptools.command.build_py import build_py

ROOT = Path(__file__).resolve().parent


def current_commit():
    sys.path.insert(0, str(ROOT / "src"))
    try:
        from dcache_cp.version import source_commit
        return source_commit()
    finally:
        sys.path.pop(0)


class BuildPy(build_py):
    def run(self):
        super().run()
        if getattr(self, "editable_mode", False):
            return  # runs from the checkout, which knows its own commit
        target = Path(self.build_lib) / "dcache_cp" / "_build_commit.py"
        target.unlink(missing_ok=True)  # build/ may be reused between builds
        commit = current_commit()
        if commit:
            target.write_text(f"COMMIT = {commit!r}\n", encoding="utf-8")


setup(cmdclass={"build_py": BuildPy})
