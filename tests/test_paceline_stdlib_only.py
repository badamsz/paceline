"""paceline is meant to drop into any project: it imports only the standard
library and itself, never a third-party package."""
import ast
import sys
from importlib import resources


def test_imports_only_the_standard_library():
    root = resources.files("paceline")
    files = [f for f in root.iterdir() if f.name.endswith(".py")]
    assert files, "found no paceline modules"
    for f in files:
        for node in ast.walk(ast.parse(f.read_text())):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and not node.level:
                names = [node.module]
            else:
                continue
            for name in names:
                top = name.split(".")[0]
                assert top == "paceline" or top in sys.stdlib_module_names, f"{f.name} imports {name}"
