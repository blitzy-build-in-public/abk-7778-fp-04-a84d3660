"""Backend test suite as a package.

The package marker exists so ``tests/unit/test_actions.py`` and
``tests/integration/test_actions.py`` can share one basename: pytest derives the
module name from the path inside the package, and without these markers both files
import as the top-level module ``test_actions`` and the second collection fails.
Each directory's marker keeps its modules in their own namespace.
"""
