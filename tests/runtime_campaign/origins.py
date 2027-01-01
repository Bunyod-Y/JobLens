"""Where imported project modules come from. A campaign may only run code of its own checkout.

Several folders of this repository are namespace packages (they have no ``__init__.py``). Python
merges such a package over every entry of ``sys.path``, so another checkout on the path can
deliver ``tests.silver.fixtures`` although ``data_platform`` is already loaded from the right
one. Looking at one module after the run is therefore not enough: every project module is
checked before its code runs, and all of them again at the end.
"""
from contextlib import contextmanager
from importlib.machinery import PathFinder
from pathlib import Path
import sys

GUARDED = ("data_platform", "tests", "tools")


class CheckoutMismatch(ImportError):
    code = "CHECKOUT_MISMATCH"


def _guarded(name):
    return name.split(".")[0] in GUARDED


def _inside(root, places):
    """True when there is at least one place and all of them, with links resolved, are in root."""
    places = [Path(place).resolve() for place in places if place]
    return bool(places) and all(place.is_relative_to(root) for place in places)


def loaded(root):
    """Loaded project modules as (names from this checkout, names from anywhere else)."""
    root, good, bad = Path(root).resolve(), [], []
    for name, module in sorted(sys.modules.items()):
        if not _guarded(name):
            continue
        spec = getattr(module, "__spec__", None)
        places = [getattr(module, "__file__", None), *(getattr(module, "__path__", None) or ()),
                  spec.origin if spec is not None and spec.has_location else None]
        (good if _inside(root, places) else bad).append(name)
    return good, bad


def require_checkout(root):
    """For a script that is started on its own: its modules may have been loaded before it
    from another checkout, and then its own path entry changes nothing."""
    foreign = loaded(root)[1]
    if foreign:
        raise CheckoutMismatch(f"not from the checkout of this script: {', '.join(foreign)}")


class _Finder:
    """Answers for project modules only, and never lets another finder answer for them."""

    def __init__(self, root):
        self.root, self.refused = root, []

    def find_spec(self, name, path=None, target=None):
        if not _guarded(name):
            return None
        spec = PathFinder.find_spec(name, path, target)
        if spec is None:
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        if not _inside(self.root, [spec.origin if spec.has_location else None,
                                   *(spec.submodule_search_locations or ())]):
            self.refused.append(name)
            raise CheckoutMismatch(f"{name} would come from another checkout", name=name)
        return spec


@contextmanager
def only(root):
    """Project modules can only be imported from ``root`` inside this block.

    Yields the finder. Fails before the block when a foreign module is already loaded, and
    after it when one was refused, even if the code inside swallowed that error.
    """
    root = Path(root).resolve()

    def check(refused=()):
        foreign = sorted({*refused, *loaded(root)[1]})
        if foreign:  # names only: a path can contain the name of a person
            raise CheckoutMismatch(f"not from the approved checkout: {', '.join(foreign)}")
    check()
    finder = _Finder(root)
    sys.meta_path.insert(0, finder)
    try:
        yield finder
    finally:
        sys.meta_path.remove(finder)
    check(finder.refused)
