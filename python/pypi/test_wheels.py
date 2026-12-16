"""Functional + ground-truth accuracy test for the ngt wheels (any platform).

Usage: install the wheel (and numpy) first, then
    python python/pypi/test_wheels.py
Exits non-zero on failure. Prints recall@10 for information.

Checks: create / batch_insert / save / reopen, distance consistency of
every search result against brute-force L2 (numpy), recall@10,
get_object consistency, incremental insert + build_index, remove + save,
reopen after save.
"""
import os
import sys
import tempfile

import numpy as np

# The merged wheel must also work through the portable fallback, even when
# the runner would normally select an optimized module. CI only sets this
# for variants whose instruction sets the runner supports.
# Do not import the facade and THEN another extension: pybind11 registers
# the same types globally, so loading two variants in one process fails.
variant = os.environ.get("NGT_TEST_VARIANT")


class _OnlyRequestedVariant:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith("ngtpy._ngtpy") and fullname != "ngtpy._ngtpy_" + variant:
            raise ModuleNotFoundError(f"{fullname} is disabled for the {variant} test")
        return None


if variant:
    if variant not in ("base", "avx2", "avx512"):
        raise ValueError(f"unknown test variant: {variant}")
    finder = _OnlyRequestedVariant()
    sys.meta_path.insert(0, finder)
try:
    import ngtpy
finally:
    if variant:
        sys.meta_path.remove(finder)
if variant:
    assert ngtpy._impl.__name__ == "ngtpy._ngtpy_" + variant
print("Testing", getattr(ngtpy, "_impl", ngtpy).__name__)

rng = np.random.default_rng(42)
dim = 16
n = 200
nq = 20
objects = rng.random((n, dim)).astype("float32")
queries = rng.random((nq, dim)).astype("float32")

with tempfile.TemporaryDirectory() as tmp:
    path = os.path.join(tmp, "idx")
    ngtpy.create(path=path, dimension=dim, distance_type="L2")
    index = ngtpy.Index(path)
    index.batch_insert(objects)
    index.save()
    index.close()

    # reopen
    index = ngtpy.Index(path)
    assert index.get_num_of_objects() == n

    # distance consistency + recall against brute force
    recall_sum = 0.0
    for q in queries:
        result = index.search(q, size=10)
        assert len(result) == 10, f"expected 10 results, got {len(result)}"
        ids = np.array([r[0] for r in result])
        dists = np.array([r[1] for r in result])
        # brute force L2
        true_dist = np.sqrt(((objects - q) ** 2).sum(axis=1))
        # each returned distance must match the true distance of that id
        for oid, d in zip(ids, dists):
            assert abs(true_dist[oid] - d) < 1e-3, (
                f"distance mismatch id={oid}: returned={d}, true={true_dist[oid]}"
            )
        # recall@10
        true_top10 = set(np.argsort(true_dist)[:10].tolist())
        got = set(ids.tolist())
        recall_sum += len(true_top10 & got) / 10.0
    print(f"recall@10 = {recall_sum / nq:.2f}")

    # get_object consistency (zero-based: id 7 == objects[7])
    obj = index.get_object(7)
    assert np.allclose(np.array(obj, dtype="float32"), objects[7], atol=1e-6)

    # insert + build_index incremental path
    extra = rng.random((5, dim)).astype("float32")
    for v in extra:
        index.insert(v)
    index.build_index()
    r = index.search(queries[0], size=10)
    assert len(r) == 10
    print("incremental insert + build_index OK")

    # remove path
    index.remove(0)
    index.save()
    print("remove/save OK")
    index.close()

    # reopen saved index
    index = ngtpy.Index(path)
    r = index.search(queries[0], size=10)
    assert len(r) == 10
    print("reopen after save OK")

print("ALL TESTS PASSED")
