"""The held-out probe set: Spider's test split, sealed before the prompt is final.

The development cases (Spider dev and train, and the university bank) were read
after every run and shaped three prompt amendments, so a score on them measures
the tuning as much as the method. These cases come from 40 databases no
development case uses. They are generated once, fingerprinted, and not opened
until the prompt is frozen.

`backend.probe` knows nothing about this set. Running it goes through here, and
is always the whole set: there is no option for a family or a first few cases,
because a partial look is how a held-out set stops being one. A policy gets one
prompt and one version of the code; repeat runs of that same pair are allowed.

Usage:
    python external/spider/gen_residual.py --split test --source spider --sample 30
    python -m backend.held_out seal
    python -m backend.held_out check
    python -m backend.held_out run --policy policies/llama3.1-8b.json
"""
import argparse
import glob
import hashlib
import json
import os
import time
from collections import Counter
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from backend.model_clients import model_for
from backend.model_policy import ModelPolicy, load_policy
from backend.probe import (
    DERIVED, RUN_DIR, ProbeCase, ProbeError, _git_state, load_cases, run_probe,
)

DIGEST_KEYS = ("corpus_sha256", "sample_sha256", "case_ids_sha256")


@dataclass(frozen=True)
class HeldOutPaths:
    corpus: str = os.path.join(DERIVED, "residual_probe_test.json")
    sample: str = os.path.join(DERIVED, "residual_sample_test.json")
    manifest: str = os.path.join(DERIVED, "held_out_manifest.json")   # tracked in git
    runs: str = os.path.join(RUN_DIR, "held_out")


def _file_sha256(path: str) -> str:
    with open(path, "rb") as handle:
        return hashlib.sha256(handle.read()).hexdigest()


def _describe(paths: HeldOutPaths) -> Tuple[Dict[str, Any], List[ProbeCase], str]:
    """Counts and digests only: the manifest is public, the cases are not."""
    cases, corpus_digest = load_cases(paths.corpus, paths.sample)
    ids = "\n".join(sorted(c.case_id for c in cases))
    return {
        "cases": len(cases),
        "families": dict(sorted(Counter(c.family for c in cases).items())),
        "databases": len({c.db_id for c in cases}),
        "corpus_sha256": corpus_digest,
        "sample_sha256": _file_sha256(paths.sample),
        # The corpus file holds local paths; this digest is the same on any machine.
        "case_ids_sha256": hashlib.sha256(ids.encode("utf-8")).hexdigest(),
    }, cases, corpus_digest


def seal(paths: HeldOutPaths = HeldOutPaths()) -> Dict[str, Any]:
    """Fingerprint the generated set. Done once."""
    if os.path.exists(paths.manifest):
        raise ProbeError("the held-out set is already sealed (%s)" % paths.manifest)
    described, _, _ = _describe(paths)
    manifest = {**described, "sealed": time.strftime("%Y-%m-%d")}
    with open(paths.manifest, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2)
        handle.write("\n")
    return manifest


def load_sealed(paths: HeldOutPaths = HeldOutPaths()) -> Tuple[List[ProbeCase], str]:
    """The held-out cases, only if they are exactly the ones that were sealed."""
    if not os.path.exists(paths.manifest):
        raise ProbeError("the held-out set is not sealed; there is no %s" % paths.manifest)
    with open(paths.manifest, encoding="utf-8") as handle:
        manifest = json.load(handle)
    described, cases, digest = _describe(paths)
    changed = [key for key in DIGEST_KEYS if manifest.get(key) != described[key]]
    if changed:
        raise ProbeError("the held-out set does not match its seal: %s" % ", ".join(changed))
    return cases, digest


def _past_headers(runs: str) -> List[Dict[str, Any]]:
    headers = []
    for path in sorted(glob.glob(os.path.join(runs, "*.jsonl"))):
        with open(path, encoding="utf-8") as handle:
            headers.append(json.loads(handle.readline()))
    return headers


def check_run_allowed(policy: ModelPolicy, git: Dict[str, Any], runs: str) -> None:
    """Refuse a run that would turn the held-out set into another tuning set."""
    if not git.get("commit"):
        raise ProbeError("a held-out run must record the commit it ran on")
    if git.get("dirty"):
        raise ProbeError("a held-out run needs committed code; there are uncommitted changes")
    for past in _past_headers(runs):
        if past["policy"] != policy.name:
            continue
        same = (past["policy_fingerprint"] == policy.fingerprint()
                and past["git"]["commit"] == git["commit"])
        if not same:
            raise ProbeError("%s was already run on the held-out set with a different "
                             "prompt, model or commit (%s)"
                             % (policy.name, past["git"]["commit"]))


def run(policy: ModelPolicy, run_index: int = 1,
        paths: HeldOutPaths = HeldOutPaths()) -> str:
    """Every held-out case under one frozen policy."""
    check_run_allowed(policy, _git_state(), paths.runs)
    cases, digest = load_sealed(paths)
    model = model_for(policy)
    if hasattr(model, "verify_digest"):
        model.verify_digest()
    out = os.path.join(paths.runs, "%s_run%d.jsonl" % (policy.name, run_index))
    return run_probe(cases, policy, model, out, run_index=run_index, corpus_sha256=digest)


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m backend.held_out")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("seal", help="fingerprint the generated set, once")
    sub.add_parser("check", help="confirm the set still matches its seal")
    final = sub.add_parser("run", help="run the whole set under one frozen policy")
    final.add_argument("--policy", required=True)
    final.add_argument("--run-index", type=int, default=1)
    args = parser.parse_args(argv)
    if args.command == "seal":
        print(json.dumps(seal(), indent=2))
    elif args.command == "check":
        print("%d cases match the seal" % len(load_sealed()[0]))
    else:
        run(load_policy(args.policy), args.run_index)


if __name__ == "__main__":
    main()
