"""Phase 1.7 -- the frozen model policy.

The feasibility probe runs one proprietary and one open-weight model "to
separate architecture from vendor". That separation holds only if the two runs
differ in the model and nothing else, so everything the architecture controls
is shared and fingerprinted, and only the model and its decoding settings are
per-policy:

- **Prompt.** `prompt_fingerprint()` hashes what `generation.build_prompt`
  emits around the evidence packet -- instructions, vocabulary, claim and
  repair registries, answer format, and the retry wording. A canonical stand-in
  bundle supplies the packet, so the hash covers the fixed text only.
- **Output schema.** `schema_fingerprint()` hashes the registries
  `parse_hypothesis` enforces. Both models are judged by that one parser with
  the same retry budget; neither gets vendor-specific constrained decoding,
  because then a difference in the results could be the vendor's decoder
  rather than the model.
- **Decoding and identity.** Pinned per policy file in `policies/`.

A policy file records the prompt and schema fingerprints it was frozen with.
`tests/test_model_policy.py` fails when the code no longer produces them, so a
change to any of it is a decision someone re-freezes, not drift. Run
`python -m backend.model_policy` to print the current fingerprints.
"""
import glob
import hashlib
import json
import os
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional

from backend.generation import MAX_ATTEMPTS, MAX_RESPONSE_CHARS, build_prompt
from backend.hypothesis import (
    CLAIM_TYPES, LABELS, RECOMMENDATIONS, REPAIR_TYPES, RESIDUAL_PREFIX,
)

POLICY_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                          "policies")
FINGERPRINT_CHARS = 12

# The decoding settings each provider's client sends, and nothing else.
# Current Claude models reject temperature/top_p/top_k, so a Claude policy
# cannot pin sampling: its runs must be repeated rather than assumed identical.
DECODING_KEYS: Dict[str, tuple] = {
    "anthropic": ("max_tokens", "effort"),
    "ollama": ("temperature", "seed", "num_ctx", "num_predict"),
}
EFFORT_LEVELS = ("low", "medium", "high", "xhigh", "max")
CANONICAL_REASON = "<deterministic reason>"
CANONICAL_COMPLAINT = "<parser complaint>"


class PolicyError(ValueError):
    """A policy file that cannot be used as written."""


def _digest(value: Any) -> str:
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# ── the shared halves ────────────────────────────────────────────────────────

class _CanonicalBundle:
    """Stands in for an evidence bundle so only the prompt's fixed text is hashed."""

    def to_packet(self) -> Dict[str, Any]:
        return {"canonical": True}

    def all_items(self) -> List[Any]:
        return []

    def channel_of(self, _item_id: str) -> Optional[str]:
        return None


def prompt_fingerprint() -> str:
    bundle = _CanonicalBundle()
    return _digest([build_prompt(bundle, CANONICAL_REASON),
                    build_prompt(bundle, CANONICAL_REASON, CANONICAL_COMPLAINT)])


def schema_fingerprint() -> str:
    return _digest({
        "labels": list(LABELS), "residual_prefix": RESIDUAL_PREFIX,
        "claim_types": {k: list(v) for k, v in CLAIM_TYPES.items()},
        "repair_types": {k: list(v) for k, v in REPAIR_TYPES.items()},
        "recommendations": list(RECOMMENDATIONS),
        "max_response_chars": MAX_RESPONSE_CHARS,
    })


# ── one policy ───────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class ModelPolicy:
    name: str
    provider: str
    model: str
    decoding: Dict[str, Any]
    max_attempts: int
    prompt_fingerprint: str
    schema_fingerprint: str
    model_digest: Optional[str] = None
    notes: str = field(default="", compare=False)

    def fingerprint(self) -> str:
        record = asdict(self)
        record.pop("notes")
        return _digest(record)

    def version_tag(self) -> str:
        """What audit records name as nu["model"]: the model plus the policy."""
        return "%s@%s" % (self.model, self.fingerprint()[:FINGERPRINT_CHARS])


def _check_decoding(provider: str, decoding: Any) -> Dict[str, Any]:
    if not isinstance(decoding, dict):
        raise PolicyError("decoding must be an object")
    keys = DECODING_KEYS[provider]
    if set(decoding) != set(keys):
        raise PolicyError("a %s policy pins exactly %s" % (provider, ", ".join(keys)))
    if provider == "anthropic" and decoding["effort"] not in EFFORT_LEVELS:
        raise PolicyError("effort must be one of %s" % ", ".join(EFFORT_LEVELS))
    return dict(decoding)


def parse_policy(raw: Dict[str, Any]) -> ModelPolicy:
    required = ("name", "provider", "model", "decoding", "max_attempts",
                "prompt_fingerprint", "schema_fingerprint")
    missing = [k for k in required if k not in raw]
    if missing:
        raise PolicyError("policy is missing %s" % ", ".join(missing))
    if raw["provider"] not in DECODING_KEYS:
        raise PolicyError("unknown provider %r" % (raw["provider"],))
    if not isinstance(raw["max_attempts"], int) or raw["max_attempts"] < 1:
        raise PolicyError("max_attempts must be a positive integer")
    unknown = set(raw) - set(required) - {"model_digest", "notes"}
    if unknown:
        raise PolicyError("unknown policy fields %s" % ", ".join(sorted(unknown)))
    return ModelPolicy(
        name=str(raw["name"]), provider=raw["provider"], model=str(raw["model"]),
        decoding=_check_decoding(raw["provider"], raw["decoding"]),
        max_attempts=raw["max_attempts"],
        prompt_fingerprint=str(raw["prompt_fingerprint"]),
        schema_fingerprint=str(raw["schema_fingerprint"]),
        model_digest=raw.get("model_digest"), notes=str(raw.get("notes", "")))


def load_policy(path: str) -> ModelPolicy:
    try:
        with open(path, encoding="utf-8") as handle:
            raw = json.load(handle)
    except (OSError, ValueError) as exc:
        raise PolicyError("cannot read policy %s: %s" % (path, exc))
    if not isinstance(raw, dict):
        raise PolicyError("policy %s must be a JSON object" % path)
    return parse_policy(raw)


def policy_paths() -> List[str]:
    return sorted(glob.glob(os.path.join(POLICY_DIR, "*.json")))


if __name__ == "__main__":
    print(json.dumps({"prompt_fingerprint": prompt_fingerprint(),
                      "schema_fingerprint": schema_fingerprint(),
                      "max_attempts": MAX_ATTEMPTS}, indent=2))
