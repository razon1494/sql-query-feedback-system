"""Phase 1.7 -- the two model clients behind `generation.generate`.

Each client is a `complete(prompt) -> str` object, the only interface Stage 2
knows, and sends exactly what its frozen policy pins. Three things a client
refuses to let pass silently, because each would change which model or which
question the probe measured:

- **A different model answering.** The returned model id must equal the pinned
  one. For Claude this is also why server-side refusal fallbacks are off: a
  fallback would hand the request to another model mid-probe.
- **A refusal.** Raised as `ModelRefusal`, so the probe can count refusals as
  their own outcome instead of mistaking them for malformed answers.
- **A truncated prompt.** Ollama's context window is a setting, and a prompt
  that overfills it is cut without an error. The client raises instead, so the
  model is never scored on a question it was not shown in full.

Every call is logged with its token usage, which is the cost figure the draft
calls the architecture's main new operational expense.
"""
import json
import os
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, List, Optional

from backend.generation import GenerationError
from backend.model_policy import ModelPolicy, PolicyError

DEFAULT_OLLAMA_HOST = "http://127.0.0.1:11434"
OLLAMA_TIMEOUT_SECONDS = 600


class ModelRefusal(GenerationError):
    """The model declined the request on policy grounds."""


def _require(policy: ModelPolicy, provider: str) -> None:
    if policy.provider != provider:
        raise PolicyError("a %s client needs a %s policy, not %s"
                          % (provider, provider, policy.provider))


def _check_identity(policy: ModelPolicy, answered_by: Any) -> None:
    if answered_by != policy.model:
        raise GenerationError("policy pins %s but %s answered" % (policy.model, answered_by))


# ── Claude ──────────────────────────────────────────────────────────────────

class AnthropicModel:
    """The proprietary model, through the official Anthropic SDK."""

    def __init__(self, policy: ModelPolicy, client: Any = None):
        _require(policy, "anthropic")
        self.policy = policy
        self._client = client
        self.calls: List[Dict[str, Any]] = []

    def _sdk(self):
        if self._client is None:
            import anthropic   # needed only for live runs: pip install anthropic
            self._client = anthropic.Anthropic()
        return self._client

    def complete(self, prompt: str) -> str:
        decoding = self.policy.decoding
        response = self._sdk().messages.create(
            model=self.policy.model,
            max_tokens=decoding["max_tokens"],
            thinking={"type": "adaptive"},
            output_config={"effort": decoding["effort"]},
            messages=[{"role": "user", "content": prompt}],
        )
        usage = getattr(response, "usage", None)
        self.calls.append({
            "request_id": getattr(response, "_request_id", None),
            "model": getattr(response, "model", None),
            "stop_reason": response.stop_reason,
            "input_tokens": getattr(usage, "input_tokens", None),
            "output_tokens": getattr(usage, "output_tokens", None),
        })
        _check_identity(self.policy, getattr(response, "model", None))
        if response.stop_reason == "refusal":
            details = getattr(response, "stop_details", None)
            raise ModelRefusal("refused (category: %s)" % getattr(details, "category", None))
        return "".join(block.text for block in response.content
                       if getattr(block, "type", None) == "text")


# ── the open-weight model ───────────────────────────────────────────────────

Transport = Callable[[str, Optional[Dict[str, Any]]], Dict[str, Any]]


def _http_transport(host: str) -> Transport:
    def send(path: str, payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(host + path, data=data,
                                         headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=OLLAMA_TIMEOUT_SECONDS) as reply:
                return json.loads(reply.read().decode("utf-8"))
        except (urllib.error.URLError, OSError, ValueError) as exc:
            raise GenerationError("Ollama at %s failed: %s" % (host, exc))
    return send


class OllamaModel:
    """The open-weight model, served locally by Ollama."""

    def __init__(self, policy: ModelPolicy, host: Optional[str] = None,
                 transport: Optional[Transport] = None):
        _require(policy, "ollama")
        self.policy = policy
        self._send = transport or _http_transport(
            host or os.environ.get("OLLAMA_HOST", DEFAULT_OLLAMA_HOST))
        self.calls: List[Dict[str, Any]] = []

    def verify_digest(self) -> None:
        """Fail unless the local weights are the ones the policy was frozen with."""
        tags = self._send("/api/tags", None).get("models", [])
        found = next((m for m in tags if m.get("name") == self.policy.model), None)
        if found is None:
            raise GenerationError("%s is not pulled in Ollama" % self.policy.model)
        if self.policy.model_digest and found.get("digest") != self.policy.model_digest:
            raise GenerationError("%s has digest %s; the policy pins %s" % (
                self.policy.model, found.get("digest"), self.policy.model_digest))

    def complete(self, prompt: str) -> str:
        decoding = self.policy.decoding
        reply = self._send("/api/generate", {
            "model": self.policy.model, "prompt": prompt, "stream": False,
            "format": "json", "options": dict(decoding),
        })
        self.calls.append({"model": reply.get("model"),
                           "input_tokens": reply.get("prompt_eval_count"),
                           "output_tokens": reply.get("eval_count")})
        _check_identity(self.policy, reply.get("model"))
        room = decoding["num_ctx"] - decoding["num_predict"]
        if (reply.get("prompt_eval_count") or 0) > room:
            raise GenerationError(
                "the prompt used %s tokens of a %d-token context, leaving less than "
                "num_predict for the answer; it may have been truncated"
                % (reply.get("prompt_eval_count"), decoding["num_ctx"]))
        if not reply.get("done", False):
            raise GenerationError("Ollama returned an unfinished answer")
        return reply.get("response", "")


def model_for(policy: ModelPolicy, **kwargs):
    clients = {"anthropic": AnthropicModel, "ollama": OllamaModel}
    return clients[policy.provider](policy, **kwargs)
