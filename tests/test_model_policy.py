"""Phase 1.7: the frozen model policy.

The probe compares one proprietary and one open-weight model to separate the
architecture from the vendor. That comparison means something only if both
models see the same prompt and are judged by the same parser, and if nothing
about either policy changes between runs without someone deciding it should.
These tests are the freeze: a change to prompt wording, the vocabulary, a
registry, decoding settings or model identity fails here until the policy file
is re-frozen on purpose.
"""
import dataclasses
import json
import os
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.generation import GenerationError                         # noqa: E402
from backend.model_clients import AnthropicModel, ModelRefusal, OllamaModel  # noqa: E402
from backend.model_policy import (                                       # noqa: E402
    POLICY_DIR, PolicyError, load_policy, policy_paths,
    prompt_fingerprint, schema_fingerprint,
)

ANSWER = '{"recommendation": "abstain"}'


def _policies():
    return [load_policy(p) for p in policy_paths()]


def _by_provider(provider):
    return next(p for p in _policies() if p.provider == provider)


# ── the freeze ───────────────────────────────────────────────────────────────

def test_there_is_one_proprietary_and_one_open_weight_policy():
    assert sorted(p.provider for p in _policies()) == ["anthropic", "ollama"]


@pytest.mark.parametrize("path", policy_paths(), ids=os.path.basename)
def test_the_frozen_prompt_and_schema_match_the_code(path):
    policy = load_policy(path)
    assert policy.prompt_fingerprint == prompt_fingerprint(), (
        "the prompt changed since %s was frozen; re-freeze it deliberately" % path)
    assert policy.schema_fingerprint == schema_fingerprint(), (
        "the vocabulary or a registry changed since %s was frozen" % path)


def test_both_models_get_the_same_prompt_schema_and_retry_budget():
    a, o = _by_provider("anthropic"), _by_provider("ollama")
    assert a.prompt_fingerprint == o.prompt_fingerprint
    assert a.schema_fingerprint == o.schema_fingerprint
    assert a.max_attempts == o.max_attempts


def test_the_policy_fingerprint_is_stable_and_moves_with_any_setting():
    policy = _by_provider("ollama")
    assert policy.fingerprint() == _by_provider("ollama").fingerprint()
    changed = dataclasses.replace(policy, decoding={**policy.decoding, "seed": 7})
    assert policy.fingerprint() != changed.fingerprint()


def test_the_version_tag_names_model_and_fingerprint():
    policy = _by_provider("anthropic")
    assert policy.version_tag().startswith(policy.model + "@")


def test_a_malformed_policy_is_refused(tmp_path):
    good = json.loads(open(policy_paths()[0]).read())
    for broken in ({**good, "provider": "acme"},
                   {k: v for k, v in good.items() if k != "model"},
                   {**good, "max_attempts": 0}):
        path = tmp_path / "p.json"
        path.write_text(json.dumps(broken))
        with pytest.raises(PolicyError):
            load_policy(str(path))


def test_policies_live_in_the_repository():
    assert os.path.isdir(POLICY_DIR) and policy_paths()


# ── the Anthropic client ────────────────────────────────────────────────────

class _FakeMessages:
    def __init__(self, response):
        self.response, self.kwargs = response, None

    def create(self, **kwargs):
        self.kwargs = kwargs
        return self.response


def _anthropic(stop_reason="end_turn", model=None, text=ANSWER):
    policy = _by_provider("anthropic")
    response = SimpleNamespace(
        content=[SimpleNamespace(type="thinking", thinking=""),
                 SimpleNamespace(type="text", text=text)],
        stop_reason=stop_reason, stop_details=None, model=model or policy.model,
        usage=SimpleNamespace(input_tokens=10, output_tokens=5), _request_id="req_1")
    messages = _FakeMessages(response)
    return AnthropicModel(policy, client=SimpleNamespace(messages=messages)), messages, policy


def test_the_anthropic_client_sends_exactly_the_frozen_settings():
    model, messages, policy = _anthropic()
    assert model.complete("PROMPT") == ANSWER
    sent = messages.kwargs
    assert sent["model"] == policy.model
    assert sent["max_tokens"] == policy.decoding["max_tokens"]
    assert sent["thinking"] == {"type": "adaptive"}
    assert sent["output_config"] == {"effort": policy.decoding["effort"]}
    assert sent["messages"] == [{"role": "user", "content": "PROMPT"}]
    # a fallback would swap the model mid-probe; sampling knobs are not accepted
    assert not {"fallbacks", "betas", "temperature", "top_p", "top_k"} & set(sent)


def test_the_anthropic_client_keeps_a_usage_log():
    model, _, _ = _anthropic()
    model.complete("PROMPT")
    assert model.calls[0]["request_id"] == "req_1"
    assert model.calls[0]["output_tokens"] == 5


def test_a_refusal_is_its_own_outcome():
    model, _, _ = _anthropic(stop_reason="refusal")
    with pytest.raises(ModelRefusal):
        model.complete("PROMPT")


def test_a_substituted_model_is_caught():
    model, _, _ = _anthropic(model="claude-something-else")
    with pytest.raises(GenerationError):
        model.complete("PROMPT")


# ── the Ollama client ───────────────────────────────────────────────────────

def _ollama(**reply):
    policy = _by_provider("ollama")
    sent = {}

    def transport(path, payload):
        sent["path"], sent["payload"] = path, payload
        return {"model": policy.model, "response": ANSWER, "done": True,
                "prompt_eval_count": 100, "eval_count": 20, **reply}

    return OllamaModel(policy, transport=transport), sent, policy


def test_the_ollama_client_sends_exactly_the_frozen_settings():
    model, sent, policy = _ollama()
    assert model.complete("PROMPT") == ANSWER
    payload = sent["payload"]
    assert sent["path"] == "/api/generate"
    assert payload["model"] == policy.model and payload["prompt"] == "PROMPT"
    assert payload["stream"] is False and payload["format"] == "json"
    for key in ("temperature", "seed", "num_ctx", "num_predict"):
        assert payload["options"][key] == policy.decoding[key]


def test_a_truncated_prompt_is_an_error_not_a_shorter_question():
    policy = _by_provider("ollama")
    model, _, _ = _ollama(prompt_eval_count=policy.decoding["num_ctx"])
    with pytest.raises(GenerationError, match="context"):
        model.complete("PROMPT")


def test_the_ollama_client_checks_the_model_it_got():
    model, _, _ = _ollama(model="mistral:latest")
    with pytest.raises(GenerationError):
        model.complete("PROMPT")
