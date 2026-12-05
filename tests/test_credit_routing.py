from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest

from pipeline.claude import _CIRCUITS
from pipeline.config import load_pipeline_config
from pipeline.credit_routing import PROFILES, CreditRoutingClient, normalized_usage
from pipeline.llm import GeminiResult, create_llm_client

SETTINGS = load_pipeline_config().llm['credit_routing']
REQUEST = {'system_instruction': 'test', 'prompt': 'test', 'response_schema': {
    'type': 'OBJECT', 'properties': {'approved': {'type': 'BOOLEAN'}}, 'required': ['approved']}}


class Fallback:
    model = 'gemini-test'
    calls = 0

    def generate_json(self, **kwargs):
        self.calls += 1
        return GeminiResult({'approved': True}, self.model, 1, {})

    def close(self):
        pass


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    _CIRCUITS.clear()
    monkeypatch.setenv('OPENAI_API_KEY', 'openai-test')
    monkeypatch.setenv('ANTHROPIC_API_KEY', 'anthropic-test')
    monkeypatch.setattr('pipeline.llm.load_dotenv', lambda: None)
    yield
    _CIRCUITS.clear()


def response(model, text='{"approved": false}'):
    common = {'model': model, 'usage': {'input_tokens': 100, 'output_tokens': 50}}
    if model.startswith('gpt'):
        return {**common, 'status': 'completed', 'output': [
            {'content': [{'type': 'output_text', 'text': text}]}]}
    return {**common, 'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}


@pytest.mark.parametrize(('role', 'profile'), [
    ('digest', 'luna'), ('grouping', 'luna'), ('filter', 'terra-medium'), ('evidence', 'terra'),
    ('draft', 'luna'), ('draft_repair', 'terra'), ('verification', 'sonnet'), ('coherence', 'sonnet')])
def test_roles_and_authoritative_negative(role, profile):
    seen = []

    def handler(request):
        body = json.loads(request.content)
        seen.append(body)
        provider, model, effort, _ = PROFILES[profile]
        assert body['model'] == model
        assert (body['reasoning']['effort'] if provider == 'openai' else body['output_config']['effort']) == effort
        return httpx.Response(200, json=response(model))

    with CreditRoutingClient(Fallback(), SETTINGS, transport=httpx.MockTransport(handler)) as route:
        result = route.for_role(role).generate_json(**REQUEST)
        assert result.payload == {'approved': False}
        assert len(seen) == 1
        assert route.fallback.calls == 0


@pytest.mark.parametrize('status', [401, 402, 429, 500])
def test_cross_provider_outage_then_gemini(status):
    seen = []

    def handler(request):
        model = json.loads(request.content)['model']
        seen.append(model)
        return httpx.Response(status, json={'error': 'failure'}, headers={'Retry-After': '60'})

    with CreditRoutingClient(Fallback(), SETTINGS, transport=httpx.MockTransport(handler)) as route:
        assert route.for_role('verification').generate_json(**REQUEST).model == 'gemini-test'
        assert seen == ['claude-sonnet-5-5', 'gpt-6.1-terra']
        route.for_role('verification').generate_json(**REQUEST)
        assert len(seen) == 2  # shared circuit prevents another attempt


def test_schema_and_domain_failures_accounted_before_escalation():
    seen = []

    def handler(request):
        model = json.loads(request.content)['model']
        seen.append(model)
        text = 'invalid json' if len(seen) == 1 else json.dumps({'approved': len(seen) > 2})
        return httpx.Response(200, json=response(model, text))

    def validator(payload):
        if not payload['approved']:
            raise ValueError('domain invalid')

    with CreditRoutingClient(Fallback(), SETTINGS, transport=httpx.MockTransport(handler)) as route:
        result = route.generate_validated_json(validator, **REQUEST)
        assert seen == ['gpt-6-luna', 'claude-haiku-5-5', 'gpt-6.1-terra']
        assert len(result.usage['routingAttempts']) == 2
        assert all(a['usage']['costUsd'] > 0 for a in result.usage['routingAttempts'])


def test_terminal_fallback_keeps_rejected_usage():
    class Broken(Fallback):
        def generate_json(self, **kwargs):
            raise RuntimeError('Gemini unavailable')

    def handler(request):
        return httpx.Response(200, json=response(json.loads(request.content)['model'], 'bad json'))

    with CreditRoutingClient(Broken(), SETTINGS, transport=httpx.MockTransport(handler)) as route:
        with pytest.raises(RuntimeError) as error:
            route.for_role('evidence').generate_json(**REQUEST)
        assert len(error.value.routing_attempts) == 2


def test_missing_keys_skip_to_gemini(monkeypatch):
    for key in ['OPENAI_API_KEY', 'CLAUDE_API_KEY', 'ANTHROPIC_API_KEY']:
        monkeypatch.delenv(key, raising=False)
    with CreditRoutingClient(Fallback(), SETTINGS, transport=httpx.MockTransport(
            lambda _: pytest.fail('No key, no request'))) as route:
        assert route.generate_json(**REQUEST).model == 'gemini-test'


def test_cache_writes_and_reasoning_accounting():
    usage = {'input_tokens': 1000, 'output_tokens': 100,
             'input_tokens_details': {'cached_tokens': 200, 'cache_write_tokens': 300,
                                     'cache_write_tokens_details': {'ttl_12h_tokens': 100}},
             'output_tokens_details': {'reasoning_tokens': 80}}
    result = normalized_usage({'usage': usage}, 'terra')
    assert result['costUsd'] == pytest.approx((500 + 10 + 250 + 250 + 500) / 1e6)
    assert result['candidatesTokenCount'] == 20
    assert result['thoughtsTokenCount'] == 80
    usage = {'input_tokens': 500, 'output_tokens': 100, 'cache_read_input_tokens': 200,
             'cache_creation_input_tokens': 300, 'cache_creation': {'ephemeral_1h_input_tokens': 100}}
    result = normalized_usage({'usage': usage}, 'sonnet')
    assert result['costUsd'] == pytest.approx((1000 + 20 + 500 + 400 + 1000) / 1e6)
    assert result['promptTokenCount'] == 1000


def test_factory_opt_in_disable_and_pinning(monkeypatch):
    monkeypatch.setattr('pipeline.config.load_pipeline_config',
                        lambda: SimpleNamespace(llm={'credit_routing': SETTINGS}))
    monkeypatch.setattr('pipeline.llm.create_gemini_client', lambda *a, **kw: Fallback())
    monkeypatch.setattr('pipeline.llm.GeminiClient', lambda **kw: ('pinned', kw['model']))
    monkeypatch.setenv('LLM_BACKEND', 'gemini')
    with create_llm_client('bulk') as client:
        assert isinstance(client, CreditRoutingClient)
    assert isinstance(create_llm_client('bulk', backend='gemini'), Fallback)
    assert create_llm_client('bulk', model='test') == ('pinned', 'test')
    monkeypatch.setenv('CREDIT_ROUTING_DISABLED', '1')
    assert isinstance(create_llm_client('bulk'), Fallback)


def test_provider_concurrency_shared_between_role_views():
    import threading
    import time
    from concurrent.futures import ThreadPoolExecutor

    active = peak = 0
    lock = threading.Lock()

    def handler(request):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(.01)
        with lock:
            active -= 1
        return httpx.Response(200, json=response(json.loads(request.content)['model']))

    settings = {**SETTINGS, 'max_in_flight_per_provider': 2}
    with CreditRoutingClient(Fallback(), settings, transport=httpx.MockTransport(handler)) as route:
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda i: route.for_role('digest' if i % 2 else 'filter').generate_json(
                **REQUEST), range(12)))
        assert peak == 2
        assert all(r.model.startswith('gpt') for r in results)


@pytest.mark.parametrize('framing', [False, True])
def test_rejected_draft_selects_repair_role(monkeypatch, framing):
    from pipeline.editorial import _request_editorial_story

    seen = []

    class Roles(Fallback):
        def for_role(self, role):
            seen.append(role)
            return self

    monkeypatch.setattr('pipeline.editorial._build_editorial_prompt', lambda *a, **kw: 'draft')
    monkeypatch.setattr('pipeline.editorial._editorial_response_schema', lambda **kw: {})
    client = Roles()
    event = SimpleNamespace(articles=[])
    _request_editorial_story(event, client=client, framing_eligible=framing)
    _request_editorial_story(event, client=client, framing_eligible=framing, feedback='Unsupported assertion')
    assert seen == ['framing' if framing else 'draft', 'draft_repair']
