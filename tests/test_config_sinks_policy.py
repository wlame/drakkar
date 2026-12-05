"""The failure policy, retry budget and dependencies declared on every sink instance.

The shared cases live in ``tests/fixtures/config_contract.json``; these tests
cover the rest: every sink type, the check order and the graph accessors.
"""

import pytest
from pydantic import ValidationError

from drakkar.config import (
    DrakkarConfig,
    ExecutorConfig,
    FileSinkConfig,
    HttpSinkConfig,
    KafkaSinkConfig,
    MongoSinkConfig,
    PostgresSinkConfig,
    RedisSinkConfig,
    SinkDefaults,
    SinksConfig,
    load_config,
)
from drakkar.config.sinks import DEFAULT_SINK_POLICY, DEFAULTED_POLICY_KEYS
from tests.conftest import kafka_connections
from tests.test_config_contract import FIXTURE


def _config(**sections) -> DrakkarConfig:
    """A loadable config: one enabled source, bundle fetching off, plus ``sections``."""
    sections.setdefault('sources', {'kafka': {'enabled': True}})
    sections['connections'] = {**kafka_connections(), **sections.get('connections', {})}
    ui = sections.setdefault('ui', {})
    ui.setdefault('release', {'enabled': False})
    return DrakkarConfig(**sections)


def _kafka_sinks(**instances: dict) -> dict:
    """``sinks`` with Kafka sink instances named by the keyword, each with a topic."""
    return {'kafka': {name: {'topic': 'out', **settings} for name, settings in instances.items()}}


def test_sink_reads_defaults_when_key_not_given():
    config = _config(
        sinks={
            'defaults': {
                'on_failure': 'skip',
                'max_retries': 5,
                'delivery_timeout': '10s',
                'breaker_failures': 3,
                'breaker_cooldown': '1m',
            },
            **_kafka_sinks(results={}),
        }
    )

    policy = config.sinks.policy_of('kafka', 'results')

    assert policy.on_failure == 'skip'
    assert policy.max_retries == 5
    assert policy.delivery_timeout == 10.0
    assert policy.breaker_failures == 3
    assert policy.breaker_cooldown == 60.0


def test_sink_key_given_as_default_value_wins_over_defaults():
    config = _config(sinks={'defaults': {'max_retries': 5}, **_kafka_sinks(results={'max_retries': 2})})

    assert config.sinks.policy_of('kafka', 'results').max_retries == 2


def _load_error(**sections) -> str:
    with pytest.raises(ValidationError) as excinfo:
        _config(**sections)
    return str(excinfo.value)


@pytest.mark.parametrize(
    'instance',
    [
        KafkaSinkConfig(topic='out'),
        PostgresSinkConfig(),
        MongoSinkConfig(database='drakkar'),
        HttpSinkConfig(url='https://api.example.com/results'),
        RedisSinkConfig(),
        FileSinkConfig(base_path='/data/out'),
    ],
    ids=lambda instance: type(instance).__name__,
)
def test_an_instance_of_every_type_gives_no_policy_key_by_default(instance):
    assert [getattr(instance, key) for key in DEFAULTED_POLICY_KEYS] == [None] * len(DEFAULTED_POLICY_KEYS)
    assert instance.depends_on == []


def test_policy_of_reads_the_declared_policy():
    config = _config(sinks=_kafka_sinks(results={'on_failure': 'skip', 'max_retries': 5}, audit={}))

    assert config.sinks.policy_of('kafka', 'results') == DEFAULT_SINK_POLICY.model_copy(
        update={'on_failure': 'skip', 'max_retries': 5}
    )
    assert config.sinks.policy_of('kafka', 'audit') == DEFAULT_SINK_POLICY


def test_on_failure_refuses_other_values():
    text = _load_error(sinks=_kafka_sinks(results={'on_failure': 'stall'}))

    assert "sinks.kafka.results.on_failure must be dlq or skip, got 'stall'" in text


@pytest.mark.parametrize('value', [0, 10, 3.0, '4'])
def test_max_retries_bounds_and_whole_number_values_that_load(value):
    config = _config(sinks=_kafka_sinks(results={'max_retries': value}))

    assert config.sinks.kafka['results'].max_retries == int(value)


@pytest.mark.parametrize('value', [-1, 11, 11.0, '11'])
def test_max_retries_bounds_and_whole_number_values_out_of_range(value):
    text = _load_error(sinks=_kafka_sinks(results={'max_retries': value}))

    assert 'sinks.kafka.results.max_retries must be a whole number from 0 to 10' in text


def test_max_retries_bounds_and_whole_number_fraction_keeps_the_integer_rule():
    text = _load_error(sinks=_kafka_sinks(results={'max_retries': 2.5}))

    assert 'sinks.kafka.results.max_retries' in text
    assert 'fractional part' in text


def test_max_retries_out_of_range_message_names_unlimited():
    text = _load_error(sinks=_kafka_sinks(results={'max_retries': 11}))

    assert 'sinks.kafka.results.max_retries must be a whole number from 0 to 10, or unlimited' in text


def test_max_retries_unlimited_on_a_sink_wins_over_a_number_in_the_defaults():
    config = _config(sinks={'defaults': {'max_retries': 5}, **_kafka_sinks(results={'max_retries': 'unlimited'})})

    policy = config.sinks.policy_of('kafka', 'results')

    assert config.sinks.kafka['results'].max_retries == 'unlimited'
    assert policy.max_retries == 'unlimited'
    assert policy.retries_are_unlimited


def test_max_retries_unlimited_in_the_defaults_is_read_by_a_sink_that_gives_none():
    config = _config(
        sinks={'defaults': {'max_retries': 'unlimited'}, **_kafka_sinks(results={}, audit={'max_retries': 0})}
    )

    assert config.sinks.policy_of('kafka', 'results').retries_are_unlimited
    assert config.sinks.policy_of('kafka', 'audit').max_retries == 0
    assert not config.sinks.policy_of('kafka', 'audit').retries_are_unlimited


def test_a_number_of_retries_is_not_unlimited():
    assert not DEFAULT_SINK_POLICY.retries_are_unlimited


@pytest.mark.parametrize('value', ['forever', 'Unlimited', 'unlimited ', '', '2.5'])
def test_max_retries_text_that_is_not_unlimited_gets_the_pinned_message(value):
    text = _load_error(sinks=_kafka_sinks(results={'max_retries': value}))

    assert 'sinks.kafka.results.max_retries must be a whole number from 0 to 10, or unlimited' in text


def test_max_retries_unknown_text_in_the_defaults_names_the_defaults_path():
    text = _load_error(sinks={'defaults': {'max_retries': 'forever'}})

    assert 'sinks.defaults.max_retries must be a whole number from 0 to 10, or unlimited' in text


def test_max_retries_unlimited_loads_from_the_environment(tmp_path, monkeypatch):
    config_file = tmp_path / 'drakkar.yaml'
    config_file.write_text(
        'sources:\n  kafka:\n    enabled: true\n'
        'connections:\n  kafka:\n    main: {}\n'
        'sinks:\n  http:\n    api:\n      url: https://api.example.com/results\n'
        'ui:\n  release:\n    enabled: false\n'
    )
    monkeypatch.setenv('DK_SINKS__HTTP__API__MAX_RETRIES', 'unlimited')

    config = load_config(config_file)

    assert config.sinks.policy_of('http', 'api').retries_are_unlimited


@pytest.mark.parametrize('model', [SinkDefaults, KafkaSinkConfig])
def test_a_policy_model_built_in_code_refuses_a_number_out_of_range(model):
    keys = {'topic': 'out'} if model is KafkaSinkConfig else {}

    with pytest.raises(ValidationError, match='max_retries must be a whole number from 0 to 10, or unlimited'):
        model(max_retries=11, **keys)


def test_depends_on_wait_defaults_to_no_wait_and_loads_a_duration():
    config = _config(
        connections={'postgres': {'main': {'dsn': 'postgresql://db.example/drakkar'}}},
        sinks={
            'kafka': {'results': {'topic': 'out', 'depends_on': ['postgres/main-db'], 'depends_on_wait': '500ms'}},
            'postgres': {'main-db': {}},
        },
    )

    assert config.sinks.kafka['results'].depends_on_wait == 0.5
    assert config.sinks.policy_of('kafka', 'results').depends_on_wait == 0.5
    assert config.sinks.postgres['main-db'].depends_on_wait == 0.0
    assert config.sinks.policy_of('postgres', 'main-db').depends_on_wait == 0.0


def test_depends_on_wait_without_depends_on_message():
    text = _load_error(sinks=_kafka_sinks(results={'depends_on_wait': '2s'}))

    assert (
        'sinks.kafka.results.depends_on_wait needs sinks.kafka.results.depends_on: '
        'the wait runs after the sinks this sink depends on'
    ) in text


def test_depends_on_wait_of_zero_needs_no_depends_on():
    config = _config(sinks=_kafka_sinks(results={'depends_on_wait': 0}))

    assert config.sinks.policy_of('kafka', 'results').depends_on_wait == 0.0


def test_depends_on_wait_above_one_hour_message():
    text = _load_error(
        sinks=_kafka_sinks(results={'depends_on': ['kafka/audit'], 'depends_on_wait': '2h'}, audit={}),
    )

    assert 'sinks.kafka.results.depends_on_wait must be at most 1h, got 2h' in text


def test_depends_on_wait_must_be_shorter_than_the_drain_timeout():
    sinks = _kafka_sinks(results={'depends_on': ['kafka/audit'], 'depends_on_wait': '45s'}, audit={})

    text = _load_error(sinks=sinks)

    assert 'sinks.kafka.results.depends_on_wait (45s) must be < executor.drain_timeout (30s)' in text


def test_a_longer_drain_timeout_allows_a_longer_depends_on_wait():
    sinks = _kafka_sinks(results={'depends_on': ['kafka/audit'], 'depends_on_wait': '45s'}, audit={})

    config = _config(sinks=sinks, executor={'drain_timeout': '2m'})

    assert config.sinks.policy_of('kafka', 'results').depends_on_wait == 45.0


def test_depends_on_wait_against_the_drain_timeout_names_the_first_instance_in_sorted_order():
    sinks = _kafka_sinks(
        zeta={'depends_on': ['kafka/audit'], 'depends_on_wait': '50s'},
        alpha={'depends_on': ['kafka/audit'], 'depends_on_wait': '40s'},
        audit={},
    )

    text = _load_error(sinks=sinks)

    assert 'sinks.kafka.alpha.depends_on_wait (40s) must be < executor.drain_timeout (30s)' in text
    assert 'zeta' not in text


def test_depends_on_wait_is_checked_before_the_references_of_the_same_instance():
    # alpha has both faults of its own rules in one config: the wait is named first.
    sinks = _kafka_sinks(alpha={'depends_on_wait': '1s'}, zeta={'depends_on': ['kafka/missing']})

    text = _load_error(sinks=sinks)

    assert 'sinks.kafka.alpha.depends_on_wait needs sinks.kafka.alpha.depends_on' in text
    assert 'kafka/missing' not in text


def test_depends_on_unknown_reference_message():
    text = _load_error(sinks=_kafka_sinks(results={'depends_on': ['postgres/main-db']}))

    assert "sinks.kafka.results.depends_on: 'postgres/main-db' is not a configured sink; write '<type>/<name>'" in text


def test_depends_on_self_message():
    text = _load_error(sinks=_kafka_sinks(results={'depends_on': ['kafka/results']}))

    assert 'sinks.kafka.results.depends_on: a sink cannot depend on itself' in text


def test_depends_on_cycle_message_starts_at_smallest_reference():
    # The search starts at kafka/a and meets the cycle at kafka/c; the
    # message still starts at the cycle's smallest member, kafka/b.
    sinks = _kafka_sinks(
        a={'depends_on': ['kafka/c']},
        c={'depends_on': ['kafka/b']},
        b={'depends_on': ['kafka/c']},
    )

    text = _load_error(sinks=sinks)

    assert 'sinks: depends_on forms a cycle: kafka/b -> kafka/c -> kafka/b' in text


def test_depends_on_checks_instances_in_sorted_reference_order():
    sinks = _kafka_sinks(
        zeta={'depends_on': ['kafka/zeta']},
        alpha={'depends_on': ['kafka/missing']},
    )

    text = _load_error(sinks=sinks)

    assert "sinks.kafka.alpha.depends_on: 'kafka/missing' is not a configured sink" in text
    assert 'zeta' not in text


def test_instance_checks_come_before_references():
    sinks = _kafka_sinks(alpha={'depends_on': ['kafka/missing']}, zeta={'on_failure': 'stall'})

    text = _load_error(sinks=sinks)

    assert "sinks.kafka.zeta.on_failure must be dlq or skip, got 'stall'" in text
    assert 'missing' not in text


def test_dependency_graph_and_instance_path():
    sinks = {
        'kafka': {'results': {'topic': 'out', 'depends_on': ['postgres/main-db', 'http/webhook']}},
        'postgres': {'main-db': {}},
        'http': {'webhook': {'url': 'https://hooks.example', 'depends_on': ['postgres/main-db']}},
    }

    config = _config(sinks=sinks, connections={'postgres': {'main': {'dsn': 'postgresql://db.example/drakkar'}}})

    assert config.sinks.dependency_graph() == {
        'http/webhook': ['postgres/main-db'],
        'kafka/results': ['postgres/main-db', 'http/webhook'],
        'postgres/main-db': [],
    }
    assert config.sinks.instance_path('kafka/results') == 'sinks.kafka.results'
    assert config.sinks.instance_path('http/webhook') == 'sinks.http.webhook'


def test_executor_on_failure_values():
    assert ExecutorConfig().on_failure == 'skip'
    assert _config(executor={'on_failure': 'dlq'}).executor.on_failure == 'dlq'

    text = _load_error(executor={'on_failure': 'retry'})

    assert "executor.on_failure must be skip or dlq, got 'retry'" in text


NEW_VALIDATION_CASES = [
    'sink_on_failure_unknown',
    'sink_max_retries_above_ten',
    'sink_max_retries_below_zero',
    'sink_max_retries_unknown_text',
    'sink_max_retries_unlimited_in_another_letter_case',
    'sink_defaults_max_retries_unknown_text',
    'sink_max_retries_fraction',
    'sink_depends_on_unknown',
    'sink_depends_on_self',
    'sink_depends_on_cycle',
    'executor_on_failure_unknown',
]
NEW_LOAD_VALUE_CASES = [
    'sink_on_failure_not_given',
    'sink_max_retries_not_given',
    'sink_depends_on_default_empty',
    'http_sink_max_retries_not_given',
    'sink_max_retries_whole_float',
    'sink_max_retries_unlimited',
    'sink_defaults_max_retries_unlimited',
    'sink_depends_on_loads',
    'executor_on_failure_default_skip',
]


def test_config_contract_fixture_has_the_sink_policy_cases():
    # The shared runner in test_config_contract.py loads every case; this
    # only keeps the sink policy cases from leaving the fixture.
    validation = {case['name'] for case in FIXTURE['validation']}
    load_values = {case['name'] for case in FIXTURE['load_values']}

    assert set(NEW_VALIDATION_CASES) <= validation
    assert set(NEW_LOAD_VALUE_CASES) <= load_values


def test_sinks_declares_only_the_built_in_sink_types():
    assert 'custom' not in SinksConfig.model_fields
