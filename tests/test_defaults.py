from datetime import timedelta

from common.defaults import DAG_DEFAULTS, build_default_args, variable


def defaults_only(key, default):
    return default


def test_documented_defaults():
    args = build_default_args(defaults_only)
    assert args["retries"] == 3
    assert args["retry_delay"] == timedelta(seconds=30)
    assert args["retry_exponential_backoff"] is True
    assert args["max_retry_delay"] == timedelta(seconds=600)
    assert args["execution_timeout"] == timedelta(minutes=60)


def test_values_come_from_variables():
    values = {"databridge_dag_retries": "5", "databridge_dag_retry_delay_seconds": "10",
              "databridge_dag_max_retry_delay_seconds": "120", "databridge_dag_execution_timeout_minutes": "15"}
    args = build_default_args(lambda key, default: values.get(key, default))
    assert args["retries"] == 5
    assert args["retry_delay"] == timedelta(seconds=10)
    assert args["max_retry_delay"] == timedelta(seconds=120)
    assert args["execution_timeout"] == timedelta(minutes=15)


def test_every_key_is_read_from_variables():
    seen = []
    build_default_args(lambda key, default: seen.append(key) or default)
    assert set(seen) == set(DAG_DEFAULTS)


def test_overrides_win():
    assert build_default_args(defaults_only, retries=0)["retries"] == 0


def test_variable_helper():
    assert variable("x", 7, defaults_only) == 7


def test_queues_default_to_airflows_default_queue_and_come_from_variables():
    from common.defaults import queue_setting

    assert queue_setting("databridge_transform_queue", get=lambda k, d: d) == "default"
    assert queue_setting("databridge_send_queue", get=lambda k, d: {"databridge_send_queue": "send"}.get(k, d)) == "send"
    assert queue_setting("databridge_send_queue", get=lambda k, d: "") == "default"


def test_send_parts_documented_default():
    from common.defaults import LOAD_DEFAULTS

    assert LOAD_DEFAULTS["databridge_send_max_parts"] == 16
