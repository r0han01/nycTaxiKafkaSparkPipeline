import os
import importlib


def test_fast_mode_env_overrides():
    os.environ['MAX_EVENTS'] = '1000'
    os.environ['EVENTS_PER_SECOND'] = '50'
    os.environ['LOG_LEVEL'] = 'WARNING'

    config_module = importlib.import_module('nycTaxiProducerConfig')
    importlib.reload(config_module)

    from nycTaxiProducerConfig import NycTaxiProducerConfig
    assert NycTaxiProducerConfig.MAX_EVENTS == 1000
    assert NycTaxiProducerConfig.EVENTS_PER_SECOND == 50
    assert NycTaxiProducerConfig.LOG_LEVEL == 'WARNING'


