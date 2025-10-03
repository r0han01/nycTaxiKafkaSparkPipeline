import os
import importlib


def test_full_mode_env_overrides():
    os.environ['MAX_EVENTS'] = '0'
    os.environ['EVENTS_PER_SECOND'] = '10'
    os.environ['LOG_LEVEL'] = 'INFO'

    config_module = importlib.import_module('nycTaxiProducerConfig')
    importlib.reload(config_module)

    from nycTaxiProducerConfig import NycTaxiProducerConfig
    assert NycTaxiProducerConfig.MAX_EVENTS == 0
    assert NycTaxiProducerConfig.EVENTS_PER_SECOND == 10
    assert NycTaxiProducerConfig.LOG_LEVEL == 'INFO'


