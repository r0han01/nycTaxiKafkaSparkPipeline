import os
import importlib


def test_test_mode_env_overrides():
    os.environ['MAX_EVENTS'] = '100'
    os.environ['EVENTS_PER_SECOND'] = '5'
    os.environ['LOG_LEVEL'] = 'INFO'

    # Reload module to pick up env vars at import time
    config_module = importlib.import_module('nycTaxiProducerConfig')
    importlib.reload(config_module)

    from nycTaxiProducerConfig import NycTaxiProducerConfig
    assert NycTaxiProducerConfig.MAX_EVENTS == 100
    assert NycTaxiProducerConfig.EVENTS_PER_SECOND == 5
    assert NycTaxiProducerConfig.LOG_LEVEL == 'INFO'


