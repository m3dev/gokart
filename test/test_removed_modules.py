import importlib.util


def test_mypy_plugin_is_removed():
    # find_spec does not run the module, so a restored gokart/mypy.py is found even though mypy itself is no longer installed.
    assert importlib.util.find_spec('gokart.mypy') is None
