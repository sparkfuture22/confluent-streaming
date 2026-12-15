# Test Failure Summary

## `testing/unit/test_login_checks.py::TestAttemptLoginQuiet::test_returns_false_when_subprocess_times_out`

```
self = <unit.test_login_checks.TestAttemptLoginQuiet object at 0x70a6c9c2e060>

    def test_returns_false_when_subprocess_times_out(self):
        with patch(
            "scripts.common.login_checks.subprocess.run",
            side_effect=subprocess.TimeoutExpired("confluent", 30),
        ):
>           assert _attempt_login_quiet(*self.GOOD_CREDS) is False
                   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

testing/unit/test_login_checks.py:441: 
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ 
scripts/common/login_checks.py:84: in _attempt_login_quiet
    result = subprocess.run(
../../.local/share/uv/python/cpython-3.14-linux-x86_64-gnu/lib/python3.14/unittest/mock.py:1175: in __call__
    return self._mock_call(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
../../.local/share/uv/python/cpython-3.14-linux-x86_64-gnu/lib/python3.14/unittest/mock.py:1179: in _mock_call
    return self._execute_mock_call(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ 

self = <MagicMock name='run' id='123861631906352'>
args = (['confluent', 'login', '--save'],)
kwargs = {'input': 'user@example.com\nsecret\n', 'capture_output': True, 'text': True, 'check': False, ...}

    def _execute_mock_call(self, /, *args, **kwargs):
        # separate from _increment_mock_call so that awaited functions are
        # executed separately from their call, also AsyncMock overrides this method
    
        effect = self.side_effect
        if effect is not None:
            if _is_exception(effect):
>               raise effect
E               subprocess.TimeoutExpired: Command 'confluent' timed out after 30 seconds

../../.local/share/uv/python/cpython-3.14-linux-x86_64-gnu/lib/python3.14/unittest/mock.py:1234: TimeoutExpired
```
