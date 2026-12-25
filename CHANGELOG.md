<!-- do not remove -->

## 0.1.6

### Bug Fixes

- Leave the supervisor socket intact on unrelated connection errors ([#6](https://github.com/AnswerDotAI/warmpy/pull/6)), thanks to [@jph00](https://github.com/jph00)


## 0.1.5

### Bug Fixes

- Exit the supervisor when the last idle worker leaves ([#5](https://github.com/AnswerDotAI/warmpy/pull/5)), thanks to [@jph00](https://github.com/jph00)


## 0.1.4

### Bug Fixes

- Preserve typed CLI arguments in warm workers and fix restarts during active calls ([#4](https://github.com/AnswerDotAI/warmpy/pull/4)), thanks to [@jph00](https://github.com/jph00)


## 0.1.3

### Bug Fixes

- Avoid running a command twice after losing the worker's reply ([#3](https://github.com/AnswerDotAI/warmpy/pull/3)), thanks to [@jph00](https://github.com/jph00)


## 0.1.2

### Bug Fixes

- Resume queued calls after worker death ([#2](https://github.com/AnswerDotAI/warmpy/pull/2)), thanks to [@jph00](https://github.com/jph00)


## 0.1.1

### New Features

- Support positional and variadic args via fastcore `parse_cli`, add pos option, and keep supervisor conn open until worker done ([#1](https://github.com/AnswerDotAI/warmpy/issues/1))


## 0.1.0

- Init release
