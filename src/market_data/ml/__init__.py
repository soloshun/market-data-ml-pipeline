"""Turn hourly Silver bars into a six-hour return forecast.

Modules, in the order the training notebook uses them:

- ``dataset``: acquire hourly bars, freeze a snapshot, build one example per checkpoint.
- ``features``: trailing model features, shared by training and prediction.
- ``evaluate``: time-ordered splits and the scores every model is compared on.
- ``train``: baselines, Optuna tuning for XGBoost and LightGBM, saving and loading a model.
"""
