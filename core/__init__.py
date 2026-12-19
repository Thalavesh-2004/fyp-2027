"""Engine-agnostic primitives shared by SimEngine, SparkEngine and the control plane.

Everything in this package is pure Python (3.10-compatible) and must stay importable
on Spark executors without PySpark-specific dependencies.
"""
