import fakes
from gke_ops_mcp import analysis as A
from gke_ops_mcp import spark


def test_quantities():
    assert A.parse_quantity("500m") == 0.5
    assert A.parse_quantity("2") == 2
    assert A.parse_quantity("1Gi") == 2**30
    assert A.parse_quantity("1G") == 1e9
    assert A.parse_quantity("250000000n") == 0.25
    assert A.fmt_cpu(0.25) == "250m"
    assert A.fmt_mem(1.5 * 2**30) == "1.5Gi"


def test_ownership():
    by_name = {p["metadata"]["name"]: p for p in fakes.PODS}
    assert A.owns_pod(by_name["etl-driver"], "sayan")
    assert A.owns_pod(by_name["jupyter-sayan"], "sayan")  # via hub label
    assert not A.owns_pod(by_name["someone-elses-pod"], "sayan")
    assert A.owns_cronjob(fakes.CRONJOBS[0], "sayan")
    assert not A.owns_cronjob(fakes.CRONJOBS[2], "sayan")


def test_classify_oom_and_pending():
    by_name = {p["metadata"]["name"]: p for p in fakes.PODS}
    oom = A.classify_pod(by_name["daily-agg-exec-1"], [])
    assert oom[0]["cause"].startswith("OOMKilled")
    pending = A.classify_pod(by_name["big-job-pending"], [fakes.EVENTS[0]])
    assert "Not enough free CPU" in pending[0]["cause"]


def test_log_extraction_traceback():
    out = A.extract_log_errors(fakes.LOGS["nightly-etl-29012345-x7k2p"])
    cats = [c["category"] for c in out["categories"]]
    assert "missing-input" in cats or "spark-analysis" in cats
    assert any("Traceback" in s for s in out["excerpts"])


def test_spark_summary():
    res = spark.summarize_lines(fakes.spark_event_log().splitlines())
    assert res["application"]["status"] == "FAILED"
    assert res["failed_jobs"][0]["root_cause"].startswith("java.lang.OutOfMemoryError")
    assert res["executors"]["removed"] == 1
    assert any("memoryOverhead" in h for h in res["hints"])
    assert res["config"]["spark.executor.memory"] == "12g"


def test_spark_conf_detection():
    text = "spark-submit --conf spark.executor.memory=8g --conf spark.eventLog.dir=gs://b/e app.py\nspark.sql.shuffle.partitions 400"
    conf = spark.spark_conf_from_text(text)
    assert conf["spark.executor.memory"] == "8g"
    assert conf["spark.eventLog.dir"] == "gs://b/e"
    assert conf["spark.sql.shuffle.partitions"] == "400"
