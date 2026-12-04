import copy
import json
from datetime import datetime, timezone
from pathlib import Path
import pytest
from detector.features import summarize, vector, window_start
from detector.model import Model, train
from detector.training_data import generate
from detector.contracts import validate
from detector.store import anomaly_event
from detector.runtime import deliver

ROOT = Path(__file__).resolve().parents[3]

def event(identifier="one", severity="INFO"):
    return {"schema_version":"1.0.0", "event_id":identifier,"source_id":"test",
            "event_time":"2020-01-01T00:00:00Z", "ingested_at":"2026-11-25T00:00:09.999999Z",
            "host":"a", "service":"app", "severity":severity,"message":"same message"}

def test_features_deduplicate_and_preserve_original_bounds():
    a, b = event(), event("two", "ERROR")
    b["event_time"] = "2019-12-31T23:59:00Z"
    summary = summarize([a, b, a])
    assert summary["event_count"] == 2 and summary["error_count"] == 1
    assert summary["error_ratio"] == 0.5 and summary["unique_message_count"] == 1
    assert summary["event_time_start"] == "2019-12-31T23:59:00.000000Z"
    assert len(vector(summary)) == 4
    changed = copy.deepcopy(a); changed["message"] = "changed"
    with pytest.raises(ValueError): summarize([a, changed])

def test_empty_windows_and_boundary():
    assert summarize([]) is None
    assert window_start(event(), 10) == datetime(2026,11,25,0,0,0,tzinfo=timezone.utc)
    b=event();b["ingested_at"]="2026-11-25T00:00:10Z"
    assert window_start(b,10).second == 10
    with pytest.raises(ValueError): window_start(b,0)

def test_contract_rejects_labels_and_invalid_time():
    value=event();value["label"]="anomaly"
    with pytest.raises(Exception): validate("log",value)
    value=event();value["event_time"]="2026-02-30T00:00:00Z"
    with pytest.raises(Exception): validate("log",value)

def test_labels_and_attributes_not_features():
    a=event();b=copy.deepcopy(a);b["attributes"]={"ground_truth":True}
    assert vector(summarize([a])) == vector(summarize([b]))

@pytest.fixture(scope="module")
def trained(tmp_path_factory):
    directory=tmp_path_factory.mktemp("model")
    data=directory/"normal.jsonl"
    generate(data)
    metadata=train(data,directory/"model")
    return data,directory/"model",metadata

def test_training_artifact_and_identical_feature_path(trained):
    data,path,metadata=trained
    model=Model(path)
    assert metadata["training_windows"]==256
    assert metadata["config"]["random_state"]==42
    assert metadata["training_source_ids"]==["training-normal-v1"]
    rows=[json.loads(line) for line in data.read_text().splitlines()]
    start=window_start(rows[0],10)
    summary=summarize([row for row in rows if window_start(row,10)==start])
    score,_=model.score(summary)
    assert score==pytest.approx(float(-model.estimator.score_samples([vector(summary)])[0]))

def test_training_is_reproducible(trained,tmp_path):
    data,_,metadata=trained
    repeated=train(data,tmp_path)
    assert repeated["model_version"]==metadata["model_version"]
    assert repeated["threshold"]==metadata["threshold"]

def test_artifact_tampering_rejected(trained,tmp_path):
    _,path,_=trained
    (tmp_path/"metadata.json").write_bytes((path/"metadata.json").read_bytes())
    (tmp_path/"model.joblib").write_bytes(b"not the trained model")
    with pytest.raises(ValueError,match="checksum"):Model(tmp_path)

def test_stable_alert_id_and_citations(trained):
    model=Model(trained[1]);rows=[event(),event("two","ERROR")]
    summary=summarize(rows);score,_=model.score(summary)
    start=window_start(rows[0],10)
    alert=anomaly_event(model,"test",start,summary,rows,score)
    assert alert["log_ids"]==["one","two"]
    assert alert["anomaly_id"]==anomaly_event(model,"test",start,summary,list(reversed(rows)),score)["anomaly_id"]
    assert alert["feature_summary"]["event_time_start"].startswith("2020-")

def test_no_ack_does_not_count_as_published():
    class Producer:
        def produce(self,*args,**kwargs):pass
        def flush(self,*args):return 1
    with pytest.raises(RuntimeError,match="not acknowledged"):
        deliver(Producer(),{"anomaly_id":"test"})
