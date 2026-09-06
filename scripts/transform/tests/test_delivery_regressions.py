import json
import time
from scripts.transform.frame_extractor_sink import process_record
from scripts.streaming.rtsp_inference_mock import real_inference


class Producer:
    def __init__(self, fail=False): self.fail, self.acknowledged, self.topics = fail, 0, []
    def send(self, topic, **kwargs): self.topics.append(topic); return self
    def get(self, timeout):
        if self.fail: raise TimeoutError('delivery not acknowledged')
        self.acknowledged += 1


class S3:
    def put_object(self, **kwargs): pass


def test_upload_without_kafka_ack_is_not_success():
    source = {'event_id': 'e1', 'camera_id': 'cam_01', 'timestamp': '2026-01-01T00:00:00Z',
              'is_violent': True, 'metadata': {'thumbnail': 'YWJj'}}
    failing = Producer(fail=True)
    assert process_record(source, S3(), failing) is False
    successful = Producer()
    assert process_record(source, S3(), successful) is True
    assert successful.acknowledged == 1
    assert successful.topics == ['hot-violence-frames-uploaded']


def test_terminal_missing_frame_requires_dlq_ack():
    source = {'event_id': 'e1', 'camera_id': 'cam_01', 'is_violent': True}
    producer = Producer()
    assert process_record(source, S3(), producer) is True
    assert producer.topics == ['frame-extraction-dlq'] and producer.acknowledged == 1
    assert process_record(source, S3(), Producer(fail=True)) is False


def test_missing_and_stale_inference_do_not_fabricate_safe_event(tmp_path, monkeypatch):
    monkeypatch.setenv('STATUS_DIR', str(tmp_path))
    assert real_inference('cam_01', '') is None
    path = tmp_path / 'status_cam_01.json'
    for data in [dict(timestamp=time.time()-100, score=.9, is_violent=True),
                 dict(timestamp=float('nan'), score=.9, is_violent=True),
                 dict(timestamp=time.time(), warming_up=True, score=0., is_violent=False)]:
        path.write_text(json.dumps(data))
        assert real_inference('cam_01', '') is None
    path.write_text(json.dumps(dict(timestamp=time.time(), score=.9, is_violent=True)))
    assert real_inference('cam_01', '')['is_violent'] is True
