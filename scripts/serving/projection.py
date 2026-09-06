"""Bounded camera projections. Redis is rebuildable, Kafka owns replay."""
import json
from datetime import datetime, timezone

# All keys share a Redis Cluster hash tag. Trim data and index atomically.
PROJECT = """
local old = redis.call('GET', KEYS[1])
local incoming = cjson.decode(ARGV[1])
if not old then
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[4])
else
  local previous = cjson.decode(old)
  if incoming.event_time_ms > previous.event_time_ms or
     (incoming.event_time_ms == previous.event_time_ms and incoming.event_id >= previous.event_id) then
    if incoming.event_id == previous.event_id and incoming.frame_url == cjson.null then
      incoming.frame_url = previous.frame_url
    end
    redis.call('SET', KEYS[1], cjson.encode(incoming), 'EX', ARGV[4])
  end
end
if incoming.is_violent then
  local prior = redis.call('HGET', KEYS[3], ARGV[2])
  if prior and incoming.frame_url == cjson.null then
    incoming.frame_url = cjson.decode(prior).frame_url
  end
  redis.call('ZADD', KEYS[2], ARGV[3], ARGV[2])
  redis.call('HSET', KEYS[3], ARGV[2], cjson.encode(incoming))
  local extra = redis.call('ZCARD', KEYS[2]) - tonumber(ARGV[5])
  if extra > 0 then
    local removed = redis.call('ZRANGE', KEYS[2], 0, extra - 1)
    for _, id in ipairs(removed) do redis.call('HDEL', KEYS[3], id) end
    redis.call('ZREMRANGEBYRANK', KEYS[2], 0, extra - 1)
  end
  redis.call('EXPIRE', KEYS[2], ARGV[4])
  redis.call('EXPIRE', KEYS[3], ARGV[4])
end
return 1
"""


def keys(camera_id, namespace='serving:v1'):
    return [f'{namespace}:{{{camera_id}}}:{part}' for part in ('latest', 'alerts', 'events')]


def read_model(event):
    """Whitelist fields; never send thumbnails, RTSP credentials or metadata to UI."""
    if event.get('is_valid') is not True:
        raise ValueError('Only validated canonical events may enter serving')
    ts = datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00'))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return {
        'event_id': event['event_id'], 'camera_id': event['camera_id'],
        'timestamp': ts.astimezone(timezone.utc).isoformat(),
        'event_time_ms': int(ts.timestamp() * 1000),
        'is_violent': event['is_violent'], 'risk_score': event['risk_score'],
        'confidence': event['confidence'], 'event_type': event.get('event_type'),
        'people_count': event.get('people_count'), 'frame_url': event.get('frame_url'),
    }


def project(client, event, *, namespace='serving:v1', ttl=86400, max_events=500):
    model = read_model(event)
    return client.eval(PROJECT, 3, *keys(model['camera_id'], namespace),
                       json.dumps(model, allow_nan=False), model['event_id'],
                       model['event_time_ms'], ttl, max_events)
