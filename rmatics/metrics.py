"""Submission timings and queue sizes, in Prometheus text format.

The submit worker, the result tasks and the ejudge notify endpoint record here.
Counters live in redis, so all uwsgi and celery processes add to the same ones.
Recording never raises: metrics must not break a submission.
"""
import functools
import logging
import time

import redis as redis_lib
from flask import current_app

from rmatics.model.base import redis

logger = logging.getLogger(__name__)

COUNTERS_KEY = 'rmatics:metrics:counters'
# per judge: ejudge's run uuid -> when ejudge accepted the run, until its final status is saved
IN_EJUDGE_KEY = 'rmatics:metrics:in_ejudge:{}'
# judges that have had a run, so that an idle judge still reports zero
JUDGES_KEY = 'rmatics:metrics:judges'
IN_EJUDGE_TTL = 60 * 60
BUCKETS = (0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600)

# ejudge's audit log, in its order; "serve queue" appears twice
AUDIT_STAGES = (
    ('Waiting in compile queue duration', 'ejudge_compile_queue'),
    ('Compilation duration', 'compile'),
    ('Waiting in serve queue duration', 'ejudge_dispatch'),
    ('Waiting in run queue duration', 'ejudge_run_queue'),
    ('Testing duration', 'testing'),
    ('Post-processing duration', 'ejudge_reply'),
    ('Waiting in serve queue duration', 'ejudge_reply'),
)


def _never_raise(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception:
            logger.warning('Failed to record metrics', exc_info=True)
    return wrapper


@_never_raise
def observe(stage, judge_id, seconds):
    seconds = max(0.0, seconds)
    labels = 'stage="{}",judge="{}"'.format(stage, judge_id)
    pipe = redis.pipeline()
    for bound in BUCKETS + ('+Inf',):
        pipe.hincrby(COUNTERS_KEY,
                     'submission_stage_seconds_bucket{%s,le="%s"}' % (labels, bound),
                     int(bound == '+Inf' or seconds <= bound))
    pipe.hincrbyfloat(COUNTERS_KEY, 'submission_stage_seconds_sum{%s}' % labels, seconds)
    pipe.hincrby(COUNTERS_KEY, 'submission_stage_seconds_count{%s}' % labels, 1)
    pipe.execute()


@_never_raise
def queued(run_id):
    redis.set('rmatics:metrics:queued:{}'.format(run_id), time.time(), ex=IN_EJUDGE_TTL)


@_never_raise
def take_wait(run_id):
    """Seconds since the run was queued; None for retries of the task."""
    key = 'rmatics:metrics:queued:{}'.format(run_id)
    value = redis.get(key)
    if value is not None:
        redis.delete(key)
        return time.time() - float(value)


@_never_raise
def entered_ejudge(run_uuid, judge_id):
    redis.sadd(JUDGES_KEY, judge_id)
    # not zadd(): its signature differs between redis-py versions
    redis.execute_command('ZADD', IN_EJUDGE_KEY.format(judge_id), time.time(), run_uuid)


@_never_raise
def left_ejudge(run_uuid):
    # run uuids are unique, and a notification may come without its judge
    for judge_id in _judges():
        redis.zrem(IN_EJUDGE_KEY.format(judge_id), run_uuid)


def _judges():
    return sorted(int(j) for j in redis.smembers(JUDGES_KEY))


def parse_audit(text):
    """(completion time, {stage: seconds}) of the last profiling block, or None."""
    blocks = text.split('Profiling information:')
    if len(blocks) < 2:
        return None
    completed, stages, wanted = None, {}, list(AUDIT_STAGES)
    for line in blocks[-1].split('\n\n')[0].splitlines():
        name, _, value = line.strip().partition(':')
        value = value.strip()
        if name == 'Request completion time':
            completed = value
            continue
        for i, (label, stage) in enumerate(wanted):
            if name == label:
                stages[stage] = stages.get(stage, 0) + float(value)
                del wanted[i]
                break
    return (completed, stages) if completed else None


def _local_epoch(value):
    """ejudge writes its server's local time, in the same zone as ours."""
    seconds, _, fraction = value.partition('.')
    return time.mktime(time.strptime(seconds, '%Y/%m/%d %H:%M:%S')) + float('0.' + (fraction or '0'))


@_never_raise
def observe_audit(text, judge_id, run_id, notified_at):
    parsed = parse_audit(text)
    if parsed is None:
        return
    completed, stages = parsed
    # a repeated notification of the same testing is not counted twice
    seen_key = 'rmatics:metrics:seen:{}:{}'.format(run_id, completed)
    if not redis.set(seen_key, 1, ex=24 * 60 * 60, nx=True):
        return
    for stage, seconds in stages.items():
        observe(stage, judge_id, seconds)
    if notified_at is not None:
        observe('result_delivery', judge_id, notified_at - _local_epoch(completed))


def _queue_lines():
    broker = redis_lib.StrictRedis.from_url(current_app.config['CELERY_CONFIG']['broker_url'])
    queues = [('rmatics_celery', broker)]
    listener_url = current_app.config.get('METRICS_LISTENER_BROKER_URL')
    if listener_url:
        queues.append(('listener_celery', redis_lib.StrictRedis.from_url(listener_url)))
    for name, client in queues:
        yield 'submission_queue_length{queue="%s"} %d' % (name, client.llen('celery'))
        # taken by a worker and not yet acknowledged
        yield 'submission_tasks_reserved{queue="%s"} %d' % (name, client.hlen('unacked'))


def render():
    now = time.time()
    lines = sorted('{} {}'.format(k.decode(), v.decode())
                   for k, v in redis.hgetall(COUNTERS_KEY).items())
    lines.extend(_queue_lines())
    for judge_id in _judges():
        key = IN_EJUDGE_KEY.format(judge_id)
        # runs whose result never arrived
        redis.zremrangebyscore(key, '-inf', now - IN_EJUDGE_TTL)
        oldest = redis.zrange(key, 0, 0, withscores=True)
        lines.append('submission_in_ejudge{judge="%d"} %d' % (judge_id, redis.zcard(key)))
        lines.append('submission_in_ejudge_oldest_seconds{judge="%d"} %.1f'
                     % (judge_id, now - oldest[0][1] if oldest else 0))
    return '\n'.join(lines) + '\n'
