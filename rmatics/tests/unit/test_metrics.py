import mock

from rmatics import metrics
from rmatics.model.base import redis
from rmatics.tasks.notify import load_protocol, upd_run
from rmatics.testutils import TestCase
from rmatics.tests.unit.tasks import test_notify
from rmatics.tests.unit.tasks.test_notify import FETCH_PROTOCOL_PATH, notify_data
from rmatics.utils.run import EjudgeStatuses

AUDIT = '''Date: 2027/01/02 02:39:00
Status: testing completed
  Profiling information:
  Request start time:                2027/01/02 02:38:56.852454
  Request completion time:           2027/01/02 02:39:00.866907
  Total testing duration:            4.014
  Waiting in compile queue duration: 0.707
  Compilation duration:              1.844
  Waiting in serve queue duration:   0.458
  Waiting in run queue duration:     0.061
  Testing duration:                  0.135
  Post-processing duration:          0.001
  Waiting in serve queue duration:   0.810

'''


class TestParseAudit(TestCase):
    def test_stages(self):
        completed, stages = metrics.parse_audit(AUDIT)
        self.assertEqual(completed, '2027/01/02 02:39:00.866907')
        self.assertEqual(stages['compile'], 1.844)
        self.assertEqual(stages['ejudge_dispatch'], 0.458)
        self.assertAlmostEqual(stages['ejudge_reply'], 0.811)

    def test_without_profiling(self):
        self.assertIsNone(metrics.parse_audit('Status: testing completed\n'))


class TestRecording(test_notify.NotifyTestCase):
    def setUp(self):
        super().setUp()
        # cacher tests replace these with mocks and do not put them back
        for name in ('set', 'get', 'delete'):
            vars(redis).pop(name, None)
        redis.flushdb()     # the test redis is shared by all tests
        # tasks run eagerly in tests: only /metrics connects to the broker, so
        # point it at the test redis
        broker = mock.patch.dict(self.app.config['CELERY_CONFIG'],
                                 broker_url=self.app.config['REDIS_URL'])
        broker.start()
        self.addCleanup(broker.stop)

    def count(self, stage):
        line = 'submission_stage_seconds_count{stage="%s",judge="1"} ' % stage
        return next((int(l[len(line):]) for l in metrics.render().splitlines() if l.startswith(line)), 0)

    def test_repeated_audit_counted_once(self):
        metrics.observe_audit(AUDIT, 1, self.run.id, None)
        metrics.observe_audit(AUDIT, 1, self.run.id, None)
        self.assertEqual(self.count('testing'), 1)

    def test_final_status_leaves_ejudge_and_is_timed(self):
        metrics.entered_ejudge(self.run.ejudge_run_uuid, 1)
        metrics.entered_ejudge('other-run', 3)
        self.assertIn('submission_in_ejudge{judge="1"} 1\n', metrics.render())

        upd_run.delay(notify_data(self.run, status=EjudgeStatuses.OK.value, notified_at=0))

        self.assertIn('submission_in_ejudge{judge="1"} 0\n', metrics.render())
        self.assertIn('submission_in_ejudge{judge="3"} 1\n', metrics.render())
        self.assertEqual(self.count('result_processing'), 1)

    def test_missing_audit_log_does_not_fail_the_result(self):
        data = notify_data(self.run, status=EjudgeStatuses.OK.value)
        with mock.patch(FETCH_PROTOCOL_PATH, return_value=None), \
                mock.patch('rmatics.tasks.notify.fetch_audit_log', side_effect=IOError):
            self.assertEqual(load_protocol.delay(data).get(), data)

    def test_wait_measured_once(self):
        metrics.queued(self.run.id)
        self.assertGreaterEqual(metrics.take_wait(self.run.id), 0)
        self.assertIsNone(metrics.take_wait(self.run.id))

    def test_endpoint(self):
        metrics.observe('rmatics_wait', 1, 0.3)
        response = self.client.get('/metrics')
        self.assertEqual(response.status_code, 200)
        self.assertIn('le="0.5"} 1', response.get_data(as_text=True))
        self.assertIn('submission_queue_length{queue="rmatics_celery"}', response.get_data(as_text=True))
