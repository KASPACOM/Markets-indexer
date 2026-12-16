import importlib.util
from pathlib import Path
import unittest

spec=importlib.util.spec_from_file_location('capacity_report',Path(__file__).parents[1]/'hetzner/capacity_report.py')
report=importlib.util.module_from_spec(spec);spec.loader.exec_module(report)

class CapacityTrend(unittest.TestCase):
    def baseline(self):return dict(database='markets',instance_id='a',captured_at=1000,retained_bytes=100,max_retained_bytes=1000)
    def test_limit_forecast_uses_growth_not_total_database_size(self):
        before=self.baseline();after=dict(before,captured_at=1600,retained_bytes=200,database_bytes=10**12)
        result=report.trend(after,before)
        self.assertEqual(result['seconds_to_evidence_limit'],4800)
        self.assertEqual(result['bytes_per_day'],14400)
    def test_insufficient_or_changed_dataset_has_no_forecast(self):
        before=self.baseline()
        for after in (dict(before,captured_at=1599),dict(before,captured_at=900),dict(before,instance_id='b',captured_at=2000),dict(before,database='other',captured_at=2000)):
            self.assertNotIn('seconds_to_evidence_limit',report.trend(after,before))
        self.assertEqual(report.trend(before,None)['status'],'baseline_required')
    def test_flat_or_reclaimed_bytes_do_not_predict_exhaustion(self):
        before=self.baseline()
        for retained in (100,50):
            self.assertEqual(report.trend(dict(before,captured_at=2000,retained_bytes=retained),before)['status'],'no_positive_growth')
    def test_exhausted_limit_reports_zero_remaining(self):
        before=self.baseline()
        self.assertEqual(report.trend(dict(before,captured_at=1600,retained_bytes=1000),before)['seconds_to_evidence_limit'],0)

if __name__=='__main__':unittest.main()
