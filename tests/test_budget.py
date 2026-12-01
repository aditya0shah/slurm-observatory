import unittest
from collect import parse_account_budget, parse_budget_usage, money_cents


class BudgetTests(unittest.TestCase):
    def test_account_limit_is_not_an_individual_limit(self):
        output = '''account,user,budget_start,budget_end,budget_type,budget_usd,usage_usd,enforce
weirdlab,alice,2026-10-26,2026-11-25,monthly,100,80,true
otherlab,ALL,2026-10-26,2026-11-25,monthly,500,400,true
weirdlab,ALL,2026-10-26,2026-11-25,monthly,1200.00,900.01,false
'''
        budget = parse_account_budget(output, 'weirdlab')
        self.assertEqual(budget['limit_cents'], 120000)
        self.assertEqual(budget['used_cents'], 90001)
        self.assertFalse(budget['enforced'])
        self.assertEqual(money_cents('$1,234.56'), 123456)

    def test_usage_ranking_and_period(self):
        output = '''Current Billing Cycle TOTAL Usage: 1000 GPU hours, $900.01
│ Usage User Breakdown (2026-10-26 to 2026-11-23) │
│ USER │ JOBS │ COST (USD) │
│ alice │ 2 │ $100.01 │
│ bob │ 20 │ $800.00 │
│ Budget Usage Summary │
│ weirdlab │ 900.01 / 1200 │ 75% │ monthly │ 2026-11-25 │ false │'''
        report = parse_budget_usage(output, None)
        self.assertEqual(report['period_start'], '2026-10-26')
        self.assertEqual(report['period_end'], '2026-11-23')
        self.assertEqual(report['spent_cents'], 90001)
        self.assertEqual([m['user'] for m in report['members']], ['bob', 'alice'])
        self.assertEqual(report['members'][0]['jobs'], 20)
        with self.assertRaises(ValueError):
            parse_budget_usage('no usage report available', None)


    def test_member_breakdown_with_cpu_and_gpu_hour_columns(self):
        output = 'Current Billing Cycle TOTAL Usage: 100 GPU hours, $30.01\n│ Usage User Breakdown (2026-11-26 to 2026-11-30) │\n│ USER │ JOBS │ EXCESS CPU HRS │ BILLABLE GPU HRS │ COST (USD) │\n│ alice │ 3 │ 12.25 │ 20.00 │ $10.01 │\n│ bob │ 7 │ 0.00 │ 40.00 │ $20.00 │\n│ Budget Usage Summary │'
        report = parse_budget_usage(output, None)
        self.assertEqual([m['user'] for m in report['members']], ['bob', 'alice'])
        self.assertEqual(report['members'][0]['cost_cents'], 2000)
        self.assertEqual(report['members'][1]['jobs'], 3)

    def test_positive_spending_cannot_silently_become_empty(self):
        output = 'Current Billing Cycle TOTAL Usage: 100 GPU hours, $30.01\n│ Usage User Breakdown (2026-11-26 to 2026-11-30) │\n│ USER │ JOBS │ COST (USD) │'
        with self.assertRaisesRegex(ValueError, 'no readable member breakdown'):
            parse_budget_usage(output, None)
