import unittest

from gateway.rate_limiting import TenantRateLimiter


class TenantRateLimiterTests(unittest.TestCase):
    def setUp(self):
        self.now = 1000.0
        self.tenant = "tenant_01"
        self.limiter = TenantRateLimiter(
            {self.tenant: {"rpm": 4, "tpm": 600}}, clock=lambda: self.now
        )
        self.buckets = self.limiter.limiters[self.tenant]

    def admit(self, tokens):
        return self.limiter.admission(self.tenant, tokens)

    def reserve(self, tokens):
        reservation = self.admit(tokens)
        self.assertIsNotNone(reservation)
        return reservation

    def assert_balances(self, rpm, tpm):
        self.assertEqual(self.buckets.rpm_bucket.tokens, rpm)
        self.assertEqual(self.buckets.tpm_bucket.tokens, tpm)

    def test_insufficient_tpm_leaves_both_balances_unchanged(self):
        self.reserve(500)
        self.assert_balances(3, 100)
        self.assertIsNone(self.admit(101))
        self.assert_balances(3, 100)

    def test_refill_after_30_seconds_is_capped_at_capacity(self):
        for _ in range(3):
            self.reserve(150)
        self.assert_balances(1, 150)

        # Oversized requests trigger lazy refill without spending either balance.
        self.now += 30
        self.assertIsNone(self.admit(601))
        self.assert_balances(3, 450)
        self.now += 30
        self.assertIsNone(self.admit(601))
        self.assert_balances(4, 600)

    def test_upstream_not_accepted_refunds_only_tpm(self):
        reservation = self.reserve(200)
        self.assert_balances(3, 400)
        reservation.settlement()
        self.assert_balances(3, 600)

    def test_lower_actual_usage_refunds_difference(self):
        reservation = self.reserve(200)
        reservation.upstream_accepted = True
        reservation.actual_tokens = 80
        reservation.settlement()
        self.assert_balances(3, 520)

    def test_idle_bucket_refills_before_charging_overage(self):
        reservation = self.reserve(200)
        reservation.upstream_accepted = True
        reservation.actual_tokens = 250
        self.now += 3600
        reservation.settlement()
        self.assertEqual(self.buckets.tpm_bucket.tokens, 550)

        # The next admission must not reuse the idle time to erase the charge.
        self.assertIsNone(self.admit(551))
        self.assert_balances(4, 550)

    def test_second_settlement_has_no_effect(self):
        reservation = self.reserve(200)
        reservation.upstream_accepted = True
        reservation.actual_tokens = 150
        reservation.settlement()
        self.assert_balances(3, 450)
        self.now += 1
        reservation.settlement()
        self.assert_balances(3, 450)
