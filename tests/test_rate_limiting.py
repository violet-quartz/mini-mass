import unittest

from gateway.rate_limiting import (
    QuotaRejection,
    QuotaReservation,
    TenantQuotaNotConfiguredError,
    TenantRateLimiter,
)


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
        self.assertIsInstance(reservation, QuotaReservation)
        return reservation

    def assert_balances(self, rpm, tpm):
        self.assertAlmostEqual(self.buckets.rpm_bucket.tokens, rpm)
        self.assertAlmostEqual(self.buckets.tpm_bucket.tokens, tpm)

    def test_insufficient_tpm_leaves_both_balances_unchanged(self):
        self.reserve(500)
        self.assert_balances(3, 100)
        self.assertIsInstance(self.admit(101), QuotaRejection)
        self.assert_balances(3, 100)

    def test_refill_after_30_seconds_is_capped_at_capacity(self):
        for _ in range(3):
            self.reserve(150)
        self.assert_balances(1, 150)

        # Oversized requests trigger lazy refill without spending either balance.
        self.now += 30
        self.assertIsInstance(self.admit(601), QuotaRejection)
        self.assert_balances(3, 450)
        self.now += 30
        self.assertIsInstance(self.admit(601), QuotaRejection)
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
        self.assertAlmostEqual(self.buckets.tpm_bucket.tokens, 550)

        # The next admission must not reuse the idle time to erase the charge.
        self.assertIsInstance(self.admit(551), QuotaRejection)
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

    def test_exact_capacity_is_allowed(self):
        self.reserve(600)
        self.assert_balances(3, 0)

    def test_both_exhausted_wait_for_slower_bucket(self):
        for _ in range(4):
            self.reserve(150)
        for tokens, bucket, delay in [(10, "rpm", 15), (301, "tpm", 31)]:
            with self.subTest(tokens=tokens):
                rejection = self.admit(tokens)
                self.assertEqual(rejection.quota_type, bucket)
                self.assertEqual(rejection.retry_after, delay)
                self.assertEqual({bucket, rejection.also_limited_by}, {"rpm", "tpm"})
                self.assert_balances(0, 0)
        self.now += 31
        self.reserve(301)

    def test_only_rpm_exhausted(self):
        for _ in range(4):
            self.reserve(10)
        self.assert_balances(0, 560)
        rejection = self.admit(10)
        self.assertIsInstance(rejection, QuotaRejection)
        self.assertEqual(rejection.quota_type, "rpm")
        self.assertIsNone(rejection.also_limited_by)
        self.assertEqual(rejection.retry_after, 15)
        self.assert_balances(0, 560)

    def test_oversized_request_is_not_retryable_and_spends_nothing(self):
        self.reserve(100)
        rejection = self.admit(601)
        self.assertIsInstance(rejection, QuotaRejection)
        self.assertEqual(rejection.quota_type, "tpm")
        self.assertIsNone(rejection.retry_after)
        self.assert_balances(3, 500)

    def test_unconfigured_tenant_raises_configuration_error(self):
        with self.assertRaises(TenantQuotaNotConfiguredError):
            self.limiter.admission("unknown", 10)
        self.assert_balances(4, 600)
