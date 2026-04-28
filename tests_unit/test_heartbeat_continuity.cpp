#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <thread>

#include "rtps/entities/transient/HeartbeatPolicy.h"
#include "rtps/entities/transient/AckNackPolicy.h"
#include "rtps/entities/transient/RateLockConstants.h"
#include "rtps/common/types.h"
#include "rtps/config.h"
#include "rtps/utils/sysFunctions.h"

using namespace rtps;

namespace {

// Need MIN_REQUIRED+1 calls; the first has no previous timestampvoid drive_to_implicit(ContinuityHeartbeatPolicy &pol, uint32_t samplePeriodMs) {
    pol.onHeartbeatTransmitted();
    for (uint32_t i = 0; i < RateLock::MIN_REQUIRED + 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(samplePeriodMs));
        pol.onNewChange();
    }
    assert(pol.getContinuityState() == static_cast<int>(ContinuityMode_t::IMPLICIT) &&
           "Expected IMPLICIT after enough uniform samples");
}

void test_uniform_traffic_implicit() {
    std::printf("  test_uniform_traffic_implicit...");

    ContinuityHeartbeatPolicy pol;
    const uint32_t samplePeriodMs = 20;
    drive_to_implicit(pol, samplePeriodMs);

    const uint32_t period = pol.getCurrentPeriodMs();
    assert(period == 2000 &&
           "IMPLICIT period should be HB_IMPLICIT_PERIOD_MS (2000 ms)");

    std::printf(" PASS\n");
}

void test_irregular_traffic_explicit() {
    std::printf("  test_irregular_traffic_explicit...");

    ContinuityHeartbeatPolicy pol;
    pol.onHeartbeatTransmitted();

    const uint32_t intervals[] = {10, 200, 10, 200, 10, 200};
    for (uint32_t i = 0; i < 6; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(intervals[i]));
        pol.onNewChange();
    }

    assert(pol.getContinuityState() == static_cast<int>(ContinuityMode_t::EXPLICIT) &&
           "Should be in EXPLICIT with irregular traffic");

    std::printf(" PASS\n");
}

void test_nack_soft_then_hard_reset() {
    std::printf("  test_nack_soft_then_hard_reset...");

    ContinuityHeartbeatPolicy pol;
    const uint32_t samplePeriodMs = 10;
    drive_to_implicit(pol, samplePeriodMs);
    const uint32_t implicitPeriod = pol.getCurrentPeriodMs();

    pol.onAckNack(true, false);
    assert(pol.getContinuityState() != static_cast<int>(ContinuityMode_t::ACQUIRE) &&
           "Single NACK should not reset to ACQUIRE");
    assert(pol.getCurrentPeriodMs() <= implicitPeriod / 2 + 1 &&
           "Single NACK should roughly halve the current period");

    pol.onAckNack(true, false);
    assert(pol.getContinuityState() != static_cast<int>(ContinuityMode_t::ACQUIRE) &&
           "Two NACKs should not yet reset to ACQUIRE");

    pol.onAckNack(true, false);
    assert(pol.getContinuityState() == static_cast<int>(ContinuityMode_t::ACQUIRE) &&
           "Third consecutive NACK should reset to ACQUIRE");

    for (uint32_t i = 0; i < RateLock::MIN_REQUIRED + 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(samplePeriodMs));
        pol.onNewChange();
    }
    assert(pol.getContinuityState() == static_cast<int>(ContinuityMode_t::IMPLICIT) &&
           "Should reach IMPLICIT after enough fresh uniform samples");

    std::printf(" PASS\n");
}

void test_nack_counter_cleared_by_clean_round() {
    std::printf("  test_nack_counter_cleared_by_clean_round...");

    ContinuityHeartbeatPolicy pol;
    drive_to_implicit(pol, 10);

    pol.onAckNack(true, false);
    pol.onAckNack(true, false);
    pol.onAckNack(false, false);

    pol.onAckNack(true, false);
    pol.onAckNack(true, false);
    assert(pol.getContinuityState() != static_cast<int>(ContinuityMode_t::ACQUIRE) &&
           "Clean round must have cleared the consecutive-NACK counter");

    std::printf(" PASS\n");
}

void test_all_acknowledged_preserves_implicit() {
    std::printf("  test_all_acknowledged_preserves_implicit...");

    ContinuityHeartbeatPolicy pol;
    drive_to_implicit(pol, 10);
    const uint32_t period_before = pol.getCurrentPeriodMs();

    pol.onAckNack(false, true);
    assert(pol.getContinuityState() == static_cast<int>(ContinuityMode_t::IMPLICIT) &&
           "allAcknowledged in IMPLICIT should preserve IMPLICIT");
    assert(pol.getCurrentPeriodMs() == period_before &&
           "allAcknowledged must not shorten the period");

    std::printf(" PASS\n");
}

void test_first_send_guard() {
    std::printf("  test_first_send_guard...");

    ContinuityHeartbeatPolicy pol;
    assert(pol.shouldSend() && "First shouldSend must return true");

    std::printf(" PASS\n");
}

void test_sporadic_sending() {
    std::printf("  test_sporadic_sending...");

    ContinuityHeartbeatPolicy pol;
    pol.onHeartbeatTransmitted();

    const uint32_t intervals[] = {5, 80, 10, 150, 30, 200, 8, 120};
    for (uint32_t i = 0; i < 8; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(intervals[i]));
        pol.onNewChange();
    }

    assert(pol.getContinuityState() == static_cast<int>(ContinuityMode_t::EXPLICIT) &&
           "Sporadic traffic should result in EXPLICIT mode");

    std::printf(" PASS\n");
}

// 12 samples > WINDOW_SIZE=8, so the ring wrapsvoid test_window_wrap_stays_locked() {
    std::printf("  test_window_wrap_stays_locked...");

    ContinuityHeartbeatPolicy pol;
    pol.onHeartbeatTransmitted();
    for (uint32_t i = 0; i < 12; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        pol.onNewChange();
    }
    assert(pol.getContinuityState() == static_cast<int>(ContinuityMode_t::IMPLICIT) &&
           "After 12 uniform samples (wrapping the ring) should still be IMPLICIT");

    std::printf(" PASS\n");
}

void test_acknack_always_responds() {
    std::printf("  test_acknack_always_responds...");

    AckNackPolicy pol;

    pol.onHeartbeat(0);
    assert(pol.shouldSendAckNack() && "Should always ACK on heartbeat");

    pol.onHeartbeat(3);
    assert(pol.shouldSendAckNack() && "Should always ACK on heartbeat with missing");

    pol.onDataReceived();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    pol.onHeartbeat(0);
    assert(pol.shouldSendAckNack() && "Should always ACK regardless of timing");

    std::printf(" PASS\n");
}

void test_acknack_no_proactive_while_unlocked() {
    std::printf("  test_acknack_no_proactive_while_unlocked...");

    AckNackPolicy pol;

    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    pol.onDataReceived();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    pol.onDataReceived();
    assert(!pol.isLocked() && "Should not be locked with only 1 interval");
    assert(!pol.shouldSendProactiveAckNack() &&
           "Unlocked policy must never fire proactive");

    std::printf(" PASS\n");
}

void test_acknack_locks_on_stable_stream() {
    std::printf("  test_acknack_locks_on_stable_stream...");

    AckNackPolicy pol;
    for (uint32_t i = 0; i < RateLock::MIN_REQUIRED + 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        pol.onDataReceived();
    }
    assert(pol.isLocked() && "Should lock onto stable 10 ms stream");
    assert(pol.lockedMeanMs() >= 8 && pol.lockedMeanMs() <= 14 &&
           "Locked mean should be around 10 ms");

    std::printf(" PASS\n");
}

void test_acknack_proactive_on_violation_alone() {
    std::printf("  test_acknack_proactive_on_violation_alone...");

    AckNackPolicy pol;
    for (uint32_t i = 0; i < RateLock::MIN_REQUIRED + 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        pol.onDataReceived();
    }
    assert(pol.isLocked());

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    pol.onDataReceived();
    assert(pol.shouldSendProactiveAckNack() &&
           "Locked policy must fire proactive on delta > mean * VIOLATION_FACTOR");

    std::printf(" PASS\n");
}

void test_acknack_hb_hint_fast_lock() {
    std::printf("  test_acknack_hb_hint_fast_lock...");

    AckNackPolicy pol;

    pol.onHeartbeat(0);
    std::this_thread::sleep_for(
        std::chrono::milliseconds(RateLock::IMPLICIT_HB_HINT_MS + 50));
    pol.onHeartbeat(0);

    for (uint32_t i = 0; i < RateLock::MIN_REQUIRED_HINTED + 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        pol.onDataReceived();
    }
    assert(pol.isLocked() &&
           "With IMPLICIT HB hint, MIN_REQUIRED_HINTED samples must be enough to lock");

    std::printf(" PASS\n");
}

} // anonymous namespace

int main() {
    std::printf("=== Heartbeat & AckNack Policy Tests ===\n");

    test_uniform_traffic_implicit();
    test_irregular_traffic_explicit();
    test_nack_soft_then_hard_reset();
    test_nack_counter_cleared_by_clean_round();
    test_all_acknowledged_preserves_implicit();
    test_first_send_guard();
    test_sporadic_sending();
    test_window_wrap_stays_locked();
    test_acknack_always_responds();
    test_acknack_no_proactive_while_unlocked();
    test_acknack_locks_on_stable_stream();
    test_acknack_proactive_on_violation_alone();
    test_acknack_hb_hint_fast_lock();

    std::printf("=== All tests passed ===\n");
    return 0;
}
