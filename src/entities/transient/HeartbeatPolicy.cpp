#include <rtps/entities/transient/HeartbeatPolicy.h>
#include <rtps/utils/sysFunctions.h>
#include "trace_control.h"

using namespace rtps;

bool AdaptiveHeartbeatPolicy::shouldSend() {
    const int64_t lastHbMs = m_lastHbSent.toMilliseconds();
    if (lastHbMs == 0) return true;
    return (Time_t::now().toMilliseconds() - lastHbMs) >=
           static_cast<int64_t>(m_currentPeriodMs.load(std::memory_order_relaxed));
}

void AdaptiveHeartbeatPolicy::onNewChange() {
    Time_t now = Time_t::now();
    if (m_lastChangeSeen != TIME_ZERO) {
        int64_t delta = now.toMilliseconds() - m_lastChangeSeen.toMilliseconds();
        if (delta > 0) {
            uint32_t estimated = m_estimatedSamplePeriodMs.load(std::memory_order_relaxed);
            estimated = (estimated == 0)
                ? static_cast<uint32_t>(delta)
                : (estimated * 3 + static_cast<uint32_t>(delta)) / 4;
            m_estimatedSamplePeriodMs.store(estimated, std::memory_order_relaxed);
        }
    }
    m_lastChangeSeen = now;
    adaptTowards();
}

void AdaptiveHeartbeatPolicy::onHeartbeatTransmitted() {
    m_lastHbSent = Time_t::now();
}

void AdaptiveHeartbeatPolicy::onAckNack(bool hadNacks) {
    if (hadNacks) {
        m_currentPeriodMs = Config::SF_WRITER_HB_PERIOD_MS;
    }
}

void ContinuityHeartbeatPolicy::transition(ContinuityMode_t to) {
    const auto from = m_mode.load(std::memory_order_relaxed);
    if (from == to) return;
    m_mode.store(to, std::memory_order_relaxed);
    RTPS_TRACE_ALL_EVENT(heartbeat_continuity_state,
        0,
        static_cast<int>(from),
        static_cast<int>(to));
}

void ContinuityHeartbeatPolicy::pushInterval(uint32_t deltaMs) {
    m_intervals[m_intervalHead] = deltaMs;
    m_intervalHead = static_cast<uint8_t>((m_intervalHead + 1) % RateLock::WINDOW_SIZE);
    if (m_intervalCount < RateLock::WINDOW_SIZE) ++m_intervalCount;
}

void ContinuityHeartbeatPolicy::resetIntervalBuffer() {
    m_intervalCount = 0;
    m_intervalHead = 0;
}

bool ContinuityHeartbeatPolicy::varianceBelowThreshold(uint32_t &outMeanMs) const {
    if (m_intervalCount < RateLock::MIN_REQUIRED) return false;

    uint64_t sum = 0;
    for (uint8_t k = 0; k < RateLock::MIN_REQUIRED; ++k) {
        sum += m_intervals[RateLock::ringIndex(m_intervalHead, k)];
    }
    const uint32_t meanMs = static_cast<uint32_t>(sum / RateLock::MIN_REQUIRED);
    outMeanMs = meanMs;

    uint64_t varSum = 0;
    for (uint8_t k = 0; k < RateLock::MIN_REQUIRED; ++k) {
        const uint32_t s = m_intervals[RateLock::ringIndex(m_intervalHead, k)];
        const int32_t diff = static_cast<int32_t>(s) - static_cast<int32_t>(meanMs);
        varSum += static_cast<uint64_t>(static_cast<int64_t>(diff) * diff);
    }
    return (varSum / RateLock::MIN_REQUIRED) < RateLock::VARIANCE_THRESH_MS2;
}

uint32_t ContinuityHeartbeatPolicy::computeMeanMs() const {
    if (m_intervalCount == 0) return 0;
    uint64_t sum = 0;
    for (uint8_t i = 0; i < m_intervalCount; ++i) sum += m_intervals[i];
    return static_cast<uint32_t>(sum / m_intervalCount);
}

bool ContinuityHeartbeatPolicy::periodElapsed(int64_t refMs) const {
    if (refMs <= 0) return false;
    return (Time_t::now().toMilliseconds() - refMs) >=
           static_cast<int64_t>(m_currentPeriodMs.load(std::memory_order_relaxed));
}

void ContinuityHeartbeatPolicy::evaluateMode() {
    uint32_t meanMs = 0;
    if (m_intervalCount >= RateLock::MIN_REQUIRED &&
        varianceBelowThreshold(meanMs) && meanMs > 0) {
        transition(ContinuityMode_t::IMPLICIT);
        m_currentPeriodMs.store(HB_IMPLICIT_PERIOD_MS, std::memory_order_relaxed);
        return;
    }

    meanMs = computeMeanMs();
    if (meanMs > 0) {
        m_currentPeriodMs.store(clampPeriod(meanMs * HB_TARGET_MESSAGES_PER_HB),
                                std::memory_order_relaxed);
    }
    transition(ContinuityMode_t::EXPLICIT);
}

bool ContinuityHeartbeatPolicy::shouldSend() {
    const int64_t lastHbMs = m_lastHbSent.toMilliseconds();
    if (lastHbMs == 0) return true;
    return periodElapsed(lastHbMs);
}

void ContinuityHeartbeatPolicy::onNewChange() {
    const Time_t now = Time_t::now();

    if (m_lastChangeSeen != TIME_ZERO) {
        const int64_t delta = now.toMilliseconds() - m_lastChangeSeen.toMilliseconds();
        if (delta > 0) pushInterval(static_cast<uint32_t>(delta));
    }
    m_lastChangeSeen = now;

    evaluateMode();
}

void ContinuityHeartbeatPolicy::onHeartbeatTransmitted() {
    m_lastHbSent = Time_t::now();
}

void ContinuityHeartbeatPolicy::onAckNack(bool hadNacks) {
    onAckNack(hadNacks, false);
}

void ContinuityHeartbeatPolicy::onAckNack(bool hadNacks, bool allAcknowledged) {
    if (hadNacks) {
        if (m_consecutiveNackCount < 0xFF) ++m_consecutiveNackCount;

        if (m_consecutiveNackCount >= N_CONSECUTIVE_NACK_RESET) {
            transition(ContinuityMode_t::ACQUIRE);
            resetIntervalBuffer();
            m_currentPeriodMs.store(Config::SF_WRITER_HB_PERIOD_MS, std::memory_order_relaxed);
            return;
        }

        const uint32_t cur = m_currentPeriodMs.load(std::memory_order_relaxed);
        const uint32_t halved = clampPeriod(cur / 2);
        m_currentPeriodMs.store(halved, std::memory_order_relaxed);
        transition(ContinuityMode_t::EXPLICIT);
        return;
    }

   
    m_consecutiveNackCount = 0;

    if (allAcknowledged) {
        return;
    }

    evaluateMode();
}
