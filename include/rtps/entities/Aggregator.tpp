/*
The MIT License
Copyright (c) 2019 Lehrstuhl Informatik 11 - RWTH Aachen University
Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:
The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.
THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE

This file is part of embeddedRTPS.

Author: i11 - Embedded Software, RWTH Aachen University
*/

#include "rtps/entities/Aggregator.h"
#include "rtps/messages/MessageFactory.h"
#include "rtps/ThreadPool.h"
#include "rtps/utils/Lock.h"
#include "rtps/utils/Log.h"
#include "trace_control.h"
#include <chrono>

#if AGR_VERBOSE && RTPS_GLOBAL_VERBOSE
#include "rtps/utils/printutils.h"
#define AGR_LOG(...) RTPS_LOG("Aggregator", AGR_VERBOSE, __VA_ARGS__)
#else
#define AGR_LOG(...) RTPS_TRACE_LOG_EMIT("Aggregator", __VA_ARGS__)
#endif

namespace rtps {

template <typename NetworkDriver>
DeadlineAggregatorT<NetworkDriver>::DeadlineAggregatorT(AggregatorId_t id){
    m_id = id;
    m_transport = nullptr;
    m_targetLocator.setInvalid();
}

template <typename NetworkDriver>
DeadlineAggregatorT<NetworkDriver>::~DeadlineAggregatorT(){
  //Deregister on exit
  if (mp_threadPool != nullptr) {
    mp_threadPool->removeTimedWorkload(this);
  }
}

template <typename NetworkDriver>
bool DeadlineAggregatorT<NetworkDriver>::init(ThreadPool *threadPool, NetworkDriver &driver) {
    mp_threadPool = threadPool;
    m_transport = &driver;
    AGR_LOG("DeadlineAggregator[%u] initialized\n", static_cast<unsigned>(m_id));
    RTPS_TRACE_ALL_EVENT(aggregator_init, static_cast<uint32_t>(m_id), 0);
    return true;
}

template <typename NetworkDriver>
void DeadlineAggregatorT<NetworkDriver>::newSample(const PacketInfo& packet,
                                                uint32_t deadline,
                                                SequenceNumber_t sn) {
    Lock lock{m_mutex};

    if (!m_assemblyBuffer.buffer.isValid()) {
      m_messageCount = 0;
    }

    if (mp_threadPool == nullptr) {
      AGR_LOG("DeadlineAggregator[%u] newSample: no thread pool, dropping\n",
              static_cast<unsigned>(m_id));
      return;
    }

    const uint32_t sampleSize = static_cast<uint32_t>(packet.buffer.spaceUsed());
    const bool firstSample = !m_assemblyBuffer.buffer.isValid();

    if (firstSample) {
      m_assemblyBuffer.copyTriviallyCopyable(packet);
      if (m_prependHeader) {
        MessageFactory::addHeader(m_assemblyBuffer.buffer, m_headerPrefix);
      }
      PBufWrapper incoming = packet.buffer.deepCopy();
      m_assemblyBuffer.buffer.append(std::move(incoming));
    } else {
      PBufWrapper incoming = packet.buffer.deepCopy();
      m_assemblyBuffer.buffer.append(std::move(incoming));
    }

    ++m_messageCount;

    if (sn != SEQUENCENUMBER_UNKNOWN &&
        (m_maxBufferedSN == SEQUENCENUMBER_UNKNOWN || m_maxBufferedSN < sn)) {
      m_maxBufferedSN = sn;
    }

    m_targetLocator.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
    m_targetLocator.port = packet.destPort;
    m_targetLocator.address = LOCATOR_ADDRESS_INVALID;

    const uint8_t *ipv4 =
        reinterpret_cast<const uint8_t *>(&packet.destAddr.addr);
    m_targetLocator.address[12] = ipv4[0];
    m_targetLocator.address[13] = ipv4[1];
    m_targetLocator.address[14] = ipv4[2];
    m_targetLocator.address[15] = ipv4[3];

    const uint32_t wakeup = rtps::timeNowMs() + deadline;

    mp_threadPool->addTimedWorkload(this, wakeup);

    const uint32_t bufferSize = static_cast<uint32_t>(m_assemblyBuffer.buffer.spaceUsed());
    AGR_LOG("DeadlineAggregator[%u] newSample: sample=%u buf=%u deadline=%u first=%d dest=%u.%u.%u.%u:%u\n",
            static_cast<unsigned>(m_id), sampleSize, bufferSize, deadline,
            firstSample, ipv4[0], ipv4[1], ipv4[2], ipv4[3],
            static_cast<unsigned>(packet.destPort));
    RTPS_TRACE_PERF_EVENT(aggregator_new_sample,
        static_cast<uint32_t>(m_id), 0, deadline, sampleSize, bufferSize);
}

template <typename NetworkDriver>
void DeadlineAggregatorT<NetworkDriver>::progress(){
    Lock lock{m_mutex};

    if (m_transport == nullptr || !m_targetLocator.isValid()) {
      AGR_LOG("DeadlineAggregator[%u] progress: skip (no transport or invalid locator)\n",
              static_cast<unsigned>(m_id));
      RTPS_TRACE_ALL_EVENT(aggregator_skip_flush,
          static_cast<uint32_t>(m_id), 0, 0);
      return;
    }

    if (!m_assemblyBuffer.buffer.isValid()) {
      AGR_LOG("DeadlineAggregator[%u] progress: skip (empty buffer)\n",
              static_cast<unsigned>(m_id));
      RTPS_TRACE_ALL_EVENT(aggregator_skip_flush,
          static_cast<uint32_t>(m_id), 0, 1);
      return;
    }

    m_assemblyBuffer.destAddr = m_targetLocator.getIp4Address();
    m_assemblyBuffer.destPort = static_cast<Ip4Port_t>(m_targetLocator.port);

    const uint32_t packetSize = static_cast<uint32_t>(m_assemblyBuffer.buffer.spaceUsed());
    const uint32_t destAddr = m_targetLocator.getIp4Address().addr;
    const uint8_t *ipv4 = reinterpret_cast<const uint8_t *>(&destAddr);
    AGR_LOG("DeadlineAggregator[%u] flush: size=%u msgs=%u dest=%u.%u.%u.%u:%u\n",
            static_cast<unsigned>(m_id), packetSize,
            static_cast<unsigned>(m_messageCount),
            ipv4[0], ipv4[1], ipv4[2], ipv4[3],
            static_cast<unsigned>(m_assemblyBuffer.destPort));
    RTPS_TRACE_PERF_EVENT(aggregator_flush,
        static_cast<uint32_t>(m_id), 0, packetSize,
        static_cast<uint32_t>(m_messageCount),
        destAddr,
        static_cast<uint16_t>(m_targetLocator.port));

    m_transport->sendPacket(m_assemblyBuffer);

    if (m_flushCallback != nullptr && m_maxBufferedSN != SEQUENCENUMBER_UNKNOWN) {
      m_flushCallback(m_flushCallbackArg, m_maxBufferedSN);
    }

    m_assemblyBuffer.buffer = PBufWrapper();
    m_targetLocator.setInvalid();
    m_messageCount = 0;
    m_maxBufferedSN = SEQUENCENUMBER_UNKNOWN;
}

template <typename NetworkDriver>
AggregatorId_t DeadlineAggregatorT<NetworkDriver>::getId() const {
    return m_id;
}



template <typename NetworkDriver>
PeriodicAggregatorT<NetworkDriver>::PeriodicAggregatorT(AggregatorId_t id){
    m_id = id;
    m_transport = nullptr;
    m_targetLocator.setInvalid();
}

template <typename NetworkDriver>
PeriodicAggregatorT<NetworkDriver>::~PeriodicAggregatorT(){
  if (mp_threadPool != nullptr) {
    mp_threadPool->removeTimedWorkload(this);
  }
}

template <typename NetworkDriver>
bool PeriodicAggregatorT<NetworkDriver>::init(ThreadPool *threadPool, NetworkDriver &driver) {
    mp_threadPool = threadPool;
    m_transport = &driver;
    AGR_LOG("PeriodicAggregator[%u] initialized\n", static_cast<unsigned>(m_id));
    RTPS_TRACE_ALL_EVENT(aggregator_init, static_cast<uint32_t>(m_id), 1);
    return true;
}

template <typename NetworkDriver>
void PeriodicAggregatorT<NetworkDriver>::newSample(const PacketInfo& packet,
                                                  uint32_t period,
                                                  SequenceNumber_t sn) {
    Lock lock{m_mutex};

    if (!m_assemblyBuffer.buffer.isValid()) {
      m_messageCount = 0;
    }

    if (mp_threadPool == nullptr) {
      AGR_LOG("PeriodicAggregator[%u] newSample: no thread pool, dropping\n",
              static_cast<unsigned>(m_id));
      return;
    }

    if(m_periodMs == 0){
      const uint32_t wakeup = rtps::timeNowMs() + period;
      mp_threadPool->addTimedWorkload(this, wakeup);
      AGR_LOG("PeriodicAggregator[%u] first sample, scheduled timer at +%u ms\n",
              static_cast<unsigned>(m_id), period);
    }

    const uint32_t sampleSize = static_cast<uint32_t>(packet.buffer.spaceUsed());
    const bool firstSample = !m_assemblyBuffer.buffer.isValid();

    if (firstSample) {
      m_assemblyBuffer.copyTriviallyCopyable(packet);
      if (m_prependHeader) {
        MessageFactory::addHeader(m_assemblyBuffer.buffer, m_headerPrefix);
      }
      PBufWrapper incoming = packet.buffer.deepCopy();
      m_assemblyBuffer.buffer.append(std::move(incoming));
    } else {
      PBufWrapper incoming = packet.buffer.deepCopy();
      m_assemblyBuffer.buffer.append(std::move(incoming));
    }

    ++m_messageCount;

    if (sn != SEQUENCENUMBER_UNKNOWN &&
        (m_maxBufferedSN == SEQUENCENUMBER_UNKNOWN || m_maxBufferedSN < sn)) {
      m_maxBufferedSN = sn;
    }

    m_targetLocator.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
    m_targetLocator.port = packet.destPort;
    m_targetLocator.address = LOCATOR_ADDRESS_INVALID;

    const uint8_t *ipv4 =
        reinterpret_cast<const uint8_t *>(&packet.destAddr.addr);
    m_targetLocator.address[12] = ipv4[0];
    m_targetLocator.address[13] = ipv4[1];
    m_targetLocator.address[14] = ipv4[2];
    m_targetLocator.address[15] = ipv4[3];

    m_periodMs = period;

    const uint32_t bufferSize = static_cast<uint32_t>(m_assemblyBuffer.buffer.spaceUsed());
    AGR_LOG("PeriodicAggregator[%u] newSample: sample=%u buf=%u period=%u first=%d dest=%u.%u.%u.%u:%u\n",
            static_cast<unsigned>(m_id), sampleSize, bufferSize, period,
            firstSample, ipv4[0], ipv4[1], ipv4[2], ipv4[3],
            static_cast<unsigned>(packet.destPort));
    RTPS_TRACE_PERF_EVENT(aggregator_new_sample,
        static_cast<uint32_t>(m_id), 1, period, sampleSize, bufferSize);
}

template <typename NetworkDriver>
void PeriodicAggregatorT<NetworkDriver>::progress(){
    Lock lock{m_mutex};

    const uint32_t wakeup = rtps::timeNowMs() + m_periodMs;
    mp_threadPool->addTimedWorkload(this, wakeup);

    if (m_transport == nullptr || !m_targetLocator.isValid()) {
      AGR_LOG("PeriodicAggregator[%u] progress: skip (no transport or invalid locator)\n",
              static_cast<unsigned>(m_id));
      RTPS_TRACE_ALL_EVENT(aggregator_skip_flush,
          static_cast<uint32_t>(m_id), 1, 0);
      return;
    }

    if (!m_assemblyBuffer.buffer.isValid()) {
      AGR_LOG("PeriodicAggregator[%u] progress: skip (empty buffer)\n",
              static_cast<unsigned>(m_id));
      RTPS_TRACE_ALL_EVENT(aggregator_skip_flush,
          static_cast<uint32_t>(m_id), 1, 1);
      return;
    }

    m_assemblyBuffer.destAddr = m_targetLocator.getIp4Address();
    m_assemblyBuffer.destPort = static_cast<Ip4Port_t>(m_targetLocator.port);

    const uint32_t packetSize = static_cast<uint32_t>(m_assemblyBuffer.buffer.spaceUsed());
    const uint32_t destAddr = m_targetLocator.getIp4Address().addr;
    const uint8_t *ipv4 = reinterpret_cast<const uint8_t *>(&destAddr);
    AGR_LOG("PeriodicAggregator[%u] flush: size=%u msgs=%u dest=%u.%u.%u.%u:%u period=%u\n",
            static_cast<unsigned>(m_id), packetSize,
            static_cast<unsigned>(m_messageCount),
            ipv4[0], ipv4[1], ipv4[2], ipv4[3],
            static_cast<unsigned>(m_assemblyBuffer.destPort), m_periodMs);
    RTPS_TRACE_PERF_EVENT(aggregator_flush,
        static_cast<uint32_t>(m_id), 1, packetSize,
        static_cast<uint32_t>(m_messageCount),
        destAddr,
        static_cast<uint16_t>(m_targetLocator.port));

    m_transport->sendPacket(m_assemblyBuffer);

    if (m_flushCallback != nullptr && m_maxBufferedSN != SEQUENCENUMBER_UNKNOWN) {
      m_flushCallback(m_flushCallbackArg, m_maxBufferedSN);
    }

    m_assemblyBuffer.buffer = PBufWrapper();
    m_targetLocator.setInvalid();
    m_messageCount = 0;
    m_maxBufferedSN = SEQUENCENUMBER_UNKNOWN;
}

template <typename NetworkDriver>
AggregatorId_t PeriodicAggregatorT<NetworkDriver>::getId() const {
    return m_id;
}
} // namespace rtps
