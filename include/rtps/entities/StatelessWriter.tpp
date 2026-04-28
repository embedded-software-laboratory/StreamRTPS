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

#include <rtps/entities/ReaderProxy.h>

#include "rtps/ThreadPool.h"
#include "rtps/communication/UdpDriver.h"
#include "rtps/messages/MessageFactory.h"
#include "rtps/storages/PBufWrapper.h"
#include "rtps/utils/EventId.h"
#include "rtps/utils/Log.h"
#include "rtps/utils/udpUtils.h"
#include "trace_control.h"

using rtps::CacheChange;
using rtps::SequenceNumber_t;
using rtps::StatelessWriterT;

#if SLW_VERBOSE && RTPS_GLOBAL_VERBOSE
#include "rtps/utils/printutils.h"
#define SLW_LOG(...) RTPS_LOG("StatelessWriter", SLW_VERBOSE, __VA_ARGS__)
#else
#define SLW_LOG(...) RTPS_TRACE_LOG_EMIT("StatelessWriter", __VA_ARGS__)
#endif

template <class NetworkDriver>
StatelessWriterT<NetworkDriver>::~StatelessWriterT() {
  //  if(sys_mutex_valid(&m_mutex)){
  // 
  // mutex_free(&m_mutex);
  //  }
}

template <typename NetworkDriver>
bool StatelessWriterT<NetworkDriver>::init(TopicData attributes,
                                           TopicKind_t topicKind,
                                           ThreadPool *threadPool,
                                           NetworkDriver &driver,
                                           bool enfUnicast,
                                           const FeatureQOS &qos) {
  if (mutex_new(&m_mutex) != EMB_ERR_OK) {
#if SLW_VERBOSE
    SLW_LOG("Failed to create mutex \n");
#endif
    return false;
  }

  m_attributes = attributes;
  m_attributes.stream_support = qos.supportStreams ? 1 : 0;
  m_attributes.aggregation_support =
      (qos.supportStreams && qos.supportAggregation) ? 1 : 0;
  m_attributes.heartbeatAggregation = qos.heartbeatAggregation;
  m_packetInfo.srcPort = attributes.unicastLocator.port;
  m_topicKind = topicKind;
  mp_threadPool = threadPool;
  m_transport = &driver;
  m_enforceUnicast = enfUnicast;
  m_activeStream = qos.supportStreams;

  m_is_initialized_ = true;
  return true;
}

template <class NetworkDriver>
bool StatelessWriterT<NetworkDriver>::addNewMatchedReader(
    const ReaderProxy &newProxy, const StreamId_t sid, const StreamHeaderFormat_t fmt) {
#if SLW_VERBOSE && RTPS_GLOBAL_VERBOSE
  SLW_LOG("New reader added topic=%s reader_key0=%u",
          &this->m_attributes.topicName[0],
          newProxy.remoteReaderGuid.entityId.entityKey[0]);
#endif
  bool success;
  {
    Lock l(memPoolMutex);
    // Early de-duplication: avoid multiple ReaderProxy entries for the same
    // remote reader GUID
    for (auto &proxy : m_proxies) {
      if (proxy.remoteReaderGuid == newProxy.remoteReaderGuid) {
        SLW_LOG("Discarding ReaderProxy topic=%s reader_key0=%u, already known",
                &this->m_attributes.topicName[0],
                newProxy.remoteReaderGuid.entityId.entityKey[0]);
        return false;
      }
    }

    ReaderProxy proxy = newProxy;
    proxy.streamId = sid;
    proxy.streamHeaderFormat = fmt;
    success = m_proxies.add(proxy);
  }
  if (!m_enforceUnicast) {
    manageSendOptions();
  }
  return success;
}

template <class NetworkDriver>
void StatelessWriterT<NetworkDriver>::manageSendOptions() {
  SLW_LOG("Search for Multicast Partners!\n");
  Lock l(memPoolMutex);

  // Reset all flags to a clean state before recalculating, so that stale
  // flags from a previous call do not affect the pairing outcome
  for (auto &proxy : m_proxies) {
    proxy.suppressUnicast = false;
    proxy.useMulticast = false;
    proxy.unknown_eid = false;
  }

  for (auto &proxy : m_proxies) {
    if (proxy.remoteMulticastLocator.kind ==
        LocatorKind_t::LOCATOR_KIND_INVALID) {
      proxy.suppressUnicast = false;
      proxy.useMulticast = false;
    } else {
      bool found = false;
      for (auto &avproxy : m_proxies) {
        if (avproxy.remoteMulticastLocator.kind ==
                LocatorKind_t::LOCATOR_KIND_UDPv4 &&
            avproxy.remoteMulticastLocator.getIp4Address().addr ==
                proxy.remoteMulticastLocator.getIp4Address().addr &&
            avproxy.remoteLocator.getIp4Address().addr !=
                proxy.remoteLocator.getIp4Address().addr) {
          if (avproxy.suppressUnicast == false) {
            avproxy.useMulticast = false;
            avproxy.suppressUnicast = true;
            proxy.useMulticast = true;
            proxy.suppressUnicast = true;
            SLW_LOG("Found Multicast Partner!\n");
            if (avproxy.remoteReaderGuid.entityId !=
                proxy.remoteReaderGuid.entityId) {
              proxy.unknown_eid = true;
              SLW_LOG("Found different EntityIds, using UNKNOWN_ENTITYID\n");
            }
          }
          found = true;
        }
      }
      if (!found) {
        proxy.useMulticast = false;
        proxy.suppressUnicast = false;
      }
    }
  }
}

template <class NetworkDriver>
void StatelessWriterT<NetworkDriver>::resetSendOptions() {
  {
    Lock l(memPoolMutex);
    for (auto &proxy : m_proxies) {
      proxy.suppressUnicast = false;
      proxy.useMulticast = false;
      proxy.unknown_eid = false;
    }
  }
  manageSendOptions();
}

template <class NetworkDriver>
void StatelessWriterT<NetworkDriver>::removeReader(const Guid_t &guid) {
  //Lock lock(m_mutex); necessary?
  auto isElementToRemove = [&](const ReaderProxy &proxy) {
    return proxy.remoteReaderGuid == guid;
  };
  auto thunk = [](void *arg, const ReaderProxy &value) {
    return (*static_cast<decltype(isElementToRemove) *>(arg))(value);
  };

  {
    Lock l(memPoolMutex);
    m_proxies.remove(thunk, &isElementToRemove);
  }
  resetSendOptions();
}

template <class NetworkDriver>
void StatelessWriterT<NetworkDriver>::removeReaderOfParticipant(
    const GuidPrefix_t &guidPrefix) {
  // Lock lock(m_mutex); necessary?
  auto isElementToRemove = [&](const ReaderProxy &proxy) {
    return proxy.remoteReaderGuid.prefix == guidPrefix;
  };
  auto thunk = [](void *arg, const ReaderProxy &value) {
    return (*static_cast<decltype(isElementToRemove) *>(arg))(value);
  };

  {
    Lock l(memPoolMutex);
    m_proxies.remove(thunk, &isElementToRemove);
  }
  resetSendOptions();
}

template <typename NetworkDriver>
const CacheChange *StatelessWriterT<NetworkDriver>::newChange(
    rtps::ChangeKind_t kind, const uint8_t *data, DataSize_t size) {
  const EventId_t eventId = generateEventId();
  RTPS_LOG("StatelessWriter", SLW_VERBOSE,
           "newChange kind=%d size=%u eventId=%lu",
           static_cast<int>(kind), static_cast<unsigned>(size),
           static_cast<unsigned long>(eventId));
  RTPS_TRACE_PERF_EVENT(writer_new_change, eventId, "StatelessWriter",
                        m_attributes.endpointGuid.entityId.entityKey[0],
                        static_cast<int>(kind), static_cast<uint32_t>(size), 0,
                        0);
  
  if (isIrrelevant(kind)) {
    RTPS_LOG("StatelessWriter", SLW_VERBOSE, "newChange ignored by kind");
    return nullptr;
  }
  Lock lock(m_mutex);

  if (m_history.isFull()) {
    SequenceNumber_t newMin = ++SequenceNumber_t(m_history.getSeqNumMin());
    if (m_nextSequenceNumberToSend < newMin) {
      m_nextSequenceNumberToSend =
          newMin; // Make sure we have the correct sn to send
    }
  }

  auto *result = m_history.addChange(data, size, eventId);
  if (mp_threadPool != nullptr) {
    mp_threadPool->addWorkload(this);
  }

  SLW_LOG("Adding new data.\n");
  
  if (result != nullptr) {
    RTPS_TRACE_PERF_EVENT(
        writer_new_change, eventId, "StatelessWriter",
        m_attributes.endpointGuid.entityId.entityKey[0], static_cast<int>(kind),
        static_cast<uint32_t>(size), result->sequenceNumber.high,
        result->sequenceNumber.low);
  }
  
  return result;
}

template <typename NetworkDriver>
void StatelessWriterT<NetworkDriver>::setAllChangesToUnsent() {
  Lock lock(m_mutex);

  m_nextSequenceNumberToSend = m_history.getSeqNumMin();

  if (mp_threadPool != nullptr) {
    mp_threadPool->addWorkload(this);
  }
}

template <typename NetworkDriver>
void StatelessWriterT<NetworkDriver>::onNewAckNack(
    const SubmessageAckNack & /*msg*/, const GuidPrefix_t &/*sourceGuidPrefix*/) {
  // Too lazy to respond
}

template <typename NetworkDriver>
bool StatelessWriterT<NetworkDriver>::isIrrelevant(ChangeKind_t kind) const {
  return kind != ChangeKind_t::ALIVE;
}

template <typename NetworkDriver>
void StatelessWriterT<NetworkDriver>::progress() {
  // TODO smarter packaging e.g. by creating MessageStruct and serialize after
  // adjusting values Reusing the pbuf is not possible. See
  // https://www.nongnu.org/lwip/2_1_x/raw_api.html (Zero-Copy MACs)

  Lock l(memPoolMutex);
  
  RTPS_TRACE_ALL_EVENT(writer_progress_start, "StatelessWriter",
                       m_attributes.endpointGuid.entityId.entityKey[0],
                       m_proxies.getNumElements());
  
  if (m_proxies.getNumElements() == 0) {
    SLW_LOG("No Proxy!\n");
  }

  // Snap-forward: advance m_nextSequenceNumberToSend to the history
  // minimum when it lags behind (e.g. after history buffer overflow
  // drops the oldest entry past the current send pointer)
  {
    Lock lock(m_mutex);
    if (!m_history.isEmpty()) {
      const SequenceNumber_t histMin = m_history.getSeqNumMin();
      if (m_nextSequenceNumberToSend < histMin) {
        m_nextSequenceNumberToSend = histMin;
      }
    }
  }

  for (const auto &proxy : m_proxies) {

    SLW_LOG("Progess.\n");
    // Do nothing, if someone else sends for me... (Multicast)
    if (proxy.useMulticast || !proxy.suppressUnicast || m_enforceUnicast) {
      PacketInfo info;
      info.srcPort = m_packetInfo.srcPort;

      {
        Lock lock(m_mutex);
        const CacheChange *next =
            m_history.getChangeBySN(m_nextSequenceNumberToSend);
        if (next == nullptr) {
          SLW_LOG("Couldn't get a new CacheChange with SN "
                  "(%i,%i)\n",
                  m_nextSequenceNumberToSend.high,
                  m_nextSequenceNumberToSend.low);
          return;
        } else {
          SLW_LOG("Sending change with SN (%i,%i)\n",
                  m_nextSequenceNumberToSend.high,
                  m_nextSequenceNumberToSend.low);
        }
        info.eventId = next->eventId;

        // Set EntityId to UNKNOWN if using multicast, because there might be
        // different ones..        // TODOOLD mybe enhance by using UNKNOWN only if ids are really different
        if (m_activeStream) {
           
          const StreamId_t streamId =
              (proxy.streamId == INVALID_STREAM_ID) ? 0 : proxy.streamId;
          SLW_LOG("Sending using stream path streamID=%u fmt=%u\n",
                  static_cast<unsigned>(streamId),
                  static_cast<unsigned>(proxy.streamHeaderFormat));

          switch (proxy.streamHeaderFormat) {
          case StreamHeaderFormat_t::SIMPLE:
            MessageFactory::addSimpleStreamHeader(info.buffer, streamId);
            break;
          case StreamHeaderFormat_t::AGGREGATED:
            MessageFactory::addStreamHeader(info.buffer, streamId,
                                            next->data.spaceUsed());
            break;
          case StreamHeaderFormat_t::RELIABLE:
            MessageFactory::addReliableStreamHeader(info.buffer, streamId,
                                                    next->data.spaceUsed(),
                                                    next->sequenceNumber);
            break;
          }
          if (next->data.isValid()) {
            PBufWrapper shallowCopy = next->data;
            info.buffer.append(std::move(shallowCopy));
          }
        } else {
          MessageFactory::addHeader(info.buffer, m_attributes.endpointGuid.prefix);
          MessageFactory::addSubMessageTimeStamp(info.buffer);
          SLW_LOG("Sending using regular RTPS message path\n");
          EntityId_t reid;
          if (proxy.useMulticast && !m_enforceUnicast && proxy.unknown_eid) {
            reid = ENTITYID_UNKNOWN;
          } else {
            reid = proxy.remoteReaderGuid.entityId;
          }

          // Extract GUID prefix for tracing
          uint64_t guid_prefix_high = 0;
          uint64_t guid_prefix_low = 0;
          for (uint16_t i = 0; i < 8 && i < proxy.remoteReaderGuid.prefix.id.size(); i++) {
            guid_prefix_high |= (static_cast<uint64_t>(proxy.remoteReaderGuid.prefix.id[i]) << (i * 8));
          }
          for (uint16_t i = 8; i < 12 && i < proxy.remoteReaderGuid.prefix.id.size(); i++) {
            guid_prefix_low |= (static_cast<uint64_t>(proxy.remoteReaderGuid.prefix.id[i]) << ((i - 8) * 8));
          }

          RTPS_TRACE_PERF_EVENT(
              writer_send_to_proxy, next->eventId,
              m_attributes.endpointGuid.entityId.entityKey[0], reid.entityKey[0],
              guid_prefix_high, guid_prefix_low, next->sequenceNumber.high,
              next->sequenceNumber.low,
              proxy.useMulticast && !m_enforceUnicast ? 1 : 0,
              0);

          MessageFactory::addSubMessageData(info.buffer, next->data, false,
                                            next->sequenceNumber,
                                            m_attributes.endpointGuid.entityId,
                                            reid); // TODO
        }
      }

      // Just usable for IPv4
      // Decide which locator to be used unicast/multicast
      const Locator *locator = nullptr;
      if (proxy.useMulticast && !m_enforceUnicast) {
        locator = &proxy.remoteMulticastLocator;
      } else {
        locator = &proxy.remoteLocator;
      }
      info.destAddr = locator->getIp4Address();
      info.destPort = (Ip4Port_t)locator->port;

      if (proxy.payloadAggregatorId != INVALID_AGGREGATOR_ID && m_activeStream) {
        SLW_LOG("Dispatching sample to aggregator. \n");
        const auto aggregatorIt = m_payloadAggregators.find(proxy.payloadAggregatorId);
        if (aggregatorIt != m_payloadAggregators.end() && aggregatorIt->second != nullptr) {
          // Stream packets can just be appended due to internal offset and streamID
          aggregatorIt->second->newSample(info, m_aggregationDeadlineMs);
        } else {
          m_transport->sendPacket(info);
        }
      } else {
        SLW_LOG("Sending sample to driver.\n");
        m_transport->sendPacket(info);
      }
    }
  }

  {
    Lock lock(m_mutex);
    ++m_nextSequenceNumberToSend;
  }
  
  RTPS_TRACE_ALL_EVENT(writer_progress_end, "StatelessWriter",
                       m_attributes.endpointGuid.entityId.entityKey[0]);
}

template <typename NetworkDriver>
void StatelessWriterT<NetworkDriver>::setPayloadAggregator(const Locator& loc, Aggregator* agg){
  if (agg == nullptr) {
    return;
  }
  AggregatorId_t id = agg->getId();

  {
    Lock l(memPoolMutex);
    // Install Id in corresponding proxy
    for(auto& proxy: m_proxies){
      if (proxy.remoteLocator.kind == loc.kind &&
          proxy.remoteLocator.port == loc.port &&
          proxy.remoteLocator.address == loc.address) {
        proxy.payloadAggregatorId = id;
      }
    }
  }

  {
    // Store aggregator pointer
    Lock lock{m_mutex};
    m_payloadAggregators[id] = agg;
  }
}

template <typename NetworkDriver>
void StatelessWriterT<NetworkDriver>::setHeartbeatAggregator(const Locator& loc, Aggregator* agg){
  (void)loc;
  (void)agg;
  // Stateless writers do not aggregate heartbeats; keep stub to satisfy interface}

template <typename NetworkDriver>
bool StatelessWriterT<NetworkDriver>::hasLocator(const Locator &loc) {
  Lock lock{memPoolMutex};
  for (const auto &proxy : m_proxies) {
    if (proxy.remoteLocator.kind == loc.kind &&
        proxy.remoteLocator.port == loc.port &&
        proxy.remoteLocator.address == loc.address) {
      return true;
    }
  }
  return false;
}

template <typename NetworkDriver>
void StatelessWriterT<NetworkDriver>::setPlADeadline(uint32_t ms) {
  m_aggregationDeadlineMs = ms;
}

template <class NetworkDriver>
void StatelessWriterT<NetworkDriver>::flushAggregators() {
}
