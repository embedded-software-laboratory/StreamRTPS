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

#ifndef RTPS_STATEFULWRITER_H
#define RTPS_STATEFULWRITER_H

#include "rtps/entities/ReaderProxy.h"
#include "rtps/communication/NetworkDriver.h"
#include "rtps/config/FeatureQOS.h"
#include "rtps/entities/Aggregator.h"
#include "rtps/entities/Writer.h"
#include "rtps/entities/transient/HeartbeatPolicy.h"
#include "rtps/storages/MemoryPool.h"
#include "rtps/storages/OrderedHistoryCache.h"
#include "rtps/utils/sysFunctions.h"
#include "rtps/utils/Lock.h"
#include "rtps/config.h"

#include <atomic>
#include <map>
#include <memory>

namespace rtps {

template <class NetworkDriver> class StatefulWriterT final : public Writer {
public:
  StatefulWriterT() = default;
  ~StatefulWriterT() override;
  bool init(TopicData attributes, TopicKind_t topicKind, ThreadPool *threadPool,
            NetworkDriver &driver, bool enfUnicast = false,
            const FeatureQOS &qos = FeatureQOS{});

  bool addNewMatchedReader(const ReaderProxy &newProxy, StreamId_t sid = INVALID_STREAM_ID,
                           StreamHeaderFormat_t fmt = StreamHeaderFormat_t::SIMPLE) override;
  void removeReader(const Guid_t &guid) override;
  void removeReaderOfParticipant(const GuidPrefix_t &guidPrefix) override;
  //! Executes required steps like sending packets. Intended to be called by
  //! worker threads
  void progress() override;
  const CacheChange *newChange(ChangeKind_t kind, const uint8_t *data,
                               DataSize_t size) override;
  void setAllChangesToUnsent() override;
  void onNewAckNack(const SubmessageAckNack &msg,
                    const GuidPrefix_t &sourceGuidPrefix) override;
  void setPayloadAggregator(const Locator& loc, Aggregator* agg) override;
  void setHeartbeatAggregator(const Locator& loc, Aggregator* agg) override;
  bool hasLocator(const Locator& loc) override;
  void setPlADeadline(uint32_t ms) override;
  void flushAggregators() override;

private:
  Mutex m_mutex;
  ThreadPool *mp_threadPool = nullptr;
  std::map<AggregatorId_t, Aggregator*> m_payloadAggregators;
  uint32_t m_aggregationDeadlineMs = 100;
  std::map<AggregatorId_t, Aggregator*> m_heartbeatAggregators;

  PacketInfo m_packetInfo;
  NetworkDriver *m_transport;
  bool m_enforceUnicast;
  bool m_activeStream = false;

  TopicKind_t m_topicKind = TopicKind_t::NO_KEY;
  SequenceNumber_t m_nextSequenceNumberToSend = {0, 1};
  OrderedHistoryCache m_history;
  
  Thread m_heartbeatThread;
  std::unique_ptr<HeartbeatPolicy> m_heartbeatPolicy;
  Count_t m_hbCount{1};
  
  std::atomic<bool> m_running{true};
  std::atomic<bool> m_thread_running{false};

  bool sendData(const ReaderProxy &reader, const SequenceNumber_t &sn);
  bool sendDataWRMulticast(const ReaderProxy &reader,
                           const SequenceNumber_t &sn);
  bool sendStreamData(const ReaderProxy &reader,
                      const SequenceNumber_t &snMissing, PacketInfo &info,
                      bool logStreamPath = false);
  
  static void hbFunctionJumppad(void *thisPointer);
  static void onAggregatorFlush(void *writerPtr, SequenceNumber_t maxSN);
  void sendHeartBeatLoop();
  bool sendHeartBeat();

  bool isIrrelevant(ChangeKind_t kind) const;
  void manageSendOptions();
  void resetSendOptions();
};

using StatefulWriter = StatefulWriterT<DefaultDriver>;
} // namespace rtps

#include "StatefulWriter.tpp"

#endif // RTPS_STATEFULWRITER_H
