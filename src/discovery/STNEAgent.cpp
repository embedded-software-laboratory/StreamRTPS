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

#include "rtps/discovery/STNEAgent.h"
#include "rtps/discovery/SEDPAgent.h"
#include "rtps/discovery/StreamHandshake.h"
#include "rtps/entities/Participant.h"
#include "rtps/entities/Reader.h"
#include "rtps/entities/Writer.h"
#include "rtps/messages/MessageTypes.h"
#include "rtps/utils/EventId.h"
#include "rtps/utils/Log.h"
#include "rtps/utils/sysFunctions.h"
#include "ucdr/microcdr.h"
#include "trace_control.h"
#include <algorithm>

using rtps::STNEAgent;

#if STNE_VERBOSE && RTPS_GLOBAL_VERBOSE
#define STNE_LOG(...) RTPS_LOG("STNE", STNE_VERBOSE, __VA_ARGS__)
#else
#define STNE_LOG(...) RTPS_TRACE_LOG_EMIT("STNE", __VA_ARGS__)
#endif

namespace {
enum StneHandshakePhase : int {
  STNE_REQ_CREATED = 1,
  STNE_REQ_SENT = 2,
  STNE_REQ_RECEIVED = 3,
  STNE_REQ_PROCESSED = 4,
  STNE_ACK_CREATED = 5,
  STNE_ACK_SENT = 6,
  STNE_ACK_RECEIVED = 7,
  STNE_ACK_PROCESSED = 8,
  STNE_ACK_DISCARDED = 9,
  STNE_REQ_RETRY = 10,
  STNE_REQ_GAVE_UP = 11
};
}

namespace {
const rtps::Locator *findUsableLocator(const rtps::ParticipantProxyData *proxy) {
  if (proxy == nullptr) {
    return nullptr;
  }

  for (const auto &loc : proxy->m_defaultUnicastLocatorList) {
    if (loc.isValid()) {
      return &loc;
    }
  }

  for (const auto &loc : proxy->m_metatrafficUnicastLocatorList) {
    if (loc.isValid()) {
      return &loc;
    }
  }

  return nullptr;
}
} // namespace

STNEAgent::~STNEAgent() {
  m_thread_running = false;
  if (m_stneThread) {
    joinThread(m_stneThread);
  }
}

void STNEAgent::init(Participant &part, const BuiltInEndpoints &endpoints) {
  // TODO move
  if (mutex_new(&m_mutex) != EMB_ERR_OK) {
    STNE_LOG("STNEAgent failed to create mutex\n");
    return;
  }

  m_part = &part;
  m_endpoints = endpoints;
  if (m_endpoints.stneAnnouncementReader != nullptr) {
    m_endpoints.stneAnnouncementReader->registerCallback(receiveStreamRequest,
                                                         this);
  }
  if (m_endpoints.stneAcknowledgementReader != nullptr) {
    m_endpoints.stneAcknowledgementReader->registerCallback(
        receiveStreamAck, this);
  }

  m_stneThread = createThread("STNEThread", tickFunctionJumppad, this,
                                       Config::HEARTBEAT_STACKSIZE,
                                       Config::THREAD_POOL_WRITER_PRIO);
}

void STNEAgent::registerOnNewStreamRequestMatchedCallback(
    void (*callback)(void *arg), void *args) {
  mfp_onNewStreamRequestCallback = callback;
  m_onNewStreamRequestArgs = args;
}

void STNEAgent::receiveStreamRequest(void *callee,
                                     const ReaderCacheChange &cacheChange) {
  RTPS_TRACE_PERF_EVENT(stne_handshake_state, cacheChange.eventId,
                        STNE_REQ_RECEIVED,
                        cacheChange.writerGuid.entityId.entityKey[0], 0, 0);
  auto agent = static_cast<STNEAgent *>(callee);
  agent->onNewStreamRequest(cacheChange);
}

void STNEAgent::receiveStreamAck(
    void *callee, const ReaderCacheChange &cacheChange) {
  RTPS_TRACE_PERF_EVENT(stne_handshake_state, cacheChange.eventId,
                        STNE_ACK_RECEIVED,
                        cacheChange.writerGuid.entityId.entityKey[0], 0, 0);
  auto agent = static_cast<STNEAgent *>(callee);
  agent->onNewStreamAck(cacheChange);
}

void STNEAgent::onNewStreamRequest(const ReaderCacheChange &change) {
  Lock lock{m_mutex};
  STNE_LOG("Got Stream Request.\n");

  if (!change.copyInto(m_buffer, sizeof(m_buffer) / sizeof(m_buffer[0]))) {
    STNE_LOG("EDPAgent: Buffer too small.\n");
    return;
  }
  ucdrBuffer cdrBuffer;
  ucdr_init_buffer(&cdrBuffer, m_buffer, sizeof(m_buffer));

  StreamHandshake shake;
  if (shake.readFromUcdrBuffer(cdrBuffer)) {
    onNewStreamRequest(shake, change.eventId);
  } else {
    STNE_LOG("readFromUcdrBuffer failed for stream request");
  }
}

void STNEAgent::onNewStreamRequest(const StreamHandshake &shake,
                                   EventId_t eventId) {
  RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_REQ_PROCESSED,
                        shake.writerGuid.entityId.entityKey[0],
                        shake.readerGuid.entityId.entityKey[0], 0);

  if (!(shake.readerGuid.prefix == m_part->m_guidPrefix)) {
    // Not our request, discard
    return;
  }

  const auto *remotePart = m_part->findRemoteParticipant(shake.writerGuid.prefix);
  if (remotePart == nullptr) {
    // Unkown participant
    return;
  }

  Reader *reader = m_part->getReader(shake.readerGuid.entityId);
  if (reader == nullptr) {
    // Request for unknown reader
    return;
  }

  const auto *writerLocator = findUsableLocator(remotePart);
  if (writerLocator == nullptr) {
    STNE_LOG("STNEAgent: No usable locator for remote writer.\n");
    return;
  }

  Stream_t* receiveStream = m_part->addStream(shake);
  if (receiveStream == nullptr) {
    STNE_LOG("STNEAgent: Failed to add receive stream for handshake.\n");
    return;
  }
  reader->addNewMatchedWriter(WriterProxy{shake.writerGuid, *writerLocator});


  if (m_endpoints.stneAcknowledgementWriter != nullptr) {
    ucdrBuffer microbuffer;
    ucdr_init_buffer(&microbuffer, m_buffer,
                    sizeof(m_buffer) / sizeof(m_buffer[0]));
    
    StreamAck ack;
    ack.writerGuid = shake.writerGuid;
    ack.readerGuid = shake.readerGuid;
    ack.streamId = receiveStream->id;
    ack.status = StreamStatus_t::ACK;
    ack.headerFormat = shake.headerFormat;
    const EventId_t ack_eventId = generateEventId();
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, ack_eventId, STNE_ACK_CREATED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);

    if (ack.serializeIntoUcdrBuffer(microbuffer)) {
      m_endpoints.stneAcknowledgementWriter->newChange(
          ChangeKind_t::ALIVE, m_buffer, ucdr_buffer_length(&microbuffer));
      // Flush inline: async queue drops during discovery bursts
      m_endpoints.stneAcknowledgementWriter->progress();
      RTPS_TRACE_PERF_EVENT(stne_handshake_state, ack_eventId, STNE_ACK_SENT,
                            ack.writerGuid.entityId.entityKey[0],
                            ack.readerGuid.entityId.entityKey[0], ack.streamId);
      STNE_LOG("Send Stream Acknowledgement.\n");
    }
  }

  if (mfp_onNewStreamRequestCallback != nullptr) {
    mfp_onNewStreamRequestCallback(m_onNewStreamRequestArgs);
  }  
}

void STNEAgent::tickFunctionJumppad(void *thisPointer){
  static_cast<STNEAgent*>(thisPointer)->stneTickLoop();
}
void STNEAgent::stneTickLoop(){
  m_thread_running = true;
  while(m_thread_running){
    tick();
    std::this_thread::sleep_for(std::chrono::milliseconds{200});
  }
}

void STNEAgent::newStreamNegotiation(Writer* writer,const TopicDataCompressed& readerProxy){
  Lock lock{m_mutex};

  ucdrBuffer microbuffer;
  ucdr_init_buffer(&microbuffer, m_buffer,
                   sizeof(m_buffer) / sizeof(m_buffer[0]));
  
  bool bothSupportAggregation = writer->m_attributes.aggregation_support &&
                                readerProxy.aggregation_support;
  bool writerReliable = writer->m_attributes.reliabilityKind == ReliabilityKind_t::RELIABLE;
  bool readerReliable = readerProxy.reliabilityKind == ReliabilityKind_t::RELIABLE;

  StreamHeaderFormat_t negotiatedFormat;
 
  if (writerReliable && readerReliable) {
    negotiatedFormat = StreamHeaderFormat_t::RELIABLE;
  } else {
    if (bothSupportAggregation) {
      negotiatedFormat = StreamHeaderFormat_t::AGGREGATED;
    } else {
      negotiatedFormat = StreamHeaderFormat_t::SIMPLE;
    }
  }
  

  StreamHandshake shake;
  shake.inlineQOS = 0;
  shake.writerGuid = writer->m_attributes.endpointGuid;
  shake.readerGuid = readerProxy.endpointGuid;
  shake.headerFormat = static_cast<uint8_t>(negotiatedFormat);
  const EventId_t handshake_eventId = generateEventId();
  RTPS_TRACE_PERF_EVENT(stne_handshake_state, handshake_eventId,
                        STNE_REQ_CREATED,
                        shake.writerGuid.entityId.entityKey[0],
                        shake.readerGuid.entityId.entityKey[0], 0);
  PendingStreamHandshake pending;
  pending.shake = shake;
  pending.readerLocator = readerProxy.unicastLocator;
  pending.aggregationSupported = bothSupportAggregation;
  pending.eventId = handshake_eventId;
  pending.numRetries = 0;
  pending.lastSendTickMs = rtps::timeNowMs();
  m_pendingStreamHandshakes.push_back(pending);

  if (shake.serializeIntoUcdrBuffer(microbuffer) &&
      m_endpoints.stneAnnouncementWriter != nullptr) {
    m_endpoints.stneAnnouncementWriter->newChange(
        ChangeKind_t::ALIVE, m_buffer, ucdr_buffer_length(&microbuffer));
    m_endpoints.stneAnnouncementWriter->progress();
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, handshake_eventId,
                          STNE_REQ_SENT,
                          shake.writerGuid.entityId.entityKey[0],
                          shake.readerGuid.entityId.entityKey[0], 0);
    STNE_LOG("Send Stream Request headerFormat=%u.\n",
             static_cast<unsigned>(negotiatedFormat));
  }
}

void STNEAgent::onNewStreamAck(const ReaderCacheChange &change) {
  Lock lock{m_mutex};

  STNE_LOG("Got Stream Ack.\n");
  if (!change.copyInto(m_buffer, sizeof(m_buffer) / sizeof(m_buffer[0]))) {
    STNE_LOG("STNEAgent: Ack buffer too small.\n");
    return;
  }

  ucdrBuffer cdrBuffer;
  ucdr_init_buffer(&cdrBuffer, m_buffer, sizeof(m_buffer));

  StreamAck ack;
  if (!ack.readFromUcdrBuffer(cdrBuffer)) {
    STNE_LOG("STNEAgent: Failed to deserialize stream acknowledgement.\n");
    return;
  }
  onNewStreamAck(ack, change.eventId);

  STNE_LOG("Received Stream Acknowledgement.\n");
}

void STNEAgent::onNewStreamAck(const StreamAck &ack, EventId_t eventId) {
  RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_ACK_RECEIVED,
                        ack.writerGuid.entityId.entityKey[0],
                        ack.readerGuid.entityId.entityKey[0], ack.streamId);
  if (ack.status != StreamStatus_t::ACK) {
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_ACK_DISCARDED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);
    return;
  }
  if (ack.streamId == INVALID_STREAM_ID) {
    STNE_LOG("Ack discard: INVALID_STREAM_ID\n");
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_ACK_DISCARDED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);
    return;
  }

  if (!(ack.writerGuid.prefix == m_part->m_guidPrefix)) {
    STNE_LOG("Ack discard: prefix mismatch\n");
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_ACK_DISCARDED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);
    // Not our local writer, discard
    return;
  }

  if (!m_part->findRemoteParticipant(ack.readerGuid.prefix)) {
    STNE_LOG("Ack discard: Unknown participant\n");
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_ACK_DISCARDED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);
    // Unknown participant
    return;
  }

  auto pendingIt = std::find_if(
      m_pendingStreamHandshakes.begin(), m_pendingStreamHandshakes.end(),
      [&](const PendingStreamHandshake &pending) {
        return pending.shake.writerGuid == ack.writerGuid &&
               pending.shake.readerGuid == ack.readerGuid;
      });
  if (pendingIt == m_pendingStreamHandshakes.end()) {
    STNE_LOG("Ack discard: Shake not pending\n");
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_ACK_DISCARDED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);
    return;
  }

  Writer *writer = m_part->getWriter(ack.writerGuid.entityId);
  if (writer == nullptr) {
    STNE_LOG("Ack discard: writerGuid unknown\n");
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, eventId, STNE_ACK_DISCARDED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);
    return;
  }

  const PendingStreamHandshake pending = *pendingIt;
  const StreamHeaderFormat_t format = static_cast<StreamHeaderFormat_t>(ack.headerFormat);
  if(writer->addNewMatchedReader(
      ReaderProxy{ack.readerGuid,
                  pending.readerLocator},
                  ack.streamId,
                  format)){
    RTPS_TRACE_PERF_EVENT(stne_handshake_state, pendingIt->eventId,
                          STNE_ACK_PROCESSED,
                          ack.writerGuid.entityId.entityKey[0],
                          ack.readerGuid.entityId.entityKey[0], ack.streamId);
    m_pendingStreamHandshakes.erase(pendingIt);
    STNE_LOG("Ack processed: Proxy created headerFormat=%u.\n",
             static_cast<unsigned>(format));

    if (pending.aggregationSupported) {
      auto *agg = m_part->addNewPayloadAggregator(pending.readerLocator);
      if(agg != INVALID_AGGREGATOR){
        writer->setPayloadAggregator(pending.readerLocator, agg);
        STNE_LOG("Creating new Aggregator with ID %lu \n", agg->getId());
      }
    } else {
      STNE_LOG("Aggregation disabled for this stream endpoint pair.\n");
    }

    // Heartbeat aggregation: SEDP runs before the reader proxy exists (stream path),
    // so addNewHeartbeatAggregator/hasLocator fails there. Set it up now that we have the proxy
    if (writer->m_attributes.heartbeatAggregation) {
      auto *hbAgg = m_part->addNewHeartbeatAggregator(pending.readerLocator);
      if (hbAgg != INVALID_AGGREGATOR) {
        writer->setHeartbeatAggregator(pending.readerLocator, hbAgg);
        STNE_LOG("Creating new Heartbeat Aggregator with ID %lu \n", hbAgg->getId());
      }
    }

    if (mfp_onNewStreamRequestCallback != nullptr) {
      mfp_onNewStreamRequestCallback(m_onNewStreamRequestArgs);
    }
  }else {
      STNE_LOG("Adding Proxy after Stream Negotiation failed.\n");
    }
}

void STNEAgent::tick() {
  constexpr uint32_t kRetryIntervalMs = 200;
  constexpr uint8_t kMaxRetries = 15;

  Lock lock{m_mutex};
  if (m_pendingStreamHandshakes.empty()) {
    return;
  }

  const uint32_t now = rtps::timeNowMs();

  auto it = m_pendingStreamHandshakes.begin();
  while (it != m_pendingStreamHandshakes.end()) {
    PendingStreamHandshake &pending = *it;

    if (!rtps::timeReached(now,
                           pending.lastSendTickMs + kRetryIntervalMs)) {
      ++it;
      continue;
    }

    if (pending.numRetries >= kMaxRetries) {
      STNE_LOG("Giving up on Stream Request after %u retries, falling back to regular RTPS.\n",
               static_cast<unsigned>(pending.numRetries));
      RTPS_TRACE_PERF_EVENT(stne_handshake_state, pending.eventId,
                            STNE_REQ_GAVE_UP,
                            pending.shake.writerGuid.entityId.entityKey[0],
                            pending.shake.readerGuid.entityId.entityKey[0], 0);

      // Fallback: add the reader proxy without stream so data flows via
      // regular RTPS rather than leaving the endpoint pair permanently broken
      Writer *writer = m_part->getWriter(pending.shake.writerGuid.entityId);
      if (writer != nullptr) {
        writer->addNewMatchedReader(
            ReaderProxy{pending.shake.readerGuid, pending.readerLocator},
            INVALID_STREAM_ID);
        STNE_LOG("Fallback: added reader proxy without stream for writer_key0=%u.\n",
                 pending.shake.writerGuid.entityId.entityKey[0]);
      }

      it = m_pendingStreamHandshakes.erase(it);
      continue;
    }

    if (m_endpoints.stneAnnouncementWriter != nullptr) {
      ucdrBuffer microbuffer;
      ucdr_init_buffer(&microbuffer, m_buffer,
                       sizeof(m_buffer) / sizeof(m_buffer[0]));
      if (pending.shake.serializeIntoUcdrBuffer(microbuffer)) {
        m_endpoints.stneAnnouncementWriter->newChange(
            ChangeKind_t::ALIVE, m_buffer,
            ucdr_buffer_length(&microbuffer));
        m_endpoints.stneAnnouncementWriter->progress();
        ++pending.numRetries;
        pending.lastSendTickMs = now;
        STNE_LOG("Resend Stream Request (retry=%u).\n",
                 static_cast<unsigned>(pending.numRetries));
        RTPS_TRACE_PERF_EVENT(stne_handshake_state, pending.eventId,
                              STNE_REQ_RETRY,
                              pending.shake.writerGuid.entityId
                                  .entityKey[0],
                              pending.shake.readerGuid.entityId
                                  .entityKey[0],
                              0);
      }
    }

    ++it;
  }
}
