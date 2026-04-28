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

#include "rtps/entities/Participant.h"

#include "rtps/entities/Reader.h"
#include "rtps/entities/Writer.h"
#include "rtps/messages/MessageReceiver.h"
#include "rtps/utils/Log.h"

#if PARTICIPANT_VERBOSE && RTPS_GLOBAL_VERBOSE
#define PARTICIPANT_LOG(...) RTPS_LOG("Participant", PARTICIPANT_VERBOSE, __VA_ARGS__)
#else
#define PARTICIPANT_LOG(...) RTPS_TRACE_LOG_EMIT("Participant", __VA_ARGS__)
#endif

using rtps::Participant;

Participant::Participant()
    : m_guidPrefix(GUIDPREFIX_UNKNOWN), m_participantId(PARTICIPANT_ID_INVALID),
      m_receiver(this) {
  if (mutex_new(&m_mutex) != EMB_ERR_OK) {
    while (1)
      ;
  }
}
Participant::Participant(const GuidPrefix_t &guidPrefix,
                         ParticipantId_t participantId)
    : m_guidPrefix(guidPrefix), m_participantId(participantId),
      m_receiver(this) {

  if (mutex_new(&m_mutex) != EMB_ERR_OK) {
    while (1)
      ;
  }
}

Participant::~Participant() { 
  m_spdpAgent.stop(); 
  for(auto& aggregator: m_DeadlineAggregator){
    aggregator.second->progress();
  }
  for(auto& aggregator: m_PeriodicAggregator){
    aggregator.second->progress();
  }
}

void Participant::reuse(const GuidPrefix_t &guidPrefix,
                        ParticipantId_t participantId) {
  m_guidPrefix = guidPrefix;
  m_participantId = participantId;
}

bool Participant::isValid() {
  return m_participantId != PARTICIPANT_ID_INVALID;
}

std::array<uint8_t, 3> Participant::getNextUserEntityKey() {
  const auto result = m_nextUserEntityId;

  ++m_nextUserEntityId[2];
  if (m_nextUserEntityId[2] == 0) {
    ++m_nextUserEntityId[1];
    if (m_nextUserEntityId[1] == 0) {
      ++m_nextUserEntityId[0];
    }
  }
  return result;
}

bool Participant::registerOnNewPublisherMatchedCallback(
    void (*callback)(void *arg), void *args) {
  if (!m_hasBuilInEndpoints) {
    return false;
  }

  m_sedpAgent.registerOnNewPublisherMatchedCallback(callback, args);
  return true;
}

bool Participant::registerOnNewSubscriberMatchedCallback(
    void (*callback)(void *arg), void *args) {
  if (!m_hasBuilInEndpoints) {
    return false;
  }

  m_sedpAgent.registerOnNewSubscriberMatchedCallback(callback, args);
  return true;
}

void Participant::setRuntimeContext(ThreadPool *threadPool,
                                    DefaultDriver *transport) {
  Lock lock{m_mutex};
  m_threadPool = threadPool;
  m_transport = transport;
}

rtps::Aggregator *Participant::addNewPayloadAggregator(const Locator &loc) {
  Lock lock{m_mutex};
  if (m_threadPool == nullptr || m_transport == nullptr) {
    return INVALID_AGGREGATOR;
  }

  const auto existing = m_DeadlineAggregator.find(loc);
  if (existing != m_DeadlineAggregator.end()) {
    return existing->second.get();
  }

  std::unique_ptr<DeadlineAggregator> candidateAggregator = nullptr;
  for (auto *writer : m_writers) {
    if (writer != nullptr && writer->hasLocator(loc)) {
      if (candidateAggregator == nullptr) {
        candidateAggregator = std::make_unique<DeadlineAggregator>(++m_nextAggregatorId);
        if (!candidateAggregator->init(m_threadPool, *m_transport)) {
          return INVALID_AGGREGATOR;
        }
      }
      writer->setPayloadAggregator(loc, candidateAggregator.get());
    }
  }

  if (candidateAggregator == nullptr) {
    return INVALID_AGGREGATOR;
  }

  m_DeadlineAggregator[loc] = std::move(candidateAggregator);
  return m_DeadlineAggregator[loc].get();
}


void Participant::stneTickJumppad(void *arg) {
  static_cast<Participant *>(arg)->getSTNEAgent().tick();
}

rtps::Writer *Participant::addWriter(Writer *pWriter) {
  if (pWriter == nullptr || isWritersFull()) {
    return nullptr;
  }

  {
    Lock lock{m_mutex};
    m_writers.push_back(pWriter);
  }
  if (m_hasBuilInEndpoints) {
    m_sedpAgent.addWriter(*pWriter);
  }
  return pWriter;
}

rtps::Aggregator *Participant::addNewHeartbeatAggregator(const Locator &loc) {
  Lock lock{m_mutex};

  if (m_threadPool == nullptr || m_transport == nullptr) {
    return INVALID_AGGREGATOR;
  }

  const auto existing = m_PeriodicAggregator.find(loc);
  if (existing != m_PeriodicAggregator.end()) {
    return existing->second.get();
  }

  std::unique_ptr<PeriodicAggregator> candidateAggregator;
  for (auto *writer : m_writers) {
    if (writer != nullptr && writer->m_attributes.heartbeatAggregation &&
        writer->m_attributes.reliabilityKind == ReliabilityKind_t::RELIABLE &&
        writer->hasLocator(loc)) {

      if (candidateAggregator == nullptr) {
        // No aggregator present for this aggregatable locator, so create one we can reuse
        candidateAggregator = std::make_unique<PeriodicAggregator>(++m_nextAggregatorId);
        if (!candidateAggregator->init(m_threadPool, *m_transport)) {
          return INVALID_AGGREGATOR;
        }
      }
      writer->setHeartbeatAggregator(loc, candidateAggregator.get());
    }
  }

  if (candidateAggregator == nullptr) {
    return INVALID_AGGREGATOR;
  }

  m_PeriodicAggregator[loc] = std::move(candidateAggregator);
  return m_PeriodicAggregator[loc].get();
}


bool Participant::isWritersFull() {
  return m_writers.size() >= Config::NUM_WRITERS_PER_PARTICIPANT;
}

rtps::Reader *Participant::addReader(Reader *pReader) {
  if (pReader == nullptr || isReadersFull()) {
    return nullptr;
  }

  {
    Lock lock{m_mutex};
    m_readers.push_back(pReader);
  }
  if (m_hasBuilInEndpoints) {
    m_sedpAgent.addReader(*pReader);
  }
  return pReader;
}

bool Participant::isReadersFull() {
  return m_readers.size() >= Config::NUM_READERS_PER_PARTICIPANT;
}

rtps::Stream_t *Participant::addStream(const StreamHandshake &shake) {
  Lock lock{m_mutex};

  if (!(shake.readerGuid.prefix == m_guidPrefix)) {
    // Participant only stores local receive stream state
    return nullptr;
  }

  auto stream = std::make_unique<Stream_t>(shake);
  stream->id = 0;

  const bool isLocalReceiveStream = stream->m_readerGuid.prefix == m_guidPrefix;
  if (!isLocalReceiveStream) {
    return nullptr;
  }

  // Check if a stream for this writer→reader pair already exists (e.g. STNE retry)
  for (const auto &existing : m_streams) {
    if (existing != nullptr &&
        existing->m_writerGuid == stream->m_writerGuid &&
        existing->m_readerGuid == stream->m_readerGuid) {
      return existing.get();
    }
  }

  stream->id = m_nextStreamId++;

  m_streams.push_back(std::move(stream));
  return m_streams.back().get();
}

rtps::Writer *Participant::getWriter(EntityId_t id) const {
  Lock lock{m_mutex};
  for (auto *writer : m_writers) {
    if (writer != nullptr && writer->m_attributes.endpointGuid.entityId == id) {
      return writer;
    }
  }
  return nullptr;
}

rtps::ReceiveStream_t *Participant::getReceiveStream(const StreamId_t id) const {
  Lock lock{m_mutex};
  for (const auto &stream : m_streams) {
    if (stream != nullptr && stream->m_readerGuid.prefix == m_guidPrefix &&
        stream->id == id) {
      return stream.get();
    }
  }
  return nullptr;
}


rtps::Reader *Participant::getReader(EntityId_t id) const {
  Lock lock{m_mutex};
  for (auto *reader : m_readers) {
    if (reader != nullptr && reader->m_attributes.endpointGuid.entityId == id) {
      return reader;
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getReaderByWriterId(const Guid_t &guid) const {
  Lock lock{m_mutex};
  for (auto *reader : m_readers) {
    if (reader != nullptr && reader->knowWriterId(guid)) {
      return reader;
    }
  }
  return nullptr;
}

rtps::Writer *
Participant::getMatchingWriter(const TopicData &readerTopicData) const {
  for (auto *writer : m_writers) {
    if (writer != nullptr && writer->m_attributes.matchesTopicOf(readerTopicData) &&
        (readerTopicData.reliabilityKind == ReliabilityKind_t::BEST_EFFORT ||
         writer->m_attributes.reliabilityKind ==
             ReliabilityKind_t::RELIABLE)) {
      return writer;
    }
  }
  return nullptr;
}

rtps::Reader *
Participant::getMatchingReader(const TopicData &writerTopicData) const {
  Lock lock{m_mutex};
  for (auto *reader : m_readers) {
    if (reader != nullptr && reader->m_attributes.matchesTopicOf(writerTopicData) &&
        (writerTopicData.reliabilityKind == ReliabilityKind_t::RELIABLE ||
         reader->m_attributes.reliabilityKind ==
             ReliabilityKind_t::BEST_EFFORT)) {
      return reader;
    }
  }
  return nullptr;
}

rtps::Writer *Participant::getMatchingWriter(
    const TopicDataCompressed &readerTopicData) const {
  Lock lock{m_mutex};
  for (auto *writer : m_writers) {
    if (writer != nullptr && readerTopicData.matchesTopicOf(writer->m_attributes) &&
        (readerTopicData.reliabilityKind == ReliabilityKind_t::BEST_EFFORT ||
         writer->m_attributes.reliabilityKind ==
             ReliabilityKind_t::RELIABLE)) {
      return writer;
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getMatchingReader(
    const TopicDataCompressed &writerTopicData) const {
  Lock lock{m_mutex};
  for (auto *reader : m_readers) {
    if (reader != nullptr && writerTopicData.matchesTopicOf(reader->m_attributes) &&
        (writerTopicData.reliabilityKind == ReliabilityKind_t::RELIABLE ||
         reader->m_attributes.reliabilityKind == ReliabilityKind_t::BEST_EFFORT)) {
      return reader;
    }
  }
  return nullptr;
}

bool Participant::addNewRemoteParticipant(
    const ParticipantProxyData &remotePart) {
  Lock lock{m_mutex};
  const bool success = m_remoteParticipants.add(remotePart);
  PARTICIPANT_LOG("addNewRemoteParticipant success=%u current_count=%u",
                  static_cast<unsigned>(success),
                  static_cast<unsigned>(m_remoteParticipants.getNumElements()));
  return success;
}

bool Participant::removeRemoteParticipant(const GuidPrefix_t &prefix) {
  auto isElementToRemove = [&](const ParticipantProxyData &proxy) {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value) {
    return (*static_cast<decltype(isElementToRemove) *>(arg))(value);
  };
  removeAllEntitiesOfParticipant(prefix);
  return m_remoteParticipants.remove(thunk, &isElementToRemove);
}

void Participant::removeAllEntitiesOfParticipant(const GuidPrefix_t &prefix) {
  for (auto *writer : m_writers) {
    if (writer != nullptr) {
      writer->removeReaderOfParticipant(prefix);
    }
  }

  for (auto *reader : m_readers) {
    if (reader != nullptr) {
      reader->removeWriterOfParticipant(prefix);
    }
  }
}

const rtps::ParticipantProxyData *
Participant::findRemoteParticipant(const GuidPrefix_t &prefix) {
  auto isElementToFind = [&](const ParticipantProxyData &proxy) {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value) {
    return (*static_cast<decltype(isElementToFind) *>(arg))(value);
  };
  Lock lock{m_mutex};
  auto *result = m_remoteParticipants.find(thunk, &isElementToFind);
  PARTICIPANT_LOG("findRemoteParticipant found=%u current_count=%u",
                  static_cast<unsigned>(result != nullptr),
                  static_cast<unsigned>(m_remoteParticipants.getNumElements()));
  return result;
}

void Participant::refreshRemoteParticipantLiveliness(
    const GuidPrefix_t &prefix) {
  auto isElementToFind = [&](const ParticipantProxyData &proxy) {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value) {
    return (*static_cast<decltype(isElementToFind) *>(arg))(value);
  };
  Lock lock{m_mutex};
  auto remoteParticipant = m_remoteParticipants.find(thunk, &isElementToFind);
  if (remoteParticipant != nullptr) {
    remoteParticipant->onAliveSignal();
  }
}

bool Participant::hasReaderWithMulticastLocator(ip4_struct_t address) {
  for (auto *reader : m_readers) {
    if (reader != nullptr &&
        reader->m_attributes.multicastLocator.isSameAddress(&address)) {
      return true;
    }
  }
  return false;
}

uint32_t Participant::getRemoteParticipantCount() {
  Lock lock{m_mutex};
  return m_remoteParticipants.getNumElements();
}

rtps::MessageReceiver *Participant::getMessageReceiver() { return &m_receiver; }

void Participant::addHeartbeat(GuidPrefix_t sourceGuidPrefix) {
  Lock lock{m_mutex};
  for (auto &remote : m_remoteParticipants) {
    if (remote.m_guid.prefix == sourceGuidPrefix) {
      remote.onAliveSignal();
      break;
    }
  }
}

bool Participant::checkAndResetHeartbeats() {
  Lock lock{m_mutex};
  PARTICIPANT_LOG("Have %u remote participants\n",
                  (unsigned int)m_remoteParticipants.getNumElements());
  for (auto &remote : m_remoteParticipants) {
    PARTICIPANT_LOG("remote participant age = %u\n",
                    (unsigned int)remote.getAliveSignalAgeInMilliseconds());
    if (remote.isAlive()) {
      PARTICIPANT_LOG("remote participant is alive\n");
      continue;
    }
    PARTICIPANT_LOG("!!! REMOVING PARTICIPANT !!!\n");
    bool success = removeRemoteParticipant(remote.m_guid.prefix);
    if (!success) {
      return false;
    }
  }
  return true;
}

rtps::SPDPAgent &Participant::getSPDPAgent() { return m_spdpAgent; }

rtps::SEDPAgent &Participant::getSEDPAgent() { return m_sedpAgent; }

rtps::STNEAgent &Participant::getSTNEAgent() { return m_stneAgent; }

void Participant::addBuiltInEndpoints(BuiltInEndpoints &endpoints) {
  m_hasBuilInEndpoints = true;
  PARTICIPANT_LOG("Participant: Initializing builtin agents. \n");
  m_spdpAgent.init(*this, endpoints);
  m_sedpAgent.init(*this, endpoints);
  m_stneAgent.init(*this, endpoints);

  // This needs to be done after initializing the agents
  addWriter(endpoints.spdpWriter);
  addReader(endpoints.spdpReader);
  addWriter(endpoints.sedpPubWriter);
  addReader(endpoints.sedpPubReader);
  addWriter(endpoints.sedpSubWriter);
  addReader(endpoints.sedpSubReader);
  addWriter(endpoints.stneAnnouncementWriter);
  addReader(endpoints.stneAnnouncementReader);
  addWriter(endpoints.stneAcknowledgementWriter);
  addReader(endpoints.stneAcknowledgementReader);
}

void Participant::newMessage(const uint8_t *data, DataSize_t size,
                             EventId_t eventId) {
  auto result = m_receiver.processMessage(data, size, eventId);
  PARTICIPANT_LOG("processMessage result=%d eventId=%lu",
                  result ? 1 : 0, static_cast<unsigned long>(eventId));
}
