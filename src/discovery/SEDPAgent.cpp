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

#include "rtps/discovery/SEDPAgent.h"
#include "rtps/discovery/STNEAgent.h"
#include "rtps/discovery/TopicData.h"
#include "rtps/entities/Participant.h"
#include "rtps/entities/Reader.h"
#include "rtps/entities/Writer.h"
#include "rtps/messages/MessageTypes.h"
#include "rtps/utils/Log.h"
#include "ucdr/microcdr.h"
#include "trace_control.h"

using rtps::SEDPAgent;

#if SEDP_VERBOSE && RTPS_GLOBAL_VERBOSE
#define SEDP_LOG(...) RTPS_LOG("SEDP", SEDP_VERBOSE, __VA_ARGS__)
#else
#define SEDP_LOG(...) RTPS_TRACE_LOG_EMIT("SEDP", __VA_ARGS__)
#endif

namespace {
bool remoteSupportsStneForStreams(const rtps::ParticipantProxyData *remotePart) {
  if (remotePart == nullptr) {
    return false;
  }
  return remotePart->hasStneAnnouncementReader() &&
         remotePart->hasStneAcknowledgementWriter();
}
} // namespace

void SEDPAgent::init(Participant &part, const BuiltInEndpoints &endpoints) {
  // TODO move
  if (mutex_new(&m_mutex) != EMB_ERR_OK) {
    SEDP_LOG("SEDPAgent failed to create mutex\n");
    return;
  }

  m_part = &part;
  m_endpoints = endpoints;
  if (m_endpoints.sedpPubReader != nullptr) {
    m_endpoints.sedpPubReader->registerCallback(receiveCallbackPublisher, this);
  }
  if (m_endpoints.sedpSubReader != nullptr) {
    m_endpoints.sedpSubReader->registerCallback(receiveCallbackSubscriber,
                                                this);
  }
}

void SEDPAgent::registerOnNewPublisherMatchedCallback(
    void (*callback)(void *arg), void *args) {
  mfp_onNewPublisherCallback = callback;
  m_onNewPublisherArgs = args;
}

void SEDPAgent::registerOnNewSubscriberMatchedCallback(
    void (*callback)(void *arg), void *args) {
  mfp_onNewSubscriberCallback = callback;
  m_onNewSubscriberArgs = args;
}

void SEDPAgent::receiveCallbackPublisher(void *callee,
                                         const ReaderCacheChange &cacheChange) {
  auto agent = static_cast<SEDPAgent *>(callee);
  agent->onNewPublisher(cacheChange);
}

void SEDPAgent::receiveCallbackSubscriber(
    void *callee, const ReaderCacheChange &cacheChange) {
  auto agent = static_cast<SEDPAgent *>(callee);
  agent->onNewSubscriber(cacheChange);
}

void SEDPAgent::onNewPublisher(const ReaderCacheChange &change) {
  Lock lock{m_mutex};
#if SEDP_VERBOSE
  SEDP_LOG("New publisher\n");
#endif

  if (!change.copyInto(m_buffer, sizeof(m_buffer) / sizeof(m_buffer[0]))) {
#if SEDP_VERBOSE
    SEDP_LOG("EDPAgent: Buffer too small.\n");
#endif
    return;
  }
  ucdrBuffer cdrBuffer;
  ucdr_init_buffer(&cdrBuffer, m_buffer, sizeof(m_buffer));

  TopicData topicData;
  if (topicData.readFromUcdrBuffer(cdrBuffer)) {
    onNewPublisherImpl(topicData, change.eventId);
  } else {
    SEDP_LOG("readFromUcdrBuffer failed for publisher data");
  }
}

void SEDPAgent::addUnmatchedRemoteWriter(const TopicData &writerData) {
  if (m_unmatchedRemoteWriters.isFull()) {
    SEDP_LOG("List of unmatched remote writers is full.\n");
    return;
  }
  SEDP_LOG("Adding unmatched remote writer %s %s.\n", writerData.topicName,
           writerData.typeName);
  m_unmatchedRemoteWriters.add(TopicDataCompressed(writerData));
}

void SEDPAgent::addUnmatchedRemoteReader(const TopicData &readerData) {
  if (m_unmatchedRemoteReaders.isFull()) {
    SEDP_LOG("List of unmatched remote readers is full.\n");
    return;
  }
  SEDP_LOG("Adding unmatched remote reader %s %s.\n", readerData.topicName,
           readerData.typeName);
  m_unmatchedRemoteReaders.add(TopicDataCompressed(readerData));
}

void SEDPAgent::onNewPublisher(const TopicData &writerData, EventId_t eventId) {
  Lock lock{m_mutex};
  onNewPublisherImpl(writerData, eventId);
}

void SEDPAgent::onNewPublisherImpl(const TopicData &writerData,
                                   EventId_t eventId) {
  // TODO Is it okay to add Endpoint if the respective participant is unknown
  // participant?
  RTPS_TRACE_ALL_EVENT(sedp_new_publisher, eventId, writerData.topicName,
                       writerData.endpointGuid.entityId.entityKey[0]);
  
  if (!m_part->findRemoteParticipant(writerData.endpointGuid.prefix)) {
    return;
  }
  SEDP_LOG("PUB T/D %s/%s", writerData.topicName, writerData.typeName);
  Reader *reader = m_part->getMatchingReader(writerData);
  
  
  if (reader == nullptr) {
    SEDP_LOG("SEDPAgent: Couldn't find reader for new Publisher[%s, %s] \n",
             writerData.topicName, writerData.typeName);
    addUnmatchedRemoteWriter(writerData);
    return;
  }
  // TODO check policies
#if SEDP_VERBOSE
  SEDP_LOG("Found a new ");
  if (writerData.reliabilityKind == ReliabilityKind_t::RELIABLE) {
    SEDP_LOG("reliable ");
  } else {
    SEDP_LOG("best-effort ");
  }
  SEDP_LOG("publisher\n");
#endif


  reader->addNewMatchedWriter(
      WriterProxy{writerData.endpointGuid, writerData.unicastLocator});
  if (mfp_onNewPublisherCallback != nullptr) {
    mfp_onNewPublisherCallback(m_onNewPublisherArgs);
  }
}

void SEDPAgent::onNewSubscriber(const ReaderCacheChange &change) {
  Lock lock{m_mutex};
  SEDP_LOG("New subscriber\n");

  if (!change.copyInto(m_buffer, sizeof(m_buffer) / sizeof(m_buffer[0]))) {
    SEDP_LOG("SEDPAgent: Buffer too small.");
    return;
  }
  ucdrBuffer cdrBuffer;
  ucdr_init_buffer(&cdrBuffer, m_buffer, sizeof(m_buffer));

  TopicData topicData;
  if (topicData.readFromUcdrBuffer(cdrBuffer)) {
    onNewSubscriberImpl(topicData, change.eventId);
  }else {
    SEDP_LOG("readFromUcdrBuffer failed for subscriber data");
  }
}

void SEDPAgent::onNewSubscriber(const TopicData &readerData,
                                EventId_t eventId) {
  Lock lock{m_mutex};
  onNewSubscriberImpl(readerData, eventId);
}

void SEDPAgent::onNewSubscriberImpl(const TopicData &readerData,
                                    EventId_t eventId) {
  RTPS_TRACE_ALL_EVENT(sedp_new_subscriber, eventId, readerData.topicName,
                       readerData.endpointGuid.entityId.entityKey[0]);

  if (!m_part->findRemoteParticipant(readerData.endpointGuid.prefix)) {
    SEDP_LOG("Ignoring new subscriber for topic %s: remote participant not found",
             readerData.topicName);
    return;
  }

  Writer *writer = m_part->getMatchingWriter(readerData);
  SEDP_LOG("SUB T/D %s/%s", readerData.topicName, readerData.typeName);
  if (writer == nullptr) {
    SEDP_LOG("SEDPAgent: Couldn't find writer for new subscriber[%s, %s]\n",
             readerData.topicName, readerData.typeName);
    addUnmatchedRemoteReader(readerData);
    return;
  }

  // TODO check policies
#if SEDP_VERBOSE
  SEDP_LOG("Found a new ");
  if (readerData.reliabilityKind == ReliabilityKind_t::RELIABLE) {
    SEDP_LOG("reliable ");
  } else {
    SEDP_LOG("best-effort ");
  }
  SEDP_LOG("Subscriber\n");
#endif

  //Multicast Path Switch
  if (readerData.multicastLocator.kind ==
      rtps::LocatorKind_t::LOCATOR_KIND_UDPv4) {
      writer->addNewMatchedReader(ReaderProxy{readerData.endpointGuid,
                                            readerData.unicastLocator,
                                            readerData.multicastLocator},
                                            INVALID_STREAM_ID);
  } else {
    const ParticipantProxyData *remotePart =
        m_part->findRemoteParticipant(readerData.endpointGuid.prefix);
    
    const bool streamInfrastructureSupported =
        remoteSupportsStneForStreams(remotePart);
    SEDP_LOG("SEDP writer stream_suppport %u, reader %u",
             static_cast<unsigned>(writer->m_attributes.stream_support),
             static_cast<unsigned>(readerData.stream_support));
    
    //Stream Path Switch
    if(writer->m_attributes.stream_support && readerData.stream_support &&
       streamInfrastructureSupported){
      SEDP_LOG("SEDP onNewSubscriber -> STNEAgent newStreamNegotiation\n");
      m_part->getSTNEAgent().newStreamNegotiation(writer, readerData);
    }else{
      SEDP_LOG("SEDP onNewSubscriber -> addNewMatchedReader\n");
      writer->addNewMatchedReader(ReaderProxy{readerData.endpointGuid, 
                                              readerData.unicastLocator},
                                              INVALID_STREAM_ID);
    }

    //Heartbeat aggregation switch
    if (writer->m_attributes.heartbeatAggregation) {
      auto *agg = m_part->addNewHeartbeatAggregator(readerData.unicastLocator);
      if(agg != INVALID_AGGREGATOR){
        writer->setHeartbeatAggregator(readerData.unicastLocator, agg);
        SEDP_LOG("Creating new Heartbeat Aggregator with ID %lu \n", agg->getId());
      }
    } else {
      SEDP_LOG("Heartbeat Aggregation disabled for this endpoint pair.\n");
    }
  }

  if (mfp_onNewSubscriberCallback != nullptr) {
    mfp_onNewSubscriberCallback(m_onNewSubscriberArgs);
  }
}

void SEDPAgent::tryMatchUnmatchedEndpoints() {
  // Try to match remote readers with local writers  // Collect GUIDs of matched entries so we can remove them afterwards
  // (removing during iteration over MemoryPool is not safe)
  Guid_t matchedReaderGuids[Config::MAX_NUM_UNMATCHED_REMOTE_READERS];
  uint8_t numMatchedReaders = 0;

  for (auto &proxy : m_unmatchedRemoteReaders) {
    auto writer = m_part->getMatchingWriter(proxy);
    if (writer != nullptr) {
      const ParticipantProxyData *remotePart =
          m_part->findRemoteParticipant(proxy.endpointGuid.prefix);
      const bool streamInfrastructureSupported =
          remoteSupportsStneForStreams(remotePart);

      //Check if StreamDDS is supported, initiate handshake if yes
      if(writer->m_attributes.stream_support && proxy.stream_support &&
         streamInfrastructureSupported){
        //StreamDDS Path: Both sides support it, so the STNE Agent should handle it
        SEDP_LOG("SEDP tryMatchUnmatchedEndpoints -> STNEAgent newStreamNegotiation\n");
        m_part->getSTNEAgent().newStreamNegotiation(writer, proxy);

      }else{
        //Regular non stream path
        SEDP_LOG("SEDP tryMatchUnmatchedEndpoints -> addNewMatchedReader\n");
        writer->addNewMatchedReader(ReaderProxy{proxy.endpointGuid,
                                                proxy.unicastLocator,
                                                proxy.multicastLocator},
                                                INVALID_STREAM_ID);
      }

      //Heartbeat aggregation switch
      if (writer->m_attributes.heartbeatAggregation) {
        auto *agg = m_part->addNewHeartbeatAggregator(proxy.unicastLocator);
        if(agg != INVALID_AGGREGATOR){
          writer->setHeartbeatAggregator(proxy.unicastLocator, agg);
          SEDP_LOG("Creating new Heartbeat Aggregator with ID %lu \n", agg->getId());
        }
      } else {
        SEDP_LOG("Heartbeat Aggregation disabled for this endpoint pair.\n");
      }

      if (numMatchedReaders < Config::MAX_NUM_UNMATCHED_REMOTE_READERS) {
        matchedReaderGuids[numMatchedReaders++] = proxy.endpointGuid;
      }
    }
  }

  // Remove matched readers from the unmatched pool
  for (uint8_t i = 0; i < numMatchedReaders; ++i) {
    const Guid_t &guid = matchedReaderGuids[i];
    auto isMatch = [&](const TopicDataCompressed &entry) {
      return entry.endpointGuid == guid;
    };
    auto thunk = [](void *arg, const TopicDataCompressed &value) {
      return (*static_cast<decltype(isMatch) *>(arg))(value);
    };
    m_unmatchedRemoteReaders.remove(thunk, &isMatch);
  }

  // Try to match remote writers with local readers
  Guid_t matchedWriterGuids[Config::MAX_NUM_UNMATCHED_REMOTE_WRITERS];
  uint8_t numMatchedWriters = 0;

  for (auto &proxy : m_unmatchedRemoteWriters) {
    auto reader = m_part->getMatchingReader(proxy);
    if (reader != nullptr) {
      const ParticipantProxyData *remotePart =
          m_part->findRemoteParticipant(proxy.endpointGuid.prefix);
      const bool streamInfrastructureSupported =
          remoteSupportsStneForStreams(remotePart);

      if(reader->m_attributes.stream_support && proxy.stream_support &&
         streamInfrastructureSupported){
        // Stream path: the publisher will initiate STNE, but we still add
        // the writer proxy so the reader can deliver data once streams are set up
        SEDP_LOG("SEDP tryMatchUnmatchedEndpoints -> addNewMatchedWriter (stream-aware)\n");
      }else{
        SEDP_LOG("SEDP tryMatchUnmatchedEndpoints -> addNewMatchedWriter\n");
      }
      reader->addNewMatchedWriter(
          WriterProxy{proxy.endpointGuid, proxy.unicastLocator});

      if (numMatchedWriters < Config::MAX_NUM_UNMATCHED_REMOTE_WRITERS) {
        matchedWriterGuids[numMatchedWriters++] = proxy.endpointGuid;
      }
    }
  }

  // Remove matched writers from the unmatched pool
  for (uint8_t i = 0; i < numMatchedWriters; ++i) {
    const Guid_t &guid = matchedWriterGuids[i];
    auto isMatch = [&](const TopicDataCompressed &entry) {
      return entry.endpointGuid == guid;
    };
    auto thunk = [](void *arg, const TopicDataCompressed &value) {
      return (*static_cast<decltype(isMatch) *>(arg))(value);
    };
    m_unmatchedRemoteWriters.remove(thunk, &isMatch);
  }
}

void SEDPAgent::addWriter(Writer &writer) {
  if (m_endpoints.sedpPubWriter == nullptr) {
    return;
  }

  EntityKind_t writerKind = writer.m_attributes.endpointGuid.entityId.entityKind;
  
  if (writerKind == EntityKind_t::BUILD_IN_WRITER_WITH_KEY ||
      writerKind == EntityKind_t::BUILD_IN_WRITER_WITHOUT_KEY) {
    return; // No need to announce builtin endpoints
  }

  SEDP_LOG("Beginning SEDP Disc for %s\n", writer.m_attributes.topicName);

  RTPS_TRACE_ALL_EVENT(sedp_add_writer, 0, writer.m_attributes.topicName,
                       writer.m_attributes.endpointGuid.entityId.entityKey[0]);

  Lock lock{m_mutex};

  // Check unmatched writers for this new reader
  tryMatchUnmatchedEndpoints();

  ucdrBuffer microbuffer;
  ucdr_init_buffer(&microbuffer, m_buffer,
                   sizeof(m_buffer) / sizeof(m_buffer[0]));
  const uint16_t zero_options = 0;

  ucdr_serialize_array_uint8_t(&microbuffer,
                               rtps::SMElement::SCHEME_PL_CDR_LE.data(),
                               rtps::SMElement::SCHEME_PL_CDR_LE.size());
  ucdr_serialize_uint16_t(&microbuffer, zero_options);
  writer.m_attributes.serializeIntoUcdrBuffer(microbuffer);
  m_endpoints.sedpPubWriter->newChange(ChangeKind_t::ALIVE, m_buffer,
                                       ucdr_buffer_length(&microbuffer));
  SEDP_LOG("Added new change to sedpPubWriter.\n");

}

void SEDPAgent::addReader(Reader &reader) {
  if (m_endpoints.sedpSubWriter == nullptr) {
    return;
  }

  EntityKind_t readerKind =
      reader.m_attributes.endpointGuid.entityId.entityKind;
  if (readerKind == EntityKind_t::BUILD_IN_READER_WITH_KEY ||
      readerKind == EntityKind_t::BUILD_IN_READER_WITHOUT_KEY) {
    return; // No need to announce builtin endpoints
  }

  RTPS_TRACE_ALL_EVENT(sedp_add_reader, 0, reader.m_attributes.topicName,
                       reader.m_attributes.endpointGuid.entityId.entityKey[0]);

  Lock lock{m_mutex};

  // Check unmatched writers for this new reader
  tryMatchUnmatchedEndpoints();

  ucdrBuffer microbuffer;
  ucdr_init_buffer(&microbuffer, m_buffer,
                   sizeof(m_buffer) / sizeof(m_buffer[0]));
  const uint16_t zero_options = 0;

  ucdr_serialize_array_uint8_t(&microbuffer,
                               rtps::SMElement::SCHEME_PL_CDR_LE.data(),
                               rtps::SMElement::SCHEME_PL_CDR_LE.size());
  ucdr_serialize_uint16_t(&microbuffer, zero_options);
  reader.m_attributes.serializeIntoUcdrBuffer(microbuffer);
  m_endpoints.sedpSubWriter->newChange(ChangeKind_t::ALIVE, m_buffer,
                                       ucdr_buffer_length(&microbuffer));
#if SEDP_VERBOSE
  SEDP_LOG("Added new change to sedpSubWriter.\n");
#endif
}
