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

#ifndef RTPS_DISCOVEREDWRITERDATA_H
#define RTPS_DISCOVEREDWRITERDATA_H

#define SUPPRESS_UNICAST 0

#include "rtps/common/Locator.h"
#include "rtps/config.h"
#include "ucdr/microcdr.h"
#include <array>
#include <string>

namespace rtps {

struct BuiltInTopicKey {
  std::array<uint32_t, 3> value;
};

struct TopicData {
  Guid_t endpointGuid;
  char typeName[Config::MAX_TYPENAME_LENGTH];
  char topicName[Config::MAX_TOPICNAME_LENGTH];
  ReliabilityKind_t reliabilityKind;
  DurabilityKind_t durabilityKind;
  uint16_t stream_support = 0;
  uint16_t aggregation_support = 0;
  bool heartbeatAggregation = false;
  bool heartbeat_continuity = false;
  uint32_t deadlineMs = 0; // 0 = unset/infinite; deadline QoS in ms
  Locator unicastLocator;
  Locator multicastLocator;

  TopicData()
      : endpointGuid(GUID_UNKNOWN), typeName{'\0'}, topicName{'\0'},
        reliabilityKind(ReliabilityKind_t::BEST_EFFORT),
        durabilityKind(DurabilityKind_t::TRANSIENT_LOCAL) {
    rtps::Locator someLocator = rtps::Locator::createUDPv4Locator(
        192, 168, 0, 42, rtps::getUserUnicastPort(0));
    unicastLocator = someLocator;
    multicastLocator = Locator();
  };

  TopicData(Guid_t guid, ReliabilityKind_t reliability, Locator loc)
      : endpointGuid(guid), typeName{'\0'}, topicName{'\0'},
        reliabilityKind(reliability),
        durabilityKind(DurabilityKind_t::TRANSIENT_LOCAL), unicastLocator(loc) {
  }

  bool matchesTopicOf(const TopicData &other);
  bool readFromUcdrBuffer(ucdrBuffer &buffer);
  bool serializeIntoUcdrBuffer(ucdrBuffer &buffer) const;
};

struct TopicDataCompressed {
  Guid_t endpointGuid;
  std::size_t topicHash;
  std::size_t typeHash;
  ReliabilityKind_t reliabilityKind;
  DurabilityKind_t durabilityKind;
  uint16_t stream_support = 0;
  uint16_t aggregation_support = 0;
  bool heartbeatAggregation = false;
  bool heartbeat_continuity = false;
  uint32_t deadlineMs = 0;
  Locator unicastLocator;
  Locator multicastLocator;

  TopicDataCompressed() = default;
  TopicDataCompressed(const TopicData &topic_data) {
    endpointGuid = topic_data.endpointGuid;
    topicHash = std::hash<std::string>{}(std::string(topic_data.topicName));
    typeHash = std::hash<std::string>{}(std::string(topic_data.typeName));
    reliabilityKind = topic_data.reliabilityKind;
    durabilityKind = topic_data.durabilityKind;
    unicastLocator = topic_data.unicastLocator;
    multicastLocator = topic_data.multicastLocator;
    stream_support = topic_data.stream_support;
    aggregation_support = topic_data.aggregation_support;
    heartbeatAggregation = topic_data.heartbeatAggregation;
    heartbeat_continuity = topic_data.heartbeat_continuity;
    deadlineMs = topic_data.deadlineMs;
  }

  bool matchesTopicOf(const TopicData &topic_data) const;
};
} // namespace rtps

#endif // RTPS_DISCOVEREDWRITERDATA_H
