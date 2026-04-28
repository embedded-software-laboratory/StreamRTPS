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

#include "rtps/messages/MessageTypes.h"
#include "rtps/utils/Log.h"
#include <cstring>
using namespace rtps;

#if MSG_TYPES_VERBOSE && RTPS_GLOBAL_VERBOSE
#define MSG_TYPES_LOG(...) RTPS_LOG("MsgTypes", MSG_TYPES_VERBOSE, __VA_ARGS__)
#else
#define MSG_TYPES_LOG(...) RTPS_TRACE_LOG_EMIT("MsgTypes", __VA_ARGS__)
#endif

void doCopyAndMoveOn(uint8_t *dst, const uint8_t *&src, size_t size) {
  memcpy(dst, src, size);
  src += size;
}

bool rtps::isStream(const MessageProcessingInfo &info){
  if(memcmp(info.data, RTPS_PROTOCOL_NAME.data(), sizeof(RTPS_PROTOCOL_NAME)) == 0){
    return false;
  }else{
    return true;
  }
}

StreamId_t rtps::getStreamID(MessageProcessingInfo &info){
  StreamId_t id;
  memcpy(&id, info.data, sizeof(StreamId_t));
  return id;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              Header &header) {
  if (info.getRemainingSize() < Header::getRawSize()) {
    MSG_TYPES_LOG("deserialize Header failed: remaining=%u < needed=%u",
                  static_cast<unsigned>(info.getRemainingSize()),
                  static_cast<unsigned>(Header::getRawSize()));
    return false;
  }

  const uint8_t *currentPos = info.getPointerToCurrentPos();
  doCopyAndMoveOn(header.protocolName.data(), currentPos,
                  sizeof(std::array<uint8_t, 4>));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.protocolVersion),
                  currentPos, sizeof(ProtocolVersion_t));
  doCopyAndMoveOn(header.vendorId.vendorId.data(), currentPos,
                  header.vendorId.vendorId.size());
  doCopyAndMoveOn(header.guidPrefix.id.data(), currentPos,
                  header.guidPrefix.id.size());
  return true;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              SimpleStreamHeader &header) {

  if (info.getRemainingSize() < SimpleStreamHeader::getRawSize()) {
    MSG_TYPES_LOG("deserialize SimpleStreamHeader failed: remaining=%u < needed=%u",
                  static_cast<unsigned>(info.getRemainingSize()),
                  static_cast<unsigned>(SimpleStreamHeader::getRawSize()));
    return false;
  }

  const uint8_t *currentPos = info.getPointerToCurrentPos();
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.streamID), currentPos,
                  sizeof(header.streamID));
  return true;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              StreamHeader &header) {

  if (info.getRemainingSize() < StreamHeader::getRawSize()) {
    MSG_TYPES_LOG("deserialize StreamHeader failed: remaining=%u < needed=%u",
                  static_cast<unsigned>(info.getRemainingSize()),
                  static_cast<unsigned>(StreamHeader::getRawSize()));
    return false;
  }

  const uint8_t *currentPos = info.getPointerToCurrentPos();
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.streamID), currentPos,
                  sizeof(header.streamID));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.octetsToNextHeader),
                  currentPos, sizeof(header.octetsToNextHeader));
  return true;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              ReliableStreamHeader &header) {

  if (info.getRemainingSize() < ReliableStreamHeader::getRawSize()) {
    MSG_TYPES_LOG(
        "deserialize ReliableStreamHeader failed: remaining=%u < needed=%u",
        static_cast<unsigned>(info.getRemainingSize()),
        static_cast<unsigned>(ReliableStreamHeader::getRawSize()));
    return false;
  }

  const uint8_t *currentPos = info.getPointerToCurrentPos();
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.streamID), currentPos,
                  sizeof(header.streamID));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.octetsToNextHeader),
                  currentPos, sizeof(header.octetsToNextHeader));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.writerSN.high), currentPos,
                  sizeof(header.writerSN.high));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.writerSN.low), currentPos,
                  sizeof(header.writerSN.low));
  return true;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              SubmessageHeader &header) {
  if (info.getRemainingSize() < SubmessageHeader::getRawSize()) {
    return false;
  }

  const uint8_t *currentPos = info.getPointerToCurrentPos();
  header.submessageId = static_cast<SubmessageKind>(*currentPos++);
  header.flags = *(currentPos++);
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&header.octetsToNextHeader),
                  currentPos, sizeof(uint16_t));
  return true;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              SubmessageData &msg) {
  if (info.getRemainingSize() < SubmessageHeader::getRawSize()) {
    return false;
  }
  if (!deserializeMessage(info, msg.header)) {
    return false;
  }

  // Check for length including data
  if (info.getRemainingSize() <
      SubmessageHeader::getRawSize() + msg.header.octetsToNextHeader) {
    return false;
  }

  const uint8_t *currentPos =
      info.getPointerToCurrentPos() + SubmessageHeader::getRawSize();

  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.extraFlags), currentPos,
                  sizeof(uint16_t));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.octetsToInlineQos),
                  currentPos, sizeof(uint16_t));
  doCopyAndMoveOn(msg.readerId.entityKey.data(), currentPos,
                  msg.readerId.entityKey.size());
  msg.readerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(msg.writerId.entityKey.data(), currentPos,
                  msg.writerId.entityKey.size());
  msg.writerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.writerSN.high), currentPos,
                  sizeof(msg.writerSN.high));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.writerSN.low), currentPos,
                  sizeof(msg.writerSN.low));
  return true;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              SubmessageHeartbeat &msg) {
  if (info.getRemainingSize() < SubmessageHeartbeat::getRawSize()) {
    return false;
  }
  if (!deserializeMessage(info, msg.header)) {
    return false;
  }

  const uint8_t *currentPos =
      info.getPointerToCurrentPos() + SubmessageHeader::getRawSize();

  doCopyAndMoveOn(msg.readerId.entityKey.data(), currentPos,
                  msg.readerId.entityKey.size());
  msg.readerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(msg.writerId.entityKey.data(), currentPos,
                  msg.writerId.entityKey.size());
  msg.writerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.firstSN.high), currentPos,
                  sizeof(msg.firstSN.high));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.firstSN.low), currentPos,
                  sizeof(msg.firstSN.low));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.lastSN.high), currentPos,
                  sizeof(msg.lastSN.high));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.lastSN.low), currentPos,
                  sizeof(msg.lastSN.low));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.count.value), currentPos,
                  sizeof(msg.count.value));
  return true;
}


bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              SubmessageHeartbeatContinuity &msg) {
  if (info.getRemainingSize() < SubmessageHeartbeatContinuity::getRawSize()) {
    return false;
  }
  if (!deserializeMessage(info, msg.header)) {
    return false;
  }

  const uint8_t *currentPos =
      info.getPointerToCurrentPos() + SubmessageHeader::getRawSize();

  doCopyAndMoveOn(msg.readerId.entityKey.data(), currentPos,
                  msg.readerId.entityKey.size());
  msg.readerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(msg.writerId.entityKey.data(), currentPos,
                  msg.writerId.entityKey.size());
  msg.writerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.frequency), currentPos,
                  sizeof(msg.frequency));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.timeBase.seconds),
                  currentPos, sizeof(msg.timeBase.seconds));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.timeBase.fraction),
                  currentPos, sizeof(msg.timeBase.fraction));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.count.value), currentPos,
                  sizeof(msg.count.value));
  return true;
}

bool rtps::deserializeMessage(const MessageProcessingInfo &info,
                              SubmessageAckNack &msg) {
  const DataSize_t remainingSizeAtBeginning = info.getRemainingSize();
  if (remainingSizeAtBeginning <
      SubmessageAckNack::
          getRawSizeWithoutSNSet()) { // Size of SequenceNumberSet unknown
    return false;
  }
  if (!deserializeMessage(info, msg.header)) {
    return false;
  }

  const uint8_t *currentPos =
      info.getPointerToCurrentPos() + SubmessageHeader::getRawSize();

  doCopyAndMoveOn(msg.readerId.entityKey.data(), currentPos,
                  msg.readerId.entityKey.size());
  msg.readerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(msg.writerId.entityKey.data(), currentPos,
                  msg.writerId.entityKey.size());
  msg.writerId.entityKind = static_cast<EntityKind_t>(*currentPos++);
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.readerSNState.base.high),
                  currentPos, sizeof(msg.readerSNState.base.high));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.readerSNState.base.low),
                  currentPos, sizeof(msg.readerSNState.base.low));
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.readerSNState.numBits),
                  currentPos, sizeof(uint32_t));

  // Now we can check for full size
  if (remainingSizeAtBeginning <
      SubmessageAckNack::getRawSize(msg.readerSNState)) {
    return false;
  }

  if (msg.readerSNState.numBits != 0) {
    if (4 * ((msg.readerSNState.numBits / 32) + 1) >
        msg.readerSNState.bitMap.size()) {
      while (1)
        ;
    }
    doCopyAndMoveOn(
        reinterpret_cast<uint8_t *>(msg.readerSNState.bitMap.data()),
        currentPos, 4 * ((msg.readerSNState.numBits / 32) + 1));
  }
  doCopyAndMoveOn(reinterpret_cast<uint8_t *>(&msg.count.value), currentPos,
                  sizeof(msg.count.value));
  return true;
}
