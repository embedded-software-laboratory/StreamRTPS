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

#ifndef RTPS_STNEAGENT_H
#define RTPS_STNEAGENT_H

#include "rtps/discovery/BuiltInEndpoints.h"
#include "rtps/discovery/StreamHandshake.h"
#include "rtps/utils/Lock.h"
#include <vector>

namespace rtps {

class Participant;
class ReaderCacheChange;
class Writer;
class Reader;

class STNEAgent {
public:
  ~STNEAgent();
  void init(Participant &part, const BuiltInEndpoints &endpoints);
  void newStreamNegotiation(Writer* writer,const TopicDataCompressed& ReaderProxy);
  void registerOnNewStreamRequestMatchedCallback(void (*callback)(void *arg),
                                              void *args);
  void tick();

protected: // For testing purposes
  void onNewStreamRequest(const StreamHandshake &shake, EventId_t eventId = 0);
  void onNewStreamAck(const StreamAck &change, EventId_t eventId = 0);

private:
  struct PendingStreamHandshake {
    StreamHandshake shake;
    Locator readerLocator;
    bool aggregationSupported = false;
    EventId_t eventId;
    uint8_t numRetries = 0;
    uint32_t lastSendTickMs = 0;
  };

  Participant *m_part;
  rtps::Mutex m_mutex;
  uint8_t m_buffer[600]; // TODO check size, currently changed from 300 to 600
                         // (FastDDS gives too many options)
  BuiltInEndpoints m_endpoints;
  std::vector<PendingStreamHandshake> m_pendingStreamHandshakes;

  Thread m_stneThread;
  Count_t m_tickCount{1};
  std::atomic<bool> m_thread_running{false};

  void (*mfp_onNewStreamRequestCallback)(void *arg) = nullptr;
  void *m_onNewStreamRequestArgs = nullptr;
  static void tickFunctionJumppad(void *thisPointer);
  void stneTickLoop();

  static void receiveStreamRequest(void *callee,
                                       const ReaderCacheChange &cacheChange);
  static void receiveStreamAck(
      void *callee, const ReaderCacheChange &cacheChange);
  void onNewStreamRequest(const ReaderCacheChange &change);
  void onNewStreamAck(const ReaderCacheChange &change);
};
} // namespace rtps

#endif // RTPS_STNEAGENT_H
