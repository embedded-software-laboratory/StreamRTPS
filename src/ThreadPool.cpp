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

#include "rtps/ThreadPool.h"

#include "rtps/entities/Aggregator.h"
#include "rtps/entities/Writer.h"
#include "rtps/utils/Log.h"
#include "rtps/utils/udpUtils.h"
#include "rtps/utils/EventId.h"

#include "trace_control.h"


#if THREAD_POOL_VERBOSE && RTPS_GLOBAL_VERBOSE
#include "rtps/utils/printutils.h"
#define THREAD_POOL_LOG(...) RTPS_LOG("ThreadPool", THREAD_POOL_VERBOSE, __VA_ARGS__)
#else
#define THREAD_POOL_LOG(...) RTPS_TRACE_LOG_EMIT("ThreadPool", __VA_ARGS__)
#endif

namespace rtps {

ThreadPool::ThreadPool(receiveJumppad_fp receiveCallback, void *callee)
    : m_receiveJumppad(receiveCallback), m_callee(callee) {

  if (!m_queueOutgoing.init() || !m_queueIncoming.init()) {
    return;
  }
  auto inputErr = m_readerNotificationSem.sem_new(0);
  auto outputErr = m_writerNotificationSem.sem_new(0);

  if (inputErr != 0 || outputErr != 0) {
    THREAD_POOL_LOG("ThreadPool: Failed to create Semaphores.\n");
  }

  if (mutex_new(&m_timedOutgoingMutex) != EMB_ERR_OK) {
    THREAD_POOL_LOG("ThreadPool: Failed to create timed queue mutex.\n");
  }
}

ThreadPool::~ThreadPool() {
  std::cerr << "[ThreadPool] ~dtor running=" << (m_running ? 1 : 0) << std::endl;
  if (m_running) {
    std::cerr << "[ThreadPool] ~dtor: stopping threads" << std::endl;
    stopThreads();
    rtps::sleep_for(500);
    std::cerr << "[ThreadPool] ~dtor: stop complete" << std::endl;
  }

  if (m_readerNotificationSem.sem_valid()) {
    m_readerNotificationSem.sem_free();
  }
  if (m_writerNotificationSem.sem_valid()) {
    m_writerNotificationSem.sem_free();
  }
  if (mutex_valid(&m_timedOutgoingMutex)) {
    mutex_free(&m_timedOutgoingMutex);
  }
}

bool ThreadPool::startThreads() {
  if (m_running) {
    return true;
  }

  if(!m_readerNotificationSem.sem_valid() || !m_writerNotificationSem.sem_valid()) {
    return false;
  }

  THREAD_POOL_LOG("start %u reader/writer threads",
                  static_cast<unsigned>(m_writers.size()));
  m_running = true;
  for (auto &thread : m_writers) {
    // TODO ID, err check, waitOnStop
    // benTODOOLD might have to join if threads already existed
    thread = rtps::createThread("WriterThread", writerThreadFunction, this,
                            Config::THREAD_POOL_WRITER_STACKSIZE,
                            Config::THREAD_POOL_WRITER_PRIO);
  }

  for (auto &thread : m_readers) {
    // TODO ID, err check, waitOnStop
    thread = rtps::createThread("ReaderThread", readerThreadFunction, this,
                            Config::THREAD_POOL_READER_STACKSIZE,
                            Config::THREAD_POOL_READER_PRIO);
  }

  for (auto &thread : m_timedWriters) {
    thread = rtps::createThread("TimedWriterThread", timedWriterThreadFunction,
                                this, Config::THREAD_POOL_WRITER_STACKSIZE,
                                Config::THREAD_POOL_WRITER_PRIO);
  }
  return true;
}

void ThreadPool::stopThreads() {
  m_running = false;

  for(auto i = 0u; i < m_writers.size(); ++i) {
    m_writerNotificationSem.sem_signal();
  }
  for(auto i = 0u; i < m_readers.size(); ++i) {
    m_readerNotificationSem.sem_signal();
  }
  for (auto &thread : m_writers) {
    rtps::joinThread(thread);
  }
  for (auto &thread : m_readers) {
    rtps::joinThread(thread);
  }
  for (auto &thread : m_timedWriters) {
    rtps::joinThread(thread);
  }
  THREAD_POOL_LOG("stop threads done waiting");
}

void ThreadPool::clearQueues() {
  m_queueOutgoing.clear();
  {
    Lock lock{m_timedOutgoingMutex};
    m_queueTimedOutgoing.clear();
  }
  m_queueIncoming.clear();
}

bool ThreadPool::addWorkload(Writer *workload) {
  bool res = m_queueOutgoing.moveElementIntoBuffer(std::move(workload));
  if (res) {
    m_writerNotificationSem.sem_signal();
  } else {
    RTPS_TRACE_ALL_EVENT(threadpool_queue_drop, 0, 0ULL);
  }

  return res;
}

bool ThreadPool::addTimedWorkload(TimedWork *workload, uint32_t wakeup) {
  if (workload == nullptr) {
    return false;
  }

  Lock lock{m_timedOutgoingMutex};
  uint32_t effectiveWakeup = wakeup;

  // Keep only one queue entry per aggregator and preserve the earliest
  // activation time that was ever scheduled
  for (auto it = m_queueTimedOutgoing.begin(); it != m_queueTimedOutgoing.end();) {
    if (it->workload == workload) {
      if (timeEarlier(it->wakeup, effectiveWakeup)) {
        effectiveWakeup = it->wakeup;
      }
      it = m_queueTimedOutgoing.erase(it);
    } else {
      ++it;
    }
  }

  auto insertPos = m_queueTimedOutgoing.begin();
  while (insertPos != m_queueTimedOutgoing.end() &&
         !timeEarlier(effectiveWakeup, insertPos->wakeup)) {
    ++insertPos;
  }
  m_queueTimedOutgoing.insert(insertPos, TimedWork_t{workload, effectiveWakeup});
  return true;
}

bool ThreadPool::addNewPacket(PacketInfo &&packet) {
  const uint64_t eventId = packet.eventId;
  bool res = m_queueIncoming.moveElementIntoBuffer(std::move(packet));
  if (res) {
    m_readerNotificationSem.sem_signal();
  } else {
    RTPS_TRACE_ALL_EVENT(threadpool_queue_drop, 1, eventId);
  }
  RTPS_TRACE_PERF_EVENT(threadpool_queue_state,
      m_queueIncoming.size(),
      static_cast<uint16_t>(Config::THREAD_POOL_WORKLOAD_QUEUE_LENGTH),
      res ? 0 : 1,
      eventId);
  return res;
}

void ThreadPool::writerThreadFunction(void *arg) {
  auto pool = static_cast<ThreadPool *>(arg);
  if (pool == nullptr) {

    THREAD_POOL_LOG("nullptr passed to writer function\n");

    return;
  }

  pool->doWriterWork();
}

void ThreadPool::timedWriterThreadFunction(void *arg) {
  auto pool = static_cast<ThreadPool *>(arg);
  if (pool == nullptr) {
    THREAD_POOL_LOG("nullptr passed to timed writer function\n");
    return;
  }

  pool->doTimedWriterWork();
}

void ThreadPool::doWriterWork() {
  while (m_running) {
    Writer *workload;
    auto isWorkToDo = m_queueOutgoing.moveFirstInto(workload);
    if (!isWorkToDo) {
      m_writerNotificationSem.sem_wait();
      continue;
    }

    workload->progress();
  }
}

void ThreadPool::doTimedWriterWork() {
  while (m_running) {
    TimedWork_t dueWork{nullptr, 0};
    bool executeNow = false;

    const uint32_t now = rtps::timeNowMs();
    {
      Lock lock{m_timedOutgoingMutex};
      if (!m_queueTimedOutgoing.empty() &&
          rtps::timeReached(now, m_queueTimedOutgoing.front().wakeup)) {
        dueWork = m_queueTimedOutgoing.front();
        m_queueTimedOutgoing.pop_front();
        executeNow = true;
      }
    }

    if (executeNow) {
      if (dueWork.workload != nullptr) {
        dueWork.workload->onTimer();
      }
      continue;
    }

    // No due work right now
    rtps::sleep_for(1);
  }
}

bool ThreadPool::removeTimedWorkload(TimedWork *workload){
  Lock lock{m_timedOutgoingMutex};
  auto sizeBefore = m_queueTimedOutgoing.size();
  m_queueTimedOutgoing.remove_if([workload] (auto &element) {
    return element.workload == workload;
  });
  return m_queueTimedOutgoing.size() < sizeBefore;
}

void ThreadPool::readCallback(void *args, Ip4Port_t destPort, std::vector<uint8_t> &&p, const ip_struct_t * /*addr*/, Ip4Port_t port) {
  auto &pool = *static_cast<ThreadPool *>(args);

  PacketInfo packet;

  packet.destAddr = {0}; // not relevant
  packet.destPort = destPort;
  packet.srcPort = port;
  packet.eventId = generateEventId();
  packet.buffer = PBufWrapper{std::move(p)};

  THREAD_POOL_LOG("readCallback packet size=%zu eventId=%lu",
                  p.size(), static_cast<unsigned long>(packet.eventId));
  RTPS_TRACE_PERF_EVENT(threadpool_recv_packet, packet.eventId,
                        destPort, port, static_cast<uint32_t>(p.size()));

  if (!pool.addNewPacket(std::move(packet))) {
    THREAD_POOL_LOG("ThreadPool: dropped packet\n");
  }
}

void ThreadPool::readerThreadFunction(void *arg) {
  auto pool = static_cast<ThreadPool *>(arg);
  if (pool == nullptr) {

    THREAD_POOL_LOG("nullptr passed to reader function\n");

    return;
  }
  pool->doReaderWork();
}

void ThreadPool::doReaderWork() {

  while (m_running) {
    PacketInfo packet;
    auto isWorkToDo = m_queueIncoming.moveFirstInto(packet);
    if (!isWorkToDo) {
      m_readerNotificationSem.sem_wait();
      continue;
    }

    m_receiveJumppad(m_callee, const_cast<const PacketInfo &>(packet));
  }
}

} // namespace rtps
