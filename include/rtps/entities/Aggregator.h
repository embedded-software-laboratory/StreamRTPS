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

#ifndef RTPS_AGGREGATOR_H
#define RTPS_AGGREGATOR_H

#include "rtps/ThreadPool.h"
#include "rtps/communication/NetworkDriver.h"
#include "rtps/communication/PacketInfo.h"
#include "rtps/common/types.h"
#include "rtps/config.h"
#include "rtps/utils/iptypes.h"
#include "rtps/common/Locator.h"
#include "rtps/utils/Lock.h"

#include <memory>
#include <vector>

namespace rtps {

class ThreadPool;
class PacketInfo;
class Aggregator;

inline constexpr Aggregator* INVALID_AGGREGATOR = nullptr;

class Aggregator : public TimedWork {
    public:
        using FlushCallback_fp = void (*)(void *arg, SequenceNumber_t maxSN);

        virtual void newSample(const PacketInfo& packet, uint32_t deadline,
                               SequenceNumber_t sn = SEQUENCENUMBER_UNKNOWN) = 0;
        virtual void progress() = 0;
        virtual AggregatorId_t getId() const = 0;
        void onTimer() override { progress(); }

        void setHeaderInfo(const GuidPrefix_t& prefix) {
            m_headerPrefix = prefix;
            m_prependHeader = true;
        }

        void setFlushCallback(FlushCallback_fp cb, void *arg) {
            m_flushCallback = cb;
            m_flushCallbackArg = arg;
        }

    protected:
        Mutex m_mutex;
        ThreadPool *mp_threadPool = nullptr;
        Locator m_targetLocator;
        PacketInfo m_assemblyBuffer;
        uint32_t m_messageCount = 0;
        AggregatorId_t m_id;
        GuidPrefix_t m_headerPrefix{};
        bool m_prependHeader = false;
        FlushCallback_fp m_flushCallback = nullptr;
        void *m_flushCallbackArg = nullptr;
        SequenceNumber_t m_maxBufferedSN = SEQUENCENUMBER_UNKNOWN;
};

template <class NetworkDriver> class DeadlineAggregatorT final : public Aggregator {
    public:

        DeadlineAggregatorT(AggregatorId_t id);
        ~DeadlineAggregatorT();

        bool init(ThreadPool *threadPool, NetworkDriver &driver);

        void newSample(const PacketInfo& packet, uint32_t deadline,
                       SequenceNumber_t sn = SEQUENCENUMBER_UNKNOWN) override;
        void progress() override;
        AggregatorId_t getId() const override;
    private:
        NetworkDriver* m_transport;
};

using DeadlineAggregator = DeadlineAggregatorT<DefaultDriver>;

template <class NetworkDriver> class PeriodicAggregatorT final : public Aggregator {
    public:

        PeriodicAggregatorT(AggregatorId_t id);
        ~PeriodicAggregatorT();

        bool init(ThreadPool *threadPool, NetworkDriver &driver);

        void newSample(const PacketInfo& packet, uint32_t period,
                       SequenceNumber_t sn = SEQUENCENUMBER_UNKNOWN) override;
        void progress() override;
        AggregatorId_t getId() const override;
    private:
        NetworkDriver* m_transport;
        uint32_t m_periodMs = 0;
};
using PeriodicAggregator = PeriodicAggregatorT<DefaultDriver>;

} // namespace rtps

#include "Aggregator.tpp"

#endif // RTPS_AGGREGATOR_H
