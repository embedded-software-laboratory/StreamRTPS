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

#ifndef RTPS_STREAM_H
#define RTPS_STREAM_H

#include "rtps/discovery/TopicData.h"
#include "rtps/entities/ReaderProxy.h"
#include "rtps/storages/CacheChange.h"

namespace rtps {

struct Stream_t {
  StreamId_t id = 0;
  Guid_t m_readerGuid;
  Guid_t m_writerGuid;
  rtps::VendorId_t vendorId;
  StreamHeaderFormat_t headerFormat = StreamHeaderFormat_t::SIMPLE;
  bool isReliable = false;

  Stream_t() : m_readerGuid(GUID_UNKNOWN), m_writerGuid(GUID_UNKNOWN) {}

  explicit Stream_t(const StreamHandshake &shake)
      : m_readerGuid(shake.readerGuid), m_writerGuid(shake.writerGuid),
        vendorId(shake.vendor),
        headerFormat(static_cast<StreamHeaderFormat_t>(shake.headerFormat)) {}
};

using ReceiveStream_t = Stream_t;
using TransmitStream_t = Stream_t;
} // namespace rtps


#endif
