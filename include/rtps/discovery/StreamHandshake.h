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

#ifndef RTPS_STREAMHANDSHAKE_H
#define RTPS_STREAMHANDSHAKE_H

#define SUPPRESS_UNICAST 0

#include "rtps/common/Locator.h"
#include "rtps/config.h"
#include "ucdr/microcdr.h"
#include <array>
#include <string>

namespace rtps {

struct StreamHandshake {
  Guid_t writerGuid;
  Guid_t readerGuid;
  ProtocolVersion_t version;
  VendorId_t vendor;
  uint16_t inlineQOS;
  uint16_t flags;
  uint8_t headerFormat;

  StreamHandshake()
      : writerGuid(GUID_UNKNOWN), readerGuid(GUID_UNKNOWN),
        version(PROTOCOLVERSION), vendor(VENDOR_UNKNOWN), inlineQOS(0),
        flags(0), headerFormat(static_cast<uint8_t>(StreamHeaderFormat_t::SIMPLE)) {}

  bool readFromUcdrBuffer(ucdrBuffer &buffer);
  bool serializeIntoUcdrBuffer(ucdrBuffer &buffer) const;
};

struct StreamAck {
  Guid_t writerGuid;
  Guid_t readerGuid;
  StreamId_t streamId;
  StreamStatus_t status;
  uint8_t headerFormat;

  StreamAck()
      : writerGuid(GUID_UNKNOWN), readerGuid(GUID_UNKNOWN), streamId(0),
        status(StreamStatus_t::ACK),
        headerFormat(static_cast<uint8_t>(StreamHeaderFormat_t::SIMPLE)) {}

  bool readFromUcdrBuffer(ucdrBuffer &buffer);
  bool serializeIntoUcdrBuffer(ucdrBuffer &buffer) const;
};



} // namespace rtps

#endif // RTPS_STREAMHANDSHAKE_H
