#include "rtps/discovery/StreamHandshake.h"

using rtps::StreamAck;
using rtps::StreamHandshake;

namespace {
bool serializeGuid(ucdrBuffer &buffer, const rtps::Guid_t &guid) {
  return ucdr_serialize_array_uint8_t(&buffer, guid.prefix.id.data(),
                                      guid.prefix.id.size()) &&
         ucdr_serialize_array_uint8_t(&buffer, guid.entityId.entityKey.data(),
                                      guid.entityId.entityKey.size()) &&
         ucdr_serialize_uint8_t(
             &buffer, static_cast<uint8_t>(guid.entityId.entityKind));
}

bool deserializeGuid(ucdrBuffer &buffer, rtps::Guid_t &guid) {
  return ucdr_deserialize_array_uint8_t(&buffer, guid.prefix.id.data(),
                                        guid.prefix.id.size()) &&
         ucdr_deserialize_array_uint8_t(&buffer, guid.entityId.entityKey.data(),
                                        guid.entityId.entityKey.size()) &&
         ucdr_deserialize_uint8_t(
             &buffer, reinterpret_cast<uint8_t *>(&guid.entityId.entityKind));
}
} // namespace

bool StreamHandshake::readFromUcdrBuffer(ucdrBuffer &buffer) {
  return deserializeGuid(buffer, writerGuid) &&
         deserializeGuid(buffer, readerGuid) &&
         ucdr_deserialize_uint8_t(&buffer, &version.major) &&
         ucdr_deserialize_uint8_t(&buffer, &version.minor) &&
         ucdr_deserialize_array_uint8_t(&buffer, vendor.vendorId.data(),
                                        vendor.vendorId.size()) &&
         ucdr_deserialize_uint16_t(&buffer, &inlineQOS) &&
         ucdr_deserialize_uint16_t(&buffer, &flags) &&
         ucdr_deserialize_uint8_t(&buffer, &headerFormat);
}

bool StreamHandshake::serializeIntoUcdrBuffer(ucdrBuffer &buffer) const {
  return serializeGuid(buffer, writerGuid) && serializeGuid(buffer, readerGuid) &&
         ucdr_serialize_uint8_t(&buffer, version.major) &&
         ucdr_serialize_uint8_t(&buffer, version.minor) &&
         ucdr_serialize_array_uint8_t(&buffer, vendor.vendorId.data(),
                                      vendor.vendorId.size()) &&
         ucdr_serialize_uint16_t(&buffer, inlineQOS) &&
         ucdr_serialize_uint16_t(&buffer, flags) &&
         ucdr_serialize_uint8_t(&buffer, headerFormat);
}

bool StreamAck::readFromUcdrBuffer(ucdrBuffer &buffer) {
  return deserializeGuid(buffer, writerGuid) &&
         deserializeGuid(buffer, readerGuid) &&
         ucdr_deserialize_uint32_t(&buffer, &streamId) &&
         ucdr_deserialize_uint32_t(&buffer,
                                   reinterpret_cast<uint32_t *>(&status)) &&
         ucdr_deserialize_uint8_t(&buffer, &headerFormat);
}

bool StreamAck::serializeIntoUcdrBuffer(ucdrBuffer &buffer) const {
  return serializeGuid(buffer, writerGuid) && serializeGuid(buffer, readerGuid) &&
         ucdr_serialize_uint32_t(&buffer, streamId) &&
         ucdr_serialize_uint32_t(&buffer, static_cast<uint32_t>(status)) &&
         ucdr_serialize_uint8_t(&buffer, headerFormat);
}
