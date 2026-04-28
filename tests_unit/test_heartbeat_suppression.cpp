#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <thread>
#include <vector>

#include "rtps/entities/StatefulWriter.h"
#include "rtps/entities/ReaderProxy.h"
#include "rtps/config/FeatureQOS.h"
#include "rtps/common/Locator.h"
#include "rtps/common/types.h"
#include "rtps/ThreadPool.h"

using namespace rtps;

namespace {

struct RecordedSend {
  uint32_t destAddr;
  uint16_t destPort;
};

class RecordingDriver {
public:
  bool sendPacket(const PacketInfo &packet) {
    RecordedSend rec;
    rec.destAddr = packet.destAddr.addr;
    rec.destPort = packet.destPort;
    sends.push_back(rec);
    return true;
  }

  void reset() { sends.clear(); }
  int send_count() const { return static_cast<int>(sends.size()); }

  std::vector<RecordedSend> sends;
};

class DummyPool : public ThreadPool {
public:
  DummyPool() : ThreadPool(nullptr, nullptr) {}
};

TopicData make_topic() {
  TopicData td{};
  const char *name = "hb_suppress_test";
  std::snprintf(td.topicName, sizeof(td.topicName), "%s", name);
  td.stream_support = 0;
  td.aggregation_support = 0;
  td.unicastLocator.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
  td.unicastLocator.port = 7400;
  td.unicastLocator.address[12] = 127;
  td.unicastLocator.address[13] = 0;
  td.unicastLocator.address[14] = 0;
  td.unicastLocator.address[15] = 1;
  return td;
}

Locator make_locator(uint16_t port, uint8_t a, uint8_t b, uint8_t c,
                     uint8_t d) {
  Locator loc;
  loc.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
  loc.port = port;
  loc.address[12] = a;
  loc.address[13] = b;
  loc.address[14] = c;
  loc.address[15] = d;
  return loc;
}

Guid_t make_guid(uint8_t key0) {
  Guid_t g{};
  g.prefix = GUIDPREFIX_UNKNOWN;
  g.entityId.entityKind = EntityKind_t::USER_DEFINED_READER_WITHOUT_KEY;
  g.entityId.entityKey[0] = key0;
  g.entityId.entityKey[1] = 0;
  g.entityId.entityKey[2] = 0;
  return g;
}

ReaderProxy make_proxy(uint8_t key0, const Locator &uni) {
  ReaderProxy rp;
  rp.remoteReaderGuid = make_guid(key0);
  rp.remoteLocator = uni;
  rp.remoteMulticastLocator.setInvalid();
  rp.streamId = INVALID_STREAM_ID;
  rp.payloadAggregatorId = INVALID_AGGREGATOR_ID;
  rp.headerAggregatorId = INVALID_AGGREGATOR_ID;
  rp.streamHeaderFormat = StreamHeaderFormat_t::SIMPLE;
  rp.useMulticast = false;
  rp.suppressUnicast = false;
  rp.unknown_eid = false;
  return rp;
}

ReaderProxy make_proxy_with_mcast(uint8_t key0, const Locator &uni,
                                  const Locator &mcast) {
  ReaderProxy rp = make_proxy(key0, uni);
  rp.remoteMulticastLocator = mcast;
  return rp;
}

void fill_payload(uint8_t *buf, size_t size, uint32_t value) {
  for (size_t i = 0; i < size; ++i) {
    buf[i] = static_cast<uint8_t>((value + i) & 0xFFu);
  }
}

void add_one_sample(StatefulWriterT<RecordingDriver> &writer) {
  uint8_t payload[8];
  fill_payload(payload, sizeof(payload), 1);
  const CacheChange *cc =
      writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
  assert(cc != nullptr);
}

uint32_t ip4_to_uint(uint8_t a, uint8_t b, uint8_t c, uint8_t d) {
  return static_cast<uint32_t>(a) | (static_cast<uint32_t>(b) << 8) |
         (static_cast<uint32_t>(c) << 16) | (static_cast<uint32_t>(d) << 24);
}

void test_two_readers_multicast_paired_one_send() {
  std::cout << "[test] two readers multicast paired, one send..." << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  ReaderProxy rp2 = make_proxy_with_mcast(2, uni2, mcast);
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  assert(driver.send_count() == 1);
  // The single send goes to the multicast address
  assert(driver.sends[0].destAddr == ip4_to_uint(239, 0, 0, 1));
}

void test_two_readers_no_multicast_two_sends() {
  std::cout << "[test] two readers no multicast, two unicast sends..."
            << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);

  ReaderProxy rp1 = make_proxy(1, uni1);
  ReaderProxy rp2 = make_proxy(2, uni2);
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  assert(driver.send_count() == 2);
  // Both sends go to unicast addresses (order depends on proxy iteration)
  uint32_t addr1 = ip4_to_uint(10, 0, 0, 1);
  uint32_t addr2 = ip4_to_uint(10, 0, 0, 2);
  bool has_uni1 = false, has_uni2 = false;
  for (const auto &s : driver.sends) {
    if (s.destAddr == addr1) has_uni1 = true;
    if (s.destAddr == addr2) has_uni2 = true;
  }
  assert(has_uni1 && has_uni2);
}

void test_single_reader_multicast_no_partner_unicast() {
  std::cout << "[test] single reader multicast, no partner, sends unicast..."
            << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  assert(writer.addNewMatchedReader(rp1));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  assert(driver.send_count() == 1);
  // Send goes to unicast, not multicast
  assert(driver.sends[0].destAddr == ip4_to_uint(10, 0, 0, 1));
}

void test_mixed_one_multicast_one_without() {
  std::cout << "[test] mixed: one with multicast, one without => 2 unicast..."
            << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  ReaderProxy rp2 = make_proxy(2, uni2); // no multicast
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  assert(driver.send_count() == 2);
  // Neither send should go to the multicast address
  uint32_t mcast_addr = ip4_to_uint(239, 0, 0, 1);
  for (const auto &s : driver.sends) {
    assert(s.destAddr != mcast_addr);
  }
}

void test_enforce_unicast_ignores_multicast() {
  std::cout << "[test] enforce unicast ignores multicast pairing..."
            << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  // enfUnicast=true: manageSendOptions is never called
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  ReaderProxy rp2 = make_proxy_with_mcast(2, uni2, mcast);
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  assert(driver.send_count() == 2);
  // Both go to unicast addresses
  uint32_t mcast_addr = ip4_to_uint(239, 0, 0, 1);
  for (const auto &s : driver.sends) {
    assert(s.destAddr != mcast_addr);
  }
}

void test_three_readers_two_paired_one_unicast() {
  std::cout
      << "[test] 3 readers: 2 multicast-paired + 1 unicast => 2 sends..."
      << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);
  Locator uni3 = make_locator(7502, 10, 0, 0, 3);
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  ReaderProxy rp2 = make_proxy_with_mcast(2, uni2, mcast);
  ReaderProxy rp3 = make_proxy(3, uni3); // no multicast
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));
  assert(writer.addNewMatchedReader(rp3));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  // 1 multicast + 1 unicast = 2 total sends
  assert(driver.send_count() == 2);

  uint32_t mcast_addr = ip4_to_uint(239, 0, 0, 1);
  uint32_t uni3_addr = ip4_to_uint(10, 0, 0, 3);
  bool saw_mcast = false, saw_uni3 = false;
  for (const auto &s : driver.sends) {
    if (s.destAddr == mcast_addr) saw_mcast = true;
    if (s.destAddr == uni3_addr) saw_uni3 = true;
  }
  assert(saw_mcast);
  assert(saw_uni3);
}

void test_two_multicast_groups() {
  std::cout << "[test] two multicast groups => 2 multicast sends..."
            << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);
  Locator uni3 = make_locator(7502, 10, 0, 0, 3);
  Locator uni4 = make_locator(7503, 10, 0, 0, 4);
  Locator mcast_a = make_locator(7600, 239, 0, 0, 1);
  Locator mcast_b = make_locator(7601, 239, 0, 0, 2);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast_a);
  ReaderProxy rp2 = make_proxy_with_mcast(2, uni2, mcast_a);
  ReaderProxy rp3 = make_proxy_with_mcast(3, uni3, mcast_b);
  ReaderProxy rp4 = make_proxy_with_mcast(4, uni4, mcast_b);
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));
  assert(writer.addNewMatchedReader(rp3));
  assert(writer.addNewMatchedReader(rp4));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  // 2 multicast sends (one per group)
  assert(driver.send_count() == 2);

  uint32_t mcast_a_addr = ip4_to_uint(239, 0, 0, 1);
  uint32_t mcast_b_addr = ip4_to_uint(239, 0, 0, 2);
  bool saw_a = false, saw_b = false;
  for (const auto &s : driver.sends) {
    if (s.destAddr == mcast_a_addr) saw_a = true;
    if (s.destAddr == mcast_b_addr) saw_b = true;
  }
  assert(saw_a);
  assert(saw_b);
}

void test_same_unicast_ip_no_pairing() {
  std::cout << "[test] same unicast IP, different ports => no pairing..."
            << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  // Same IP 10.0.0.1 but different ports
  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 1); // same IP!
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  ReaderProxy rp2 = make_proxy_with_mcast(2, uni2, mcast);
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  add_one_sample(writer);

  driver.reset();
  writer.progress();

  // manageSendOptions pairs by different unicast IPs. Same IP = no partner  // Both readers get useMulticast=false, suppressUnicast=false → 2 unicast
  assert(driver.send_count() == 2);
  uint32_t mcast_addr = ip4_to_uint(239, 0, 0, 1);
  for (const auto &s : driver.sends) {
    assert(s.destAddr != mcast_addr);
  }
}

void test_remove_from_pair_falls_back_to_unicast() {
  std::cout << "[test] remove from pair => remaining uses unicast..."
            << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  ReaderProxy rp2 = make_proxy_with_mcast(2, uni2, mcast);
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  // Before removal: paired → 1 multicast send
  add_one_sample(writer);
  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);
  assert(driver.sends[0].destAddr == ip4_to_uint(239, 0, 0, 1));

  // Remove reader 2. resetSendOptions recalculates: reader 1 alone, no partner
  writer.removeReader(make_guid(2));

  // Need a fresh sample for the next SN (progress incremented the pointer)
  uint8_t payload[8];
  fill_payload(payload, sizeof(payload), 2);
  writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));

  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);
  // Now goes to unicast, not multicast
  assert(driver.sends[0].destAddr == ip4_to_uint(10, 0, 0, 1));
}

void test_remove_and_readd_reader() {
  std::cout << "[test] remove then re-add reader, clean state..." << std::endl;

  DummyPool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator uni1 = make_locator(7500, 10, 0, 0, 1);
  Locator uni2 = make_locator(7501, 10, 0, 0, 2);
  Locator mcast = make_locator(7600, 239, 0, 0, 1);

  ReaderProxy rp1 = make_proxy_with_mcast(1, uni1, mcast);
  ReaderProxy rp2 = make_proxy_with_mcast(2, uni2, mcast);
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  // Paired: 1 multicast send
  add_one_sample(writer);
  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);

  // Remove reader 2, then re-add it
  writer.removeReader(make_guid(2));
  assert(writer.addNewMatchedReader(rp2));

  // Should be paired again: 1 multicast send
  uint8_t payload[8];
  fill_payload(payload, sizeof(payload), 2);
  writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));

  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);
  assert(driver.sends[0].destAddr == ip4_to_uint(239, 0, 0, 1));
}

} // namespace

int main() {
  std::cout << "Running heartbeat suppression tests..." << std::endl;
  test_two_readers_multicast_paired_one_send();
  test_two_readers_no_multicast_two_sends();
  test_single_reader_multicast_no_partner_unicast();
  test_mixed_one_multicast_one_without();
  test_enforce_unicast_ignores_multicast();
  test_three_readers_two_paired_one_unicast();
  test_two_multicast_groups();
  test_same_unicast_ip_no_pairing();
  test_remove_from_pair_falls_back_to_unicast();
  test_remove_and_readd_reader();
  std::cout << "All heartbeat suppression tests passed." << std::endl;
  return 0;
}
