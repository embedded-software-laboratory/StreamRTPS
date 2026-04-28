#include <cassert>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>

#include "rtps/config/FeatureQOS.h"
#include "rtps/entities/StatefulWriter.h"
#include "rtps/entities/ReaderProxy.h"
#include "rtps/entities/Aggregator.h"
#include "rtps/common/Locator.h"
#include "rtps/common/types.h"
#include "rtps/ThreadPool.h"

using namespace rtps;

namespace {

struct RecordedSend {
  uint32_t destAddr;
  uint16_t destPort;
  uint32_t size;
};

class RecordingDriver {
public:
  bool sendPacket(const PacketInfo &packet) {
    RecordedSend rec;
    rec.destAddr = packet.destAddr.addr;
    rec.destPort = packet.destPort;
    rec.size = static_cast<uint32_t>(packet.buffer.spaceUsed());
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

ReaderProxy make_reader_proxy(uint8_t eid_key0, const Locator &loc) {
  Guid_t guid{};
  guid.prefix = GUIDPREFIX_UNKNOWN;
  guid.entityId.entityKind = EntityKind_t::USER_DEFINED_READER_WITHOUT_KEY;
  guid.entityId.entityKey[0] = eid_key0;
  guid.entityId.entityKey[1] = 0;
  guid.entityId.entityKey[2] = 0;

  ReaderProxy proxy;
  proxy.remoteReaderGuid = guid;
  proxy.remoteLocator = loc;
  proxy.remoteMulticastLocator.setInvalid();
  proxy.streamId = INVALID_STREAM_ID;
  proxy.payloadAggregatorId = INVALID_AGGREGATOR_ID;
  proxy.headerAggregatorId = INVALID_AGGREGATOR_ID;
  proxy.streamHeaderFormat = StreamHeaderFormat_t::SIMPLE;
  proxy.useMulticast = false;
  proxy.suppressUnicast = false;
  proxy.unknown_eid = false;
  return proxy;
}

TopicData make_topic_data() {
  TopicData td{};
  const char *name = "hb_agg_test";
  std::snprintf(td.topicName, sizeof(td.topicName), "%s", name);
  td.aggregation_support = 0;
  td.stream_support = 0;
  td.unicastLocator.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
  td.unicastLocator.port = 7400;
  td.unicastLocator.address[12] = 127;
  td.unicastLocator.address[13] = 0;
  td.unicastLocator.address[14] = 0;
  td.unicastLocator.address[15] = 1;
  return td;
}

void fill_payload(uint8_t *buf, size_t size, uint32_t seq) {
  for (size_t i = 0; i < size; ++i) {
    buf[i] = static_cast<uint8_t>((seq + i) & 0xFFu);
  }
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

template <typename Driver>
void basic_send_window(StatefulWriterT<Driver> &writer,
                       uint32_t num_samples) {
  uint8_t payload[8];
  for (uint32_t i = 0; i < num_samples; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    const CacheChange *cc =
        writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
    assert(cc != nullptr);
  }
}

void test_single_writer_progress_sends_data() {
  std::cout << "[test] single writer progress sends 1 data packet..."
            << std::endl;

  RecordingDriver driver;
  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  ReaderProxy proxy = make_reader_proxy(1, loc);
  assert(writer.addNewMatchedReader(proxy));

  basic_send_window(writer, 1);

  driver.reset();
  writer.progress();

  assert(driver.send_count() == 1);
}

void test_two_writers_progress_sends_data() {
  std::cout << "[test] two writers progress sends 2 data packets..."
            << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();

  StatefulWriterT<RecordingDriver> writer1;
  StatefulWriterT<RecordingDriver> writer2;

  bool ok1 = writer1.init(td, TopicKind_t::NO_KEY, nullptr, driver, false, qos);
  bool ok2 = writer2.init(td, TopicKind_t::NO_KEY, nullptr, driver, false, qos);
  assert(ok1 && ok2);

  // Let HB threads' first (empty) iterations pass
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 239, 0, 0, 1);
  ReaderProxy proxy1 = make_reader_proxy(1, loc);
  ReaderProxy proxy2 = make_reader_proxy(2, loc);
  assert(writer1.addNewMatchedReader(proxy1));
  assert(writer2.addNewMatchedReader(proxy2));

  basic_send_window(writer1, 3);
  basic_send_window(writer2, 2);

  driver.reset();
  writer1.progress();
  writer2.progress();

  assert(driver.send_count() == 2);
}

void test_no_readers_progress_sends_nothing() {
  std::cout << "[test] no readers, progress sends nothing..." << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, false, qos);
  assert(ok);

  basic_send_window(writer, 1);

  driver.reset();
  writer.progress();

  assert(driver.send_count() == 0);
}

void test_multiple_progress_increments() {
  std::cout << "[test] multiple progress calls increment send count..."
            << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  ReaderProxy proxy = make_reader_proxy(1, loc);
  assert(writer.addNewMatchedReader(proxy));

  basic_send_window(writer, 3);

  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);

  writer.progress();
  assert(driver.send_count() == 2);

  writer.progress();
  assert(driver.send_count() == 3);
}

void test_hb_aggregator_wiring() {
  std::cout << "[test] setHeartbeatAggregator wires proxy correctly..."
            << std::endl;

  RecordingDriver driver;
  RecordingDriver agg_driver;
  DummyPool pool;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  ReaderProxy proxy = make_reader_proxy(1, loc);
  assert(writer.addNewMatchedReader(proxy));

  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool agg_ok = agg.init(&pool, agg_driver);
  assert(agg_ok);

  writer.setHeartbeatAggregator(loc, &agg);

  // After wiring, the writer should recognize this locator
  assert(writer.hasLocator(loc));
  assert(agg.getId() == 1);
}

void test_progress_beyond_history() {
  std::cout << "[test] progress beyond history sends nothing..." << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, false, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  ReaderProxy proxy = make_reader_proxy(1, loc);
  assert(writer.addNewMatchedReader(proxy));

  basic_send_window(writer, 2);

  driver.reset();
  writer.progress(); // SN 1 → sent
  writer.progress(); // SN 2 → sent
  assert(driver.send_count() == 2);

  driver.reset();
  writer.progress(); // SN 3 → not in history
  assert(driver.send_count() == 0);
}

void test_multiple_readers_per_writer() {
  std::cout << "[test] multiple readers per writer, each gets one packet..."
            << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  // Use enfUnicast to avoid multicast pairing complexities
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, true, qos);
  assert(ok);

  // Let the HB thread's first (empty) iteration pass before adding proxies
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc1 = make_locator(7500, 10, 0, 0, 1);
  Locator loc2 = make_locator(7501, 10, 0, 0, 2);
  Locator loc3 = make_locator(7502, 10, 0, 0, 3);
  assert(writer.addNewMatchedReader(make_reader_proxy(1, loc1)));
  assert(writer.addNewMatchedReader(make_reader_proxy(2, loc2)));
  assert(writer.addNewMatchedReader(make_reader_proxy(3, loc3)));

  basic_send_window(writer, 1);

  driver.reset();
  writer.progress();
  // 1 sample × 3 readers = 3 sends
  assert(driver.send_count() == 3);
}

void test_remove_reader_reduces_send_count() {
  std::cout << "[test] remove reader reduces send count..." << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, true, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc1 = make_locator(7500, 10, 0, 0, 1);
  Locator loc2 = make_locator(7501, 10, 0, 0, 2);
  assert(writer.addNewMatchedReader(make_reader_proxy(1, loc1)));
  assert(writer.addNewMatchedReader(make_reader_proxy(2, loc2)));

  basic_send_window(writer, 2);

  // First progress: 2 readers → 2 sends
  driver.reset();
  writer.progress();
  assert(driver.send_count() == 2);

  // Remove reader 2
  Guid_t guid2{};
  guid2.prefix = GUIDPREFIX_UNKNOWN;
  guid2.entityId.entityKind = EntityKind_t::USER_DEFINED_READER_WITHOUT_KEY;
  guid2.entityId.entityKey[0] = 2;
  guid2.entityId.entityKey[1] = 0;
  guid2.entityId.entityKey[2] = 0;
  writer.removeReader(guid2);

  // Second progress: 1 reader → 1 send
  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);
}

void test_set_all_changes_to_unsent() {
  std::cout << "[test] setAllChangesToUnsent allows resend..." << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  assert(writer.addNewMatchedReader(make_reader_proxy(1, loc)));

  basic_send_window(writer, 3);

  // Consume all 3
  driver.reset();
  writer.progress();
  writer.progress();
  writer.progress();
  assert(driver.send_count() == 3);

  // 4th progress: nothing left
  driver.reset();
  writer.progress();
  assert(driver.send_count() == 0);

  // Reset
  writer.setAllChangesToUnsent();

  // Now resend from SN 1
  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);
  writer.progress();
  assert(driver.send_count() == 2);
  writer.progress();
  assert(driver.send_count() == 3);
}

void test_duplicate_reader_rejected() {
  std::cout << "[test] duplicate reader with same GUID rejected..." << std::endl;

  RecordingDriver driver;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, nullptr, driver, true, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  ReaderProxy proxy = make_reader_proxy(1, loc);
  assert(writer.addNewMatchedReader(proxy));

  // Second add with same GUID must fail
  bool dup = writer.addNewMatchedReader(proxy);
  assert(!dup);

  // Still only 1 reader: progress sends 1
  basic_send_window(writer, 1);
  driver.reset();
  writer.progress();
  assert(driver.send_count() == 1);
}

void test_payload_aggregator_with_streams_disabled() {
  std::cout
      << "[test] streams disabled: data bypasses payload aggregator..."
      << std::endl;

  RecordingDriver driver;
  RecordingDriver agg_driver;
  DummyPool pool;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  assert(writer.addNewMatchedReader(make_reader_proxy(1, loc)));

  DeadlineAggregatorT<RecordingDriver> agg(1);
  agg.init(&pool, agg_driver);
  writer.setPayloadAggregator(loc, &agg);

  basic_send_window(writer, 1);

  driver.reset();
  writer.progress();
  // Without streams, data goes directly through the driver, not the aggregator
  assert(driver.send_count() == 1);
  assert(agg_driver.sends.empty());
}

void test_flush_aggregators_sends_pending() {
  std::cout << "[test] flushAggregators sends pending aggregator data..."
            << std::endl;

  RecordingDriver driver;
  RecordingDriver agg_driver;
  DummyPool pool;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;
  qos.heartbeatAggregation = true;
  TopicData td = make_topic_data();
  StatefulWriterT<RecordingDriver> writer;
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  Locator loc = make_locator(7500, 10, 0, 0, 1);
  assert(writer.addNewMatchedReader(make_reader_proxy(1, loc)));

  DeadlineAggregatorT<RecordingDriver> agg(1);
  agg.init(&pool, agg_driver);
  writer.setPayloadAggregator(loc, &agg);

  // Manually feed data into the aggregator (simulating stream path)
  PacketInfo p{};
  p.destPort = 7500;
  p.destAddr.addr = 0x0100000A;
  p.srcPort = 7400;
  p.buffer.reserve(16);
  uint8_t tmp[16] = {};
  p.buffer.append(tmp, 16);
  agg.newSample(p, 100);

  // Nothing sent yet (deadline hasn't fired)
  assert(agg_driver.sends.empty());

  // Flush forces the aggregator to send
  writer.flushAggregators();
  assert(agg_driver.sends.size() == 1);
}

} // namespace

int main() {
  std::cout << "Running heartbeat aggregation tests..." << std::endl;
  test_single_writer_progress_sends_data();
  test_two_writers_progress_sends_data();
  test_no_readers_progress_sends_nothing();
  test_multiple_progress_increments();
  test_hb_aggregator_wiring();
  test_progress_beyond_history();
  test_multiple_readers_per_writer();
  test_remove_reader_reduces_send_count();
  test_set_all_changes_to_unsent();
  test_duplicate_reader_rejected();
  test_payload_aggregator_with_streams_disabled();
  test_flush_aggregators_sends_pending();
  std::cout << "All heartbeat aggregation tests passed." << std::endl;
  return 0;
}
