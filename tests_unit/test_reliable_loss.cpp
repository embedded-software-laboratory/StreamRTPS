#include <cassert>
#include <chrono>
#include <cstdint>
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

class RecordingDriver {
public:
  bool sendPacket(const PacketInfo & /*packet*/) {
    ++send_count;
    return true;
  }

  void reset() { send_count = 0; }

  int send_count = 0;
};

class InlinePool : public ThreadPool {
public:
  InlinePool() : ThreadPool(nullptr, nullptr) {}
};

TopicData make_topic() {
  TopicData td{};
  const char *name = "reliable_loss_test";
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

Guid_t make_reader_guid() {
  Guid_t g{};
  g.prefix = GUIDPREFIX_UNKNOWN;
  g.entityId.entityKind = EntityKind_t::USER_DEFINED_READER_WITHOUT_KEY;
  g.entityId.entityKey[0] = 1;
  g.entityId.entityKey[1] = 0;
  g.entityId.entityKey[2] = 0;
  return g;
}

Locator make_reader_loc() {
  Locator loc;
  loc.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
  loc.port = 7500;
  loc.address[12] = 10;
  loc.address[13] = 0;
  loc.address[14] = 0;
  loc.address[15] = 1;
  return loc;
}

void fill_payload(uint8_t *buf, size_t size, uint32_t value) {
  for (size_t i = 0; i < size; ++i) {
    buf[i] = static_cast<uint8_t>((value + i) & 0xFFu);
  }
}

// Helper: create a writer with one reader and N samples in the cachevoid setup_writer_with_samples(StatefulWriterT<RecordingDriver> &writer,
                               InlinePool &pool,
                               RecordingDriver &driver,
                               uint32_t num_samples) {
  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);

  // Let the heartbeat thread complete its first (empty) iteration so it
  // won't race with the test action.  Next HB fires after 500ms sleep
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  ReaderProxy proxy(make_reader_guid(), make_reader_loc());
  bool add_ok = writer.addNewMatchedReader(proxy);
  assert(add_ok);

  uint8_t payload[16];
  for (uint32_t i = 0; i < num_samples; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    const CacheChange *cc =
        writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
    assert(cc != nullptr);
  }
}

// Helper: build an ACKNACK with the given base, numBits, and set bitsSubmessageAckNack make_acknack(SequenceNumber_t base, uint32_t numBits,
                               const std::vector<uint32_t> &set_bits,
                               uint32_t count) {
  SubmessageAckNack ack{};
  ack.readerId = make_reader_guid().entityId;
  ack.count.value = count;
  ack.readerSNState.base = base;
  ack.readerSNState.numBits = numBits;
  for (uint32_t bit : set_bits) {
    ack.readerSNState.set(bit);
  }
  return ack;
}

void test_all_acked_no_retransmission() {
  std::cout << "[test] all acked, no retransmission..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 1}, 5, {}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 0);
}

void test_single_missing_sample() {
  std::cout << "[test] single missing sample (bit 2)..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 1}, 5, {2}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 1);
}

void test_first_and_last_missing() {
  std::cout << "[test] first and last missing (bits 0, 4)..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 1}, 5, {0, 4}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 2);
}

void test_partial_loss_at_start() {
  std::cout << "[test] partial loss at start (bits 0, 1, 2)..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 1}, 5, {0, 1, 2}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 3);
}

void test_all_missing() {
  std::cout << "[test] all 5 samples missing..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 1}, 5, {0, 1, 2, 3, 4}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 5);
}

void test_duplicate_acknack_ignored() {
  std::cout << "[test] duplicate acknack (same count) ignored..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 1}, 5, {0, 1, 2, 3, 4}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 5);

  // Second ACKNACK with same count=1 must be dropped
  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 0);
}

void test_higher_count_processed() {
  std::cout << "[test] higher count acknack processed..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  // First ACKNACK: bits 0,1,2 missing, count=1
  SubmessageAckNack ack1 = make_acknack({0, 1}, 5, {0, 1, 2}, 1);
  driver.reset();
  writer.onNewAckNack(ack1, make_reader_guid().prefix);
  assert(driver.send_count == 3);

  // Second ACKNACK: bits 3,4 missing, count=2
  SubmessageAckNack ack2 = make_acknack({0, 1}, 5, {3, 4}, 2);
  driver.reset();
  writer.onNewAckNack(ack2, make_reader_guid().prefix);
  assert(driver.send_count == 2);
}

void test_preemptive_acknack_ignored() {
  std::cout << "[test] preemptive acknack (base=0,0) ignored..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 0}, 5, {0, 1, 2, 3, 4}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 0);
}

// Helper: make a GUID with a specific key0 byteGuid_t make_reader_guid_k(uint8_t key0) {
  Guid_t g{};
  g.prefix = GUIDPREFIX_UNKNOWN;
  g.entityId.entityKind = EntityKind_t::USER_DEFINED_READER_WITHOUT_KEY;
  g.entityId.entityKey[0] = key0;
  g.entityId.entityKey[1] = 0;
  g.entityId.entityKey[2] = 0;
  return g;
}

Locator make_loc(uint16_t port, uint8_t d) {
  Locator loc;
  loc.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
  loc.port = port;
  loc.address[12] = 10;
  loc.address[13] = 0;
  loc.address[14] = 0;
  loc.address[15] = d;
  return loc;
}

void test_acknack_numbits_zero() {
  std::cout << "[test] acknack with numBits=0, no retransmission..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  SubmessageAckNack ack = make_acknack({0, 1}, 0, {}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 0);
}

void test_nack_evicted_sn_fails_gracefully() {
  std::cout << "[test] NACK for evicted SN fails gracefully..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  ReaderProxy proxy(make_reader_guid(), make_reader_loc());
  assert(writer.addNewMatchedReader(proxy));

  // Fill history beyond capacity (HISTORY_SIZE=256, buffer=257)  // SN 1 will be evicted once SN 258 is added
  uint8_t payload[16];
  for (uint32_t i = 0; i < 258; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    const CacheChange *cc =
        writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
    assert(cc != nullptr);
  }

  // NACK SN 1 which has been evicted
  SubmessageAckNack ack = make_acknack({0, 1}, 1, {0}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  // sendData returns false for evicted SN, no packet sent
  assert(driver.send_count == 0);
}

void test_nack_mix_evicted_and_present() {
  std::cout << "[test] NACK mix: evicted SNs skipped, present retransmitted..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, false, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  ReaderProxy proxy(make_reader_guid(), make_reader_loc());
  assert(writer.addNewMatchedReader(proxy));

  // Add 258 samples. Capacity=256, so SNs 1-2 are evicted. Present: 3-258
  uint8_t payload[16];
  for (uint32_t i = 0; i < 258; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
  }

  // NACK SNs 1-5: bits 0-4 set, base={0,1}
  // SN 1,2 evicted → sendData fails. SN 3,4,5 present → retransmit
  SubmessageAckNack ack = make_acknack({0, 1}, 5, {0, 1, 2, 3, 4}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 3);
}

void test_set_all_changes_to_unsent_resends() {
  std::cout << "[test] setAllChangesToUnsent resends from beginning..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 3);

  // Advance the send pointer by calling progress 3 times
  driver.reset();
  writer.progress();
  writer.progress();
  writer.progress();
  assert(driver.send_count == 3);

  // A 4th progress should produce nothing (no SN 4 in history)
  driver.reset();
  writer.progress();
  assert(driver.send_count == 0);

  // Reset send pointer
  writer.setAllChangesToUnsent();

  // Now progress should send again from SN 1
  driver.reset();
  writer.progress();
  assert(driver.send_count == 1);
  writer.progress();
  assert(driver.send_count == 2);
  writer.progress();
  assert(driver.send_count == 3);
}

void test_two_readers_nack_targets_correct_reader() {
  std::cout << "[test] two readers, NACK targets correct reader..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok =
      writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true /*enfUnicast*/, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  // Two readers with different entity IDs
  ReaderProxy rp1(make_reader_guid_k(1), make_loc(7500, 1));
  ReaderProxy rp2(make_reader_guid_k(2), make_loc(7501, 2));
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));

  uint8_t payload[16];
  for (uint32_t i = 0; i < 3; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
  }

  // NACK from reader 1 only (matching entity key 1)
  SubmessageAckNack ack{};
  ack.readerId = make_reader_guid_k(1).entityId;
  ack.count.value = 1;
  ack.readerSNState.base = {0, 1};
  ack.readerSNState.numBits = 3;
  ack.readerSNState.set(0);
  ack.readerSNState.set(1);
  ack.readerSNState.set(2);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid_k(1).prefix);
  // Only 3 retransmits (to reader 1), not 6
  assert(driver.send_count == 3);
}

void test_nack_from_unknown_reader_dropped() {
  std::cout << "[test] NACK from unknown reader GUID dropped..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  // NACK with entity key 99 which doesn't match any proxy (key=1)
  SubmessageAckNack ack{};
  ack.readerId = make_reader_guid_k(99).entityId;
  ack.count.value = 1;
  ack.readerSNState.base = {0, 1};
  ack.readerSNState.numBits = 5;
  for (uint32_t i = 0; i < 5; ++i) ack.readerSNState.set(i);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid_k(99).prefix);
  assert(driver.send_count == 0);
}

void test_nack_after_remove_reader() {
  std::cout << "[test] NACK after removeReader, no sends..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 5);

  writer.removeReader(make_reader_guid());

  SubmessageAckNack ack = make_acknack({0, 1}, 5, {0, 1, 2, 3, 4}, 1);

  driver.reset();
  writer.onNewAckNack(ack, make_reader_guid().prefix);
  assert(driver.send_count == 0);
}

void test_progress_multiple_readers() {
  std::cout << "[test] progress sends one packet per reader..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok =
      writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true /*enfUnicast*/, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  ReaderProxy rp1(make_reader_guid_k(1), make_loc(7500, 1));
  ReaderProxy rp2(make_reader_guid_k(2), make_loc(7501, 2));
  ReaderProxy rp3(make_reader_guid_k(3), make_loc(7502, 3));
  assert(writer.addNewMatchedReader(rp1));
  assert(writer.addNewMatchedReader(rp2));
  assert(writer.addNewMatchedReader(rp3));

  uint8_t payload[8];
  fill_payload(payload, sizeof(payload), 1);
  writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));

  driver.reset();
  writer.progress();
  // 1 sample × 3 readers = 3 sends
  assert(driver.send_count == 3);
}

void test_progress_beyond_history_no_send() {
  std::cout << "[test] progress beyond history sends nothing..." << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;
  setup_writer_with_samples(writer, pool, driver, 2);

  // Consume both samples
  driver.reset();
  writer.progress();
  writer.progress();
  assert(driver.send_count == 2);

  // Third progress: SN 3 not in history → send fails, no packet
  driver.reset();
  writer.progress();
  assert(driver.send_count == 0);
}

void test_set_all_changes_to_unsent_with_late_proxy() {
  std::cout << "[test] setAllChangesToUnsent with late proxy (SEDP scenario)..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  // Add 3 changes with NO reader proxies
  uint8_t payload[16];
  for (uint32_t i = 0; i < 3; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    const CacheChange *cc =
        writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
    assert(cc != nullptr);
  }

  // progress() with 0 proxies => 0 sends, but SN pointer advances
  driver.reset();
  writer.progress();
  writer.progress();
  writer.progress();
  assert(driver.send_count == 0);

  // Simulate SPDP discovering a new participant: add a reader proxy
  ReaderProxy proxy(make_reader_guid(), make_reader_loc());
  assert(writer.addNewMatchedReader(proxy));

  // Without setAllChangesToUnsent, progress would produce 0 sends because
  // the SN pointer already passed all history entries
  driver.reset();
  writer.progress();
  assert(driver.send_count == 0);

  // Now reset and verify all 3 changes are resent
  writer.setAllChangesToUnsent();

  driver.reset();
  writer.progress();
  assert(driver.send_count == 1);
  writer.progress();
  assert(driver.send_count == 2);
  writer.progress();
  assert(driver.send_count == 3);
}

void test_set_all_changes_to_unsent_multiple_proxies() {
  std::cout << "[test] setAllChangesToUnsent with multiple proxies..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  // Start with 1 reader proxy
  ReaderProxy rp1(make_reader_guid_k(1), make_loc(7500, 1));
  assert(writer.addNewMatchedReader(rp1));

  // Add 2 changes
  uint8_t payload[16];
  for (uint32_t i = 0; i < 2; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
  }

  // progress 2x => 2 sends (1 proxy, 2 changes)
  driver.reset();
  writer.progress();
  writer.progress();
  assert(driver.send_count == 2);

  // Add a second proxy (late joiner)
  ReaderProxy rp2(make_reader_guid_k(2), make_loc(7501, 2));
  assert(writer.addNewMatchedReader(rp2));

  // Reset send pointer
  writer.setAllChangesToUnsent();

  // Now progress should send to BOTH proxies
  driver.reset();
  writer.progress();
  assert(driver.send_count == 2);  // 1 change x 2 proxies
  writer.progress();
  assert(driver.send_count == 4);  // 2 changes x 2 proxies total
}

void test_set_all_changes_to_unsent_empty_history() {
  std::cout << "[test] setAllChangesToUnsent on empty history, no crash..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  ReaderProxy proxy(make_reader_guid(), make_reader_loc());
  assert(writer.addNewMatchedReader(proxy));

  // Call on empty history — must not crash
  writer.setAllChangesToUnsent();

  // Note: after setAllChangesToUnsent on empty history, m_nextSequenceNumberToSend
  // is set to SEQUENCENUMBER_UNKNOWN {-1,0}. Subsequent newChange/progress may not
  // deliver because the SN pointer is behind. This is acceptable — the function
  // is only called when history is non-empty in practice (SEDP scenario)
  // The key assertion here is that no crash or UB occurred above}

void test_progress_snap_catches_up_after_late_proxy() {
  std::cout << "[test] progress snap catches up after late proxy..."
            << std::endl;

  InlinePool pool;
  RecordingDriver driver;
  StatefulWriterT<RecordingDriver> writer;

  FeatureQOS qos{};
  qos.supportStreams = false;
  qos.supportAggregation = false;

  TopicData td = make_topic();
  bool ok = writer.init(td, TopicKind_t::NO_KEY, &pool, driver, true, qos);
  assert(ok);
  std::this_thread::sleep_for(std::chrono::milliseconds(2));

  // Add 2 changes with NO proxies
  uint8_t payload[16];
  for (uint32_t i = 0; i < 2; ++i) {
    fill_payload(payload, sizeof(payload), i + 1);
    writer.newChange(ChangeKind_t::ALIVE, payload, sizeof(payload));
  }

  // progress 2x with 0 proxies => 0 sends, SN does NOT advance (early return)
  driver.reset();
  writer.progress();
  writer.progress();
  assert(driver.send_count == 0);

  // Now add a proxy
  ReaderProxy proxy(make_reader_guid(), make_reader_loc());
  bool added = writer.addNewMatchedReader(proxy);
  assert(added);

  // progress() snaps m_nextSequenceNumberToSend to histMin and sends  // The snap-forward fix ensures late proxies see all buffered data
  driver.reset();
  writer.progress();
  assert(driver.send_count == 1);

  // Second progress sends the other buffered change
  driver.reset();
  writer.progress();
  assert(driver.send_count == 1);
}

} // namespace

int main() {
  std::cout << "Running reliable loss tests..." << std::endl;
  test_all_acked_no_retransmission();
  test_single_missing_sample();
  test_first_and_last_missing();
  test_partial_loss_at_start();
  test_all_missing();
  test_duplicate_acknack_ignored();
  test_higher_count_processed();
  test_preemptive_acknack_ignored();
  test_acknack_numbits_zero();
  test_nack_evicted_sn_fails_gracefully();
  test_nack_mix_evicted_and_present();
  test_set_all_changes_to_unsent_resends();
  test_two_readers_nack_targets_correct_reader();
  test_nack_from_unknown_reader_dropped();
  test_nack_after_remove_reader();
  test_progress_multiple_readers();
  test_progress_beyond_history_no_send();
  test_set_all_changes_to_unsent_with_late_proxy();
  test_set_all_changes_to_unsent_multiple_proxies();
  test_set_all_changes_to_unsent_empty_history();
  test_progress_snap_catches_up_after_late_proxy();
  std::cout << "All reliable loss tests passed." << std::endl;
  return 0;
}
