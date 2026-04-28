#include <cassert>
#include <cstdint>
#include <iostream>
#include <vector>

#include "rtps/entities/Aggregator.h"
#include "rtps/ThreadPool.h"

using namespace rtps;

namespace {

struct SentPacket {
  uint32_t size = 0;
};

class RecordingDriver {
public:
  bool sendPacket(const PacketInfo &packet) {
    SentPacket rec;
    rec.size = static_cast<uint32_t>(packet.buffer.spaceUsed());
    packets.push_back(rec);
    return true;
  }

  std::vector<SentPacket> packets;
};

void fill_packet(PacketInfo &p, uint32_t payload_size, uint32_t fill) {
  p.destPort = 7600;
  p.destAddr.addr = 0x0100007F; // 127.0.0.1
  p.srcPort = 7500;

  p.buffer.reserve(payload_size);
  std::vector<uint8_t> tmp(payload_size);
  for (uint32_t i = 0; i < payload_size; ++i) {
    tmp[i] = static_cast<uint8_t>((fill + i) & 0xFFu);
  }
  p.buffer.append(tmp.data(), static_cast<DataSize_t>(payload_size));
}

void test_deadline_single_sample_forwarded() {
  std::cout << "[test] DeadlineAggregator single sample forwarded..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  PacketInfo p1{};
  fill_packet(p1, 16, 1);

  agg.newSample(p1, 10);
  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 16);
}

void test_deadline_two_samples_batched() {
  std::cout << "[test] DeadlineAggregator batches two packets..." << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  PacketInfo p1{};
  PacketInfo p2{};
  fill_packet(p1, 16, 1);
  fill_packet(p2, 16, 2);

  agg.newSample(p1, 10);
  agg.newSample(p2, 10);

  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 32);
}

void test_deadline_three_samples_batched() {
  std::cout << "[test] DeadlineAggregator batches three packets..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  PacketInfo p1{}, p2{}, p3{};
  fill_packet(p1, 16, 1);
  fill_packet(p2, 16, 2);
  fill_packet(p3, 16, 3);

  agg.newSample(p1, 10);
  agg.newSample(p2, 10);
  agg.newSample(p3, 10);

  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 48);
}

void test_deadline_empty_progress_no_send() {
  std::cout << "[test] DeadlineAggregator empty progress, no send..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  agg.progress();

  assert(driver.packets.size() == 0);
}

void test_deadline_double_progress_second_noop() {
  std::cout << "[test] DeadlineAggregator double progress, second is noop..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  PacketInfo p1{};
  fill_packet(p1, 16, 1);

  agg.newSample(p1, 10);
  agg.progress();
  agg.progress();

  assert(driver.packets.size() == 1);
}

void test_deadline_different_sizes_batch() {
  std::cout << "[test] DeadlineAggregator different sizes batch correctly..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  PacketInfo p1{}, p2{}, p3{};
  fill_packet(p1, 8, 1);
  fill_packet(p2, 16, 2);
  fill_packet(p3, 32, 3);

  agg.newSample(p1, 10);
  agg.newSample(p2, 10);
  agg.newSample(p3, 10);

  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 56);
}

void test_periodic_two_samples_batched() {
  std::cout << "[test] PeriodicAggregator batches by period..." << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  PeriodicAggregatorT<RecordingDriver> agg(2);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  PacketInfo p1{};
  PacketInfo p2{};
  fill_packet(p1, 8, 3);
  fill_packet(p2, 8, 4);

  agg.newSample(p1, 20);
  agg.newSample(p2, 20);

  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 16);
}

void test_periodic_empty_progress_no_send() {
  std::cout << "[test] PeriodicAggregator empty progress, no send..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  PeriodicAggregatorT<RecordingDriver> agg(2);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  agg.progress();

  assert(driver.packets.size() == 0);
}

void test_deadline_flush_refill_flush() {
  std::cout << "[test] DeadlineAggregator flush-refill-flush cycle..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  // First batch: 2 × 16B
  PacketInfo p1{}, p2{};
  fill_packet(p1, 16, 1);
  fill_packet(p2, 16, 2);
  agg.newSample(p1, 10);
  agg.newSample(p2, 10);
  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 32);

  // Second batch: 1 × 24B
  PacketInfo p3{};
  fill_packet(p3, 24, 3);
  agg.newSample(p3, 10);
  agg.progress();

  assert(driver.packets.size() == 2);
  assert(driver.packets[1].size == 24);
}

void test_deadline_set_header_info_prepends_header() {
  std::cout << "[test] DeadlineAggregator setHeaderInfo prepends header..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  bool ok = agg.init(&pool, driver);
  assert(ok);

  GuidPrefix_t prefix{};
  agg.setHeaderInfo(prefix);

  PacketInfo p1{};
  fill_packet(p1, 16, 1);
  agg.newSample(p1, 10);
  agg.progress();

  assert(driver.packets.size() == 1);
  // With header prepended, output must exceed the raw 16 bytes
  assert(driver.packets[0].size > 16);
}

void test_deadline_two_aggregators_independent() {
  std::cout << "[test] two DeadlineAggregators are independent..." << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg_a(10);
  DeadlineAggregatorT<RecordingDriver> agg_b(20);
  agg_a.init(&pool, driver);
  agg_b.init(&pool, driver);

  assert(agg_a.getId() == 10);
  assert(agg_b.getId() == 20);

  PacketInfo pa{};
  fill_packet(pa, 8, 1);
  agg_a.newSample(pa, 10);

  PacketInfo pb{};
  fill_packet(pb, 32, 2);
  agg_b.newSample(pb, 10);

  // Flush A only
  agg_a.progress();
  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 8);

  // Flush B
  agg_b.progress();
  assert(driver.packets.size() == 2);
  assert(driver.packets[1].size == 32);
}

void test_deadline_many_small_samples() {
  std::cout << "[test] DeadlineAggregator many small samples..." << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  DeadlineAggregatorT<RecordingDriver> agg(1);
  agg.init(&pool, driver);

  const uint32_t count = 10;
  const uint32_t each = 4;
  for (uint32_t i = 0; i < count; ++i) {
    PacketInfo p{};
    fill_packet(p, each, i);
    agg.newSample(p, 50);
  }

  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == count * each);
}

void test_periodic_flush_refill_flush() {
  std::cout << "[test] PeriodicAggregator flush-refill-flush cycle..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  PeriodicAggregatorT<RecordingDriver> agg(2);
  agg.init(&pool, driver);

  PacketInfo p1{};
  fill_packet(p1, 12, 1);
  agg.newSample(p1, 20);
  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 12);

  PacketInfo p2{};
  fill_packet(p2, 20, 2);
  agg.newSample(p2, 20);
  agg.progress();

  assert(driver.packets.size() == 2);
  assert(driver.packets[1].size == 20);
}

void test_periodic_double_progress_second_noop() {
  std::cout << "[test] PeriodicAggregator double progress, second is noop..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  PeriodicAggregatorT<RecordingDriver> agg(2);
  agg.init(&pool, driver);

  PacketInfo p1{};
  fill_packet(p1, 16, 1);
  agg.newSample(p1, 20);

  agg.progress();
  agg.progress();

  assert(driver.packets.size() == 1);
}

void test_periodic_different_sizes_batch() {
  std::cout << "[test] PeriodicAggregator different sizes batch correctly..."
            << std::endl;

  ThreadPool pool(nullptr, nullptr);
  RecordingDriver driver;
  PeriodicAggregatorT<RecordingDriver> agg(2);
  agg.init(&pool, driver);

  PacketInfo p1{}, p2{}, p3{};
  fill_packet(p1, 4, 1);
  fill_packet(p2, 12, 2);
  fill_packet(p3, 8, 3);
  agg.newSample(p1, 20);
  agg.newSample(p2, 20);
  agg.newSample(p3, 20);

  agg.progress();

  assert(driver.packets.size() == 1);
  assert(driver.packets[0].size == 24);
}

void test_deadline_header_with_two_samples() {
  std::cout << "[test] DeadlineAggregator header + two samples..." << std::endl;

  ThreadPool pool(nullptr, nullptr);

  // Measure header-only overhead first
  RecordingDriver drv_hdr;
  DeadlineAggregatorT<RecordingDriver> agg_hdr(1);
  agg_hdr.init(&pool, drv_hdr);
  GuidPrefix_t prefix{};
  agg_hdr.setHeaderInfo(prefix);

  PacketInfo p_single{};
  fill_packet(p_single, 16, 1);
  agg_hdr.newSample(p_single, 10);
  agg_hdr.progress();
  const uint32_t size_with_header_1 = drv_hdr.packets[0].size;
  const uint32_t header_overhead = size_with_header_1 - 16;

  // Now batch two samples with header
  RecordingDriver drv;
  DeadlineAggregatorT<RecordingDriver> agg(2);
  agg.init(&pool, drv);
  agg.setHeaderInfo(prefix);

  PacketInfo pa{}, pb{};
  fill_packet(pa, 16, 1);
  fill_packet(pb, 16, 2);
  agg.newSample(pa, 10);
  agg.newSample(pb, 10);
  agg.progress();

  assert(drv.packets.size() == 1);
  // Header is prepended once, then both payloads appended
  assert(drv.packets[0].size == header_overhead + 32);
}

} // namespace

int main() {
  std::cout << "Running payload aggregation tests..." << std::endl;
  test_deadline_single_sample_forwarded();
  test_deadline_two_samples_batched();
  test_deadline_three_samples_batched();
  test_deadline_empty_progress_no_send();
  test_deadline_double_progress_second_noop();
  test_deadline_different_sizes_batch();
  test_periodic_two_samples_batched();
  test_periodic_empty_progress_no_send();
  test_deadline_flush_refill_flush();
  test_deadline_set_header_info_prepends_header();
  test_deadline_two_aggregators_independent();
  test_deadline_many_small_samples();
  test_periodic_flush_refill_flush();
  test_periodic_double_progress_second_noop();
  test_periodic_different_sizes_batch();
  test_deadline_header_with_two_samples();
  std::cout << "All payload aggregation tests passed." << std::endl;
  return 0;
}
