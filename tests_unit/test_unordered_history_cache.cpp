 #include <cassert>
 #include <cstdint>
 #include <iostream>
 #include <thread>
 #include <vector>

 #include "rtps/storages/UnorderedHistoryCache.h"

 using namespace rtps;

 static const uint8_t DUMMY_DATA[4] = {0, 1, 2, 3};

 void test_inorder_reception() {
   std::cout << "[test] In-order reception..." << std::endl;
   UnorderedHistoryCache cache;

   for (uint32_t i = 1; i <= 5; ++i) {
     SequenceNumber_t sn{0, i};
     const CacheChange *cc =
         cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i);
     assert(cc != nullptr);
   }

   assert(cache.size() == 5);
   assert(cache.getSeqNumMin().low == 1);
   assert(cache.getSeqNumMax().low == 5);

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.numBits == 0);
 }

 void test_duplicate_reception() {
   std::cout << "[test] Duplicate reception..." << std::endl;
   UnorderedHistoryCache cache;

   SequenceNumber_t sn{0, 1};
   const CacheChange *first =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, 1);
   assert(first != nullptr);

   const CacheChange *dup =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, 2);
   assert(dup == nullptr);

   assert(cache.size() == 1);
   assert(cache.getSeqNumMin().low == 1);
   assert(cache.getSeqNumMax().low == 1);
 }

 void test_out_of_order_with_gap_fill() {
   std::cout << "[test] Out-of-order reception with gap fill..." << std::endl;
   UnorderedHistoryCache cache;

   // First SN = 1
   SequenceNumber_t sn1{0, 1};
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn1, 1) != nullptr);

   // Then SN = 3, which should create a PENDING gap for SN = 2
   SequenceNumber_t sn3{0, 3};
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn3, 3) != nullptr);

   assert(cache.getSeqNumMin().low == 1);
   assert(cache.getSeqNumMax().low == 3);

   // At this point, SN=2 should be marked missing
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 2); // bitmap starts at first PENDING
   assert(missing.numBits > 0);

   // Now fill the gap with SN = 2 (out-of-order relative to 3)
   SequenceNumber_t sn2{0, 2};
   const CacheChange *gapFill =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn2, 2);
   assert(gapFill != nullptr);

   missing = cache.getMissing();
   assert(missing.numBits == 0);
 }

 void test_gap_overflow_discard() {
   std::cout << "[test] Gap overflow discard..." << std::endl;
   UnorderedHistoryCache cache;

   // Start with SN = 1
   SequenceNumber_t sn1{0, 1};
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn1, 1) != nullptr);

   // Construct a large forward jump that exceeds the capacity-based gap limit
   const uint32_t big_gap = HISTORY_BUFFER_SIZE;
   SequenceNumber_t sn_far{0, 1u + big_gap};

   const CacheChange *far =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn_far, 2);
   // This may be discarded due to gap overflow
   assert(far == nullptr);
 }

 void test_ensure_range_initialized() {
   std::cout << "[test] ensureRangeInitialized + missing..." << std::endl;
   UnorderedHistoryCache cache;

   SequenceNumber_t first{0, 1};
   SequenceNumber_t last{0, 5};
   cache.ensureRangeInitialized(first, last);

   assert(cache.getSeqNumMin().low == 1);
   assert(cache.getSeqNumMax().low == 5);

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 1);
   // At least one bit should be present because everything starts as PENDING
   assert(missing.numBits > 0);
 }

 void test_delivered_watermark_prevents_re_request() {
   std::cout << "[test] delivered watermark prevents re-request..." << std::endl;
   UnorderedHistoryCache cache;

   // Receive SN 1..5 in order
   for (uint32_t i = 1; i <= 5; ++i) {
     SequenceNumber_t sn{0, i};
     assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i) != nullptr);
   }

   // Deliver and remove all — simulates deliverContiguous + removeUntilIncl
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   assert(cache.isEmpty());

   // getSeqNumMax should retain the high-water mark even when empty
   assert(cache.getSeqNumMax().low == 5);

   // Heartbeat firstAvail=1, lastAvail=10; must not re-request 1..5
   cache.ensureRangeInitialized(SequenceNumber_t{0, 1}, SequenceNumber_t{0, 10});

   assert(cache.getSeqNumMin().low == 6);
   assert(cache.getSeqNumMax().low == 10);

   // Only SNs 6..10 should be PENDING (missing)
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 6);
   assert(missing.numBits > 0);

   // Verify SNs 1..5 are not in the cache at all
   for (uint32_t i = 1; i <= 5; ++i) {
     assert(cache.getChangeBySN(SequenceNumber_t{0, i}) == nullptr);
   }
 }

 void test_watermark_gap_creates_pending() {
   std::cout << "[test] watermark gap creates PENDING on addChange..." << std::endl;
   UnorderedHistoryCache cache;

   // Receive and deliver SN 1..5
   for (uint32_t i = 1; i <= 5; ++i) {
     SequenceNumber_t sn{0, i};
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   assert(cache.isEmpty());

   // SN 7 arrives, skipping SN 6 — should create a PENDING for SN 6
   const CacheChange *cc =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 7}, 7);
   assert(cc != nullptr);

   assert(cache.getSeqNumMin().low == 6);
   assert(cache.getSeqNumMax().low == 7);
   assert(cache.size() == 2);

   // SN 6 should be PENDING (missing)
   const CacheChange *pending = cache.getChangeBySN(SequenceNumber_t{0, 6});
   assert(pending != nullptr);
   assert(pending->kind == ChangeKind_t::PENDING);

   // getMissing should report SN 6 as missing
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 6);
   assert(missing.numBits > 0);
 }

 void test_watermark_discards_old_sn() {
   std::cout << "[test] watermark discards already-delivered SN..." << std::endl;
   UnorderedHistoryCache cache;

   // Receive and deliver SN 1..5
   for (uint32_t i = 1; i <= 5; ++i) {
     SequenceNumber_t sn{0, i};
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   assert(cache.isEmpty());

   // Retransmitted SN 3 should be discarded
   const CacheChange *dup =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 3}, 3);
   assert(dup == nullptr);
   assert(cache.isEmpty());
 }

 void test_watermark_no_new_data() {
   std::cout << "[test] watermark skips ensureRange when nothing new..." << std::endl;
   UnorderedHistoryCache cache;

   // Receive and deliver SN 1..5
   for (uint32_t i = 1; i <= 5; ++i) {
     SequenceNumber_t sn{0, i};
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   assert(cache.isEmpty());

   // Heartbeat advertises range entirely within already-delivered window
   cache.ensureRangeInitialized(SequenceNumber_t{0, 1}, SequenceNumber_t{0, 5});

   // Cache should remain empty — nothing new to request
   assert(cache.isEmpty());
 }

 void test_register_gap_does_not_evict_pending() {
   std::cout << "[test] registerGap does not evict PENDING entries..." << std::endl;
   UnorderedHistoryCache cache;

   // Receive SN 1..5, deliver all, then receive SN 7 (gap at 6)
   for (uint32_t i = 1; i <= 5; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 7}, 7);

   // Cache: [6(PENDING), 7(ALIVE)] — SN 6 is at the tail
   assert(cache.getSeqNumMin().low == 6);
   assert(cache.size() == 2);

   // Heartbeats with increasing lastAvail must not evict SN 6
   for (uint32_t hb = 0; hb < 20; ++hb) {
     SequenceNumber_t lastAvail{0, 8 + hb * 50};
     cache.registerGap(lastAvail);
   }

   // SN 6 must still be in the cache as PENDING (not evicted)
   const CacheChange *sn6 = cache.getChangeBySN(SequenceNumber_t{0, 6});
   assert(sn6 != nullptr);
   assert(sn6->kind == ChangeKind_t::PENDING);
 }

 void test_drop_oldest_and_missing() {
   std::cout << "[test] dropOldest + missing behaviour..." << std::endl;
   UnorderedHistoryCache cache;

   // Insert 1 then 3 to create a gap at 2 (PENDING)
   SequenceNumber_t sn1{0, 1};
   SequenceNumber_t sn3{0, 3};
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn1, 1) != nullptr);
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn3, 3) != nullptr);

   // Missing should include SN=2
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 2); // bitmap starts at first PENDING
   assert(missing.numBits > 0);

   // Drop oldest (SN=1). Base should advance and still indicate a gap
   cache.dropOldest();
   missing = cache.getMissing();
   assert(missing.base.low >= 2);
   assert(missing.numBits > 0);

   // Fill SN=2 to clear the gap
   SequenceNumber_t sn2{0, 2};
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn2, 2) != nullptr);

   missing = cache.getMissing();
   assert(missing.numBits == 0);
 }

 void test_buffer_rollover_and_missing_window() {
   std::cout << "[test] buffer rollover + missing window..." << std::endl;
   UnorderedHistoryCache cache;

   const uint32_t N = HISTORY_BUFFER_SIZE * 2;
   for (uint32_t i = 1; i <= N; ++i) {
     SequenceNumber_t sn{0, i};
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i);
     if (i % (HISTORY_BUFFER_SIZE / 4) == 0) {
       std::cout << "  inserted SN=" << i
                 << " (current size=" << cache.size() << ")\n";
     }
   }

   // After rollover: capped at capacity, contiguous tail
   assert(cache.size() <= HISTORY_BUFFER_SIZE - 1);
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.numBits == 0);
 }

 void test_multithreaded_add_and_read() {
   std::cout << "[test] multithreaded add + read..." << std::endl;

   UnorderedHistoryCache cache;
   const uint32_t numThreads = 4;
   const uint32_t perThread = 1000;

   auto worker = [&](uint32_t tid) {
     uint32_t start = tid * perThread + 1;
     uint32_t end = start + perThread - 1;
     for (uint32_t i = start; i <= end; ++i) {
       SequenceNumber_t sn{0, i};
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i);
       if ((i - start) % 250 == 0) {
         std::cout << "  [thread " << tid << "] up to SN=" << i << std::endl;
       }
     }
   };

   std::vector<std::thread> threads;
   for (uint32_t t = 0; t < numThreads; ++t) {
     threads.emplace_back(worker, t);
   }

   for (auto &th : threads) {
     th.join();
   }

   std::cout << "  multithreaded insert complete, cache size=" << cache.size()
             << std::endl;

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.numBits == 0);
 }

 void test_single_element_operations() {
   std::cout << "[test] single element operations..." << std::endl;
   UnorderedHistoryCache cache;

   SequenceNumber_t sn{0, 42};
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, 1) != nullptr);
   assert(cache.size() == 1);
   assert(cache.getSeqNumMin().low == 42);
   assert(cache.getSeqNumMax().low == 42);

   // getMissing on single ALIVE entry — nothing missing
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.numBits == 0);

   // getChangeBySN finds it
   const CacheChange *cc = cache.getChangeBySN(sn);
   assert(cc != nullptr);
   assert(cc->sequenceNumber == sn);
   assert(cc->kind == ChangeKind_t::ALIVE_UNDELIVERED);

   // dropOldest on single entry
   cache.dropOldest();
   assert(cache.isEmpty() || cache.size() == 0);
 }

 void test_removeUntilIncl_partial() {
   std::cout << "[test] removeUntilIncl partial removal..." << std::endl;
   UnorderedHistoryCache cache;

   for (uint32_t i = 1; i <= 10; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   assert(cache.size() == 10);

   // Remove SN 1..5, keep 6..10
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   assert(cache.size() == 5);
   assert(cache.getSeqNumMin().low == 6);
   assert(cache.getSeqNumMax().low == 10);

   // SN 5 is gone, SN 6 is still there
   assert(cache.getChangeBySN(SequenceNumber_t{0, 5}) == nullptr);
   assert(cache.getChangeBySN(SequenceNumber_t{0, 6}) != nullptr);
 }

 void test_removeUntilIncl_beyond_max() {
   std::cout << "[test] removeUntilIncl beyond max empties cache..." << std::endl;
   UnorderedHistoryCache cache;

   for (uint32_t i = 1; i <= 5; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   // Remove past the highest SN
   cache.removeUntilIncl(SequenceNumber_t{0, 100});
   assert(cache.isEmpty());
   // Watermark should still be 5
   assert(cache.getSeqNumMax().low == 5);
 }

 void test_addChange_too_old_nonEmpty() {
   std::cout << "[test] addChange below lowestSN is discarded..." << std::endl;
   UnorderedHistoryCache cache;

   // Insert SN 5..10
   for (uint32_t i = 5; i <= 10; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }

   // SN 3 is below the range — should be discarded
   const CacheChange *old =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 3}, 3);
   assert(old == nullptr);
   assert(cache.size() == 6);
   assert(cache.getSeqNumMin().low == 5);
 }

 void test_getChangeBySN_out_of_range() {
   std::cout << "[test] getChangeBySN out of range returns null..." << std::endl;
   UnorderedHistoryCache cache;

   for (uint32_t i = 5; i <= 10; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }

   assert(cache.getChangeBySN(SequenceNumber_t{0, 4}) == nullptr);  // below min
   assert(cache.getChangeBySN(SequenceNumber_t{0, 11}) == nullptr); // above max
   assert(cache.getChangeBySN(SequenceNumber_t{0, 7}) != nullptr);  // in range
 }

 void test_getMissing_all_alive() {
   std::cout << "[test] getMissing with all ALIVE entries..." << std::endl;
   UnorderedHistoryCache cache;

   for (uint32_t i = 1; i <= 10; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.numBits == 0);
 }

 void test_getMissing_exactly_32_pending() {
   std::cout << "[test] getMissing with exactly SNS_NUM_BITS PENDING entries..." << std::endl;
   UnorderedHistoryCache cache;

   // ensureRangeInitialized creates all-PENDING
   cache.ensureRangeInitialized(SequenceNumber_t{0, 1},
                                 SequenceNumber_t{0, SNS_NUM_BITS});
   assert(cache.size() == SNS_NUM_BITS);

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 1);
   assert(missing.numBits == SNS_NUM_BITS);

   // Every bit should be set
   for (uint32_t i = 0; i < SNS_NUM_BITS; ++i) {
     assert(missing.isSet(i));
   }
 }

 void test_getMissing_more_than_32_pending() {
   std::cout << "[test] getMissing with >32 PENDING, window is 32..." << std::endl;
   UnorderedHistoryCache cache;

   // Create 64 all-PENDING entries
   cache.ensureRangeInitialized(SequenceNumber_t{0, 1}, SequenceNumber_t{0, 64});
   assert(cache.size() == 64);

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 1); // starts at first PENDING
   // numBits capped at SNS_NUM_BITS
   assert(missing.numBits <= SNS_NUM_BITS);
   assert(missing.numBits > 0);
 }

 void test_multiple_gaps() {
   std::cout << "[test] multiple non-contiguous gaps..." << std::endl;
   UnorderedHistoryCache cache;

   // SN 1, skip 2-3, SN 4, skip 5-6, SN 7
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 4}, 4);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 7}, 7);

   assert(cache.size() == 7); // 1, 2(P), 3(P), 4, 5(P), 6(P), 7
   assert(cache.getChangeBySN(SequenceNumber_t{0, 2})->kind == ChangeKind_t::PENDING);
   assert(cache.getChangeBySN(SequenceNumber_t{0, 3})->kind == ChangeKind_t::PENDING);
   assert(cache.getChangeBySN(SequenceNumber_t{0, 5})->kind == ChangeKind_t::PENDING);
   assert(cache.getChangeBySN(SequenceNumber_t{0, 6})->kind == ChangeKind_t::PENDING);

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 2); // first PENDING
   assert(missing.numBits >= 5);  // covers at least through bit 4 (SN 6)
   assert(missing.isSet(0));      // SN 2
   assert(missing.isSet(1));      // SN 3
   assert(!missing.isSet(2));     // SN 4 is ALIVE
   assert(missing.isSet(3));      // SN 5
   assert(missing.isSet(4));      // SN 6

   // Fill SN 2 and 3
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 2}, 2);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 3}, 3);

   missing = cache.getMissing();
   assert(missing.base.low == 5); // first PENDING is now SN 5
   assert(missing.isSet(0));      // SN 5
   assert(missing.isSet(1));      // SN 6

   // Fill the rest
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 5}, 5);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 6}, 6);
   missing = cache.getMissing();
   assert(missing.numBits == 0);
 }

 void test_registerGap_idempotent() {
   std::cout << "[test] registerGap idempotent..." << std::endl;
   UnorderedHistoryCache cache;

   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   cache.registerGap(SequenceNumber_t{0, 5});
   uint32_t sizeAfterFirst = cache.size();

   // Calling again with same or lower lastAvail should be no-op
   cache.registerGap(SequenceNumber_t{0, 5});
   assert(cache.size() == sizeAfterFirst);

   cache.registerGap(SequenceNumber_t{0, 3});
   assert(cache.size() == sizeAfterFirst);
 }

 void test_registerGap_on_empty_cache() {
   std::cout << "[test] registerGap on empty cache is no-op..." << std::endl;
   UnorderedHistoryCache cache;

   cache.registerGap(SequenceNumber_t{0, 100});
   assert(cache.isEmpty());
 }

 void test_registerGap_fills_to_capacity() {
   std::cout << "[test] registerGap fills exactly to capacity..." << std::endl;
   UnorderedHistoryCache cache;

   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   assert(cache.size() == 1);

   // Request a gap that would fill the entire remaining capacity
   uint32_t maxCapacity = HISTORY_BUFFER_SIZE - 1;
   cache.registerGap(SequenceNumber_t{0, maxCapacity});

   assert(cache.size() == maxCapacity);
   assert(cache.isFull());

   // SN 1 is still at the tail (ALIVE, not evicted)
   const CacheChange *sn1 = cache.getChangeBySN(SequenceNumber_t{0, 1});
   assert(sn1 != nullptr);
   assert(sn1->kind == ChangeKind_t::ALIVE_UNDELIVERED);
 }

 void test_ensureRange_on_nonempty_is_noop() {
   std::cout << "[test] ensureRangeInitialized on non-empty cache is no-op..." << std::endl;
   UnorderedHistoryCache cache;

   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   uint32_t sizeBefore = cache.size();

   cache.ensureRangeInitialized(SequenceNumber_t{0, 1}, SequenceNumber_t{0, 100});
   assert(cache.size() == sizeBefore);
 }

 void test_ensureRange_larger_than_capacity() {
   std::cout << "[test] ensureRangeInitialized truncates to capacity..." << std::endl;
   UnorderedHistoryCache cache;

   uint32_t capacity = HISTORY_BUFFER_SIZE - 1;
   // Range far exceeds capacity
   cache.ensureRangeInitialized(SequenceNumber_t{0, 1},
                                 SequenceNumber_t{0, capacity * 3});
   assert(cache.size() == capacity);
   // Should keep the newest 'capacity' entries
   assert(cache.getSeqNumMax().low == capacity * 3);
   assert(cache.getSeqNumMin().low == capacity * 3 - capacity + 1);
 }

 void test_watermark_exact_boundary() {
   std::cout << "[test] addChange exactly at watermark is discarded..." << std::endl;
   UnorderedHistoryCache cache;

   // Deliver SN 1..5
   for (uint32_t i = 1; i <= 5; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   assert(cache.isEmpty());

   // SN exactly at watermark (5) should be discarded
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                           SequenceNumber_t{0, 5}, 5) == nullptr);
   assert(cache.isEmpty());

   // SN one above watermark (6) should be accepted
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                           SequenceNumber_t{0, 6}, 6) != nullptr);
   assert(cache.size() == 1);
   assert(cache.getSeqNumMin().low == 6);
 }

 void test_watermark_gap_overflow_empty() {
   std::cout << "[test] watermark gap overflow on empty cache..." << std::endl;
   UnorderedHistoryCache cache;

   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   cache.removeUntilIncl(SequenceNumber_t{0, 1});
   assert(cache.isEmpty());

   // Gap from watermark(1) to a far SN exceeds capacity
   uint32_t capacity = HISTORY_BUFFER_SIZE - 1;
   SequenceNumber_t farSn{0, 2 + capacity}; // gap = capacity, gap+1 > capacity
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), farSn, 2) == nullptr);
   assert(cache.isEmpty());
 }

 void test_gap_exactly_at_capacity_limit() {
   std::cout << "[test] gap exactly at capacity boundary..." << std::endl;
   UnorderedHistoryCache cache;

   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);

   // gap = capacity - 2, gap + 1 = capacity - 1 <= capacity → should succeed
   uint32_t capacity = HISTORY_BUFFER_SIZE - 1;
   uint32_t gap = capacity - 2;
   SequenceNumber_t snFit{0, 2 + gap}; // 1 existing + gap PENDING + 1 new = capacity
   const CacheChange *cc =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), snFit, 2);
   assert(cc != nullptr);
   assert(cache.size() == capacity);
 }

 void test_full_retransmit_cycle() {
   std::cout << "[test] full deliver-gap-retransmit-deliver cycle..." << std::endl;
   UnorderedHistoryCache cache;

   // Phase 1: receive SN 1..10 in order and deliver all
   for (uint32_t i = 1; i <= 10; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, 10});
   assert(cache.isEmpty());
   assert(cache.getSeqNumMax().low == 10);

   // Phase 2: SN 12 arrives (SN 11 lost)
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 12}, 12);
   assert(cache.getSeqNumMin().low == 11);
   assert(cache.size() == 2);

   const CacheChange *p11 = cache.getChangeBySN(SequenceNumber_t{0, 11});
   assert(p11 != nullptr && p11->kind == ChangeKind_t::PENDING);

   // Phase 3: heartbeat extends range
   cache.registerGap(SequenceNumber_t{0, 15});
   assert(cache.size() == 5); // 11(P), 12(A), 13(P), 14(P), 15(P)

   // Phase 4: getMissing reports SN 11 first
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 11);
   assert(missing.isSet(0)); // SN 11

   // Phase 5: retransmission of SN 11
   const CacheChange *filled =
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 11}, 11);
   assert(filled != nullptr);
   assert(filled->kind == ChangeKind_t::ALIVE_UNDELIVERED);

   // Phase 6: deliverContiguous would now deliver SN 11, 12   // Simulate by removing
   cache.removeUntilIncl(SequenceNumber_t{0, 12});
   assert(cache.getSeqNumMin().low == 13);
   assert(cache.size() == 3); // 13(P), 14(P), 15(P)

   // Phase 7: SN 13..15 arrive
   for (uint32_t i = 13; i <= 15; ++i) {
     assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                             SequenceNumber_t{0, i}, i) != nullptr);
   }
   missing = cache.getMissing();
   assert(missing.numBits == 0);

   // Deliver rest
   cache.removeUntilIncl(SequenceNumber_t{0, 15});
   assert(cache.isEmpty());
   assert(cache.getSeqNumMax().low == 15);
 }

 void test_snToPos_at_wrap_boundary() {
   std::cout << "[test] snToPos correctness at ring buffer wrap..." << std::endl;
   UnorderedHistoryCache cache;

   // Fill the entire buffer to force a wrap
   uint32_t capacity = HISTORY_BUFFER_SIZE - 1;
   for (uint32_t i = 1; i <= capacity; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   assert(cache.isFull());

   // Verify every SN is reachable at the correct position
   for (uint32_t i = 1; i <= capacity; ++i) {
     const CacheChange *cc = cache.getChangeBySN(SequenceNumber_t{0, i});
     assert(cc != nullptr);
     assert(cc->sequenceNumber.low == i);
   }

   // Add one more — this wraps head and drops SN 1
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                           SequenceNumber_t{0, capacity + 1}, capacity + 1) != nullptr);
   assert(cache.getSeqNumMin().low == 2);
   assert(cache.getSeqNumMax().low == capacity + 1);
   assert(cache.getChangeBySN(SequenceNumber_t{0, 1}) == nullptr);

   // Verify every remaining SN is still reachable
   for (uint32_t i = 2; i <= capacity + 1; ++i) {
     const CacheChange *cc = cache.getChangeBySN(SequenceNumber_t{0, i});
     assert(cc != nullptr);
     assert(cc->sequenceNumber.low == i);
   }
 }

 void test_copy_constructor() {
   std::cout << "[test] copy constructor..." << std::endl;
   UnorderedHistoryCache original;

   // SN 1, gap at 2, SN 3
   original.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   original.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 3}, 3);

   UnorderedHistoryCache copy(original);
   assert(copy.size() == original.size());
   assert(copy.getSeqNumMin().low == 1);
   assert(copy.getSeqNumMax().low == 3);
   assert(copy.getChangeBySN(SequenceNumber_t{0, 2})->kind == ChangeKind_t::PENDING);

   // Mutating the copy must not affect the original
   copy.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 2}, 2);
   assert(copy.getChangeBySN(SequenceNumber_t{0, 2})->kind == ChangeKind_t::ALIVE_UNDELIVERED);
   assert(original.getChangeBySN(SequenceNumber_t{0, 2})->kind == ChangeKind_t::PENDING);
 }

 void test_repeated_deliver_gap_cycles() {
   std::cout << "[test] repeated deliver-gap cycles..." << std::endl;
   UnorderedHistoryCache cache;

   // Simulate 5 rounds of: receive N contiguous, deliver, gap, fill gap
   uint32_t sn = 1;
   for (int round = 0; round < 5; ++round) {
     // Receive 10 contiguous
     for (uint32_t i = 0; i < 10; ++i, ++sn) {
       cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, sn}, sn);
     }

     // Deliver all
     cache.removeUntilIncl(SequenceNumber_t{0, sn - 1});
     assert(cache.isEmpty());
     assert(cache.getSeqNumMax().low == sn - 1);

     // Next SN arrives with a gap of 1 (one lost)
     uint32_t lostSn = sn;
     ++sn; // skip the lost one
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, sn}, sn);
     ++sn;

     assert(!cache.isEmpty());
     assert(cache.getChangeBySN(SequenceNumber_t{0, lostSn})->kind ==
            ChangeKind_t::PENDING);

     // Retransmit the lost SN
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                     SequenceNumber_t{0, lostSn}, lostSn);
     assert(cache.getChangeBySN(SequenceNumber_t{0, lostSn})->kind ==
            ChangeKind_t::ALIVE_UNDELIVERED);

     SequenceNumberSet missing = cache.getMissing();
     assert(missing.numBits == 0);

     // Deliver the gap-filled entries
     cache.removeUntilIncl(SequenceNumber_t{0, sn - 1});
     assert(cache.isEmpty());
   }
 }

 void test_getMissing_pending_only_at_end() {
   std::cout << "[test] getMissing when PENDING is only at the end..." << std::endl;
   UnorderedHistoryCache cache;

   // SN 1..5 ALIVE, then registerGap creates PENDING at the end
   for (uint32_t i = 1; i <= 5; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   cache.registerGap(SequenceNumber_t{0, 8});
   // Cache: 1(A), 2(A), 3(A), 4(A), 5(A), 6(P), 7(P), 8(P)
   assert(cache.size() == 8);

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 6); // first PENDING
   assert(missing.numBits == 3);
   assert(missing.isSet(0)); // SN 6
   assert(missing.isSet(1)); // SN 7
   assert(missing.isSet(2)); // SN 8
 }

 void test_getMissing_pending_in_middle() {
   std::cout << "[test] getMissing when PENDING is sandwiched between ALIVE..." << std::endl;
   UnorderedHistoryCache cache;

   // SN 1, SN 3 (gap at 2), SN 4, SN 6 (gap at 5), SN 7
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 3}, 3);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 4}, 4);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 6}, 6);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 7}, 7);

   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 2); // first PENDING

   // Bits: 0=SN2(P), 1=SN3(A), 2=SN4(A), 3=SN5(P), 4=SN6(A), 5=SN7(A)
   assert(missing.isSet(0));  // SN 2
   assert(!missing.isSet(1)); // SN 3
   assert(!missing.isSet(2)); // SN 4
   assert(missing.isSet(3));  // SN 5
   assert(!missing.isSet(4)); // SN 6
   assert(!missing.isSet(5)); // SN 7
 }

 void test_history_size_boundary() {
   std::cout << "[test] exact HISTORY_SIZE boundary (SN 257 scenario)..." << std::endl;
   UnorderedHistoryCache cache;
   uint32_t capacity = HISTORY_BUFFER_SIZE - 1; // 256

   // Receive and deliver SN 1..capacity (simulating the real scenario)
   for (uint32_t i = 1; i <= capacity; ++i) {
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, i}, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, capacity});
   assert(cache.isEmpty());
   assert(cache.getSeqNumMax().low == capacity);

   // SN capacity+1 is lost, SN capacity+2 arrives
   uint32_t lostSn = capacity + 1;
   uint32_t arrivedSn = capacity + 2;
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                           SequenceNumber_t{0, arrivedSn}, arrivedSn) != nullptr);

   assert(cache.getSeqNumMin().low == lostSn);
   assert(cache.size() == 2);
   assert(cache.getChangeBySN(SequenceNumber_t{0, lostSn})->kind ==
          ChangeKind_t::PENDING);

   // Heartbeat extends range far beyond
   cache.registerGap(SequenceNumber_t{0, capacity + 50});

   // getMissing must still report the lost SN
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == lostSn);
   assert(missing.isSet(0));

   // Retransmission fills the gap
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                           SequenceNumber_t{0, lostSn}, lostSn) != nullptr);

   // Now the two contiguous entries can be delivered
   const CacheChange *cc = cache.getChangeBySN(SequenceNumber_t{0, lostSn});
   assert(cc != nullptr && cc->kind == ChangeKind_t::ALIVE_UNDELIVERED);
 }

 void test_ensureRange_zero_range() {
   std::cout << "[test] ensureRangeInitialized with zero/invalid ranges..." << std::endl;
   UnorderedHistoryCache cache;

   // Zero range
   cache.ensureRangeInitialized(SequenceNumber_t{0, 0}, SequenceNumber_t{0, 0});
   assert(cache.isEmpty());

   // Inverted range
   cache.ensureRangeInitialized(SequenceNumber_t{0, 10}, SequenceNumber_t{0, 5});
   assert(cache.isEmpty());

   // UNKNOWN
   cache.ensureRangeInitialized(SEQUENCENUMBER_UNKNOWN, SequenceNumber_t{0, 5});
   assert(cache.isEmpty());
 }

 void test_addChange_duplicate_alive() {
   std::cout << "[test] addChange duplicate for ALIVE slot returns null..." << std::endl;
   UnorderedHistoryCache cache;

   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 1}, 1);
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 3}, 3);

   // SN 2 is PENDING — fill it
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                           SequenceNumber_t{0, 2}, 2) != nullptr);
   // Try to fill SN 2 again — now ALIVE, should be duplicate
   assert(cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA),
                           SequenceNumber_t{0, 2}, 99) == nullptr);
 }

 void test_get_missing_covers_oldest_pending() {
   std::cout << "[test] getMissing bitmap starts at oldest PENDING..." << std::endl;
   UnorderedHistoryCache cache;

   // Receive and deliver SN 1..5
   for (uint32_t i = 1; i <= 5; ++i) {
     SequenceNumber_t sn{0, i};
     cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), sn, i);
   }
   cache.removeUntilIncl(SequenceNumber_t{0, 5});
   assert(cache.isEmpty());

   // SN 6 lost, SN 7 arrives — creates PENDING for SN 6
   cache.addChange(DUMMY_DATA, sizeof(DUMMY_DATA), SequenceNumber_t{0, 7}, 7);
   assert(cache.getChangeBySN(SequenceNumber_t{0, 6}) != nullptr);
   assert(cache.getChangeBySN(SequenceNumber_t{0, 6})->kind ==
          ChangeKind_t::PENDING);

   // > 32 entries total; a naive "newest 32" window would miss SN 6
   cache.registerGap(SequenceNumber_t{0, 50});

   assert(cache.size() > SNS_NUM_BITS); // more than 32 entries

   // getMissing MUST include SN 6 (the first PENDING, blocking delivery)
   SequenceNumberSet missing = cache.getMissing();
   assert(missing.base.low == 6);
   assert(missing.numBits > 0);
   assert(missing.isSet(0)); // bit 0 = SN 6
 }

 int main() {
   std::cout << "Running UnorderedHistoryCache tests..." << std::endl;

   test_inorder_reception();
   test_duplicate_reception();
   test_out_of_order_with_gap_fill();
   test_gap_overflow_discard();
   test_ensure_range_initialized();
   test_delivered_watermark_prevents_re_request();
   test_watermark_gap_creates_pending();
   test_watermark_discards_old_sn();
   test_watermark_no_new_data();
   test_register_gap_does_not_evict_pending();
   test_drop_oldest_and_missing();
   test_buffer_rollover_and_missing_window();

   // Additional edge-case tests
   test_single_element_operations();
   test_removeUntilIncl_partial();
   test_removeUntilIncl_beyond_max();
   test_addChange_too_old_nonEmpty();
   test_getChangeBySN_out_of_range();
   test_getMissing_all_alive();
   test_getMissing_exactly_32_pending();
   test_getMissing_more_than_32_pending();
   test_multiple_gaps();
   test_registerGap_idempotent();
   test_registerGap_on_empty_cache();
   test_registerGap_fills_to_capacity();
   test_ensureRange_on_nonempty_is_noop();
   test_ensureRange_larger_than_capacity();
   test_watermark_exact_boundary();
   test_watermark_gap_overflow_empty();
   test_gap_exactly_at_capacity_limit();
   test_full_retransmit_cycle();
   test_snToPos_at_wrap_boundary();
   test_copy_constructor();
   test_repeated_deliver_gap_cycles();
   test_getMissing_pending_only_at_end();
   test_getMissing_pending_in_middle();
   test_history_size_boundary();
   test_ensureRange_zero_range();
   test_addChange_duplicate_alive();
   test_get_missing_covers_oldest_pending();
   test_multithreaded_add_and_read();

   std::cout << "All UnorderedHistoryCache tests passed." << std::endl;
   return 0;
 }

