#pragma once

#include "common_config.hpp"

#include "rtps/config/FeatureQOS.h"
#include "rtps/entities/Domain.h"
#include "rtps/rtps.h"
#include "soatracer_tp.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace tracer {

constexpr int EXIT_OK = 0;
constexpr int EXIT_TIMEOUT = 2;
constexpr int EXIT_SEND_FAIL = 3;
constexpr int EXIT_RECV_FAIL = 4;
constexpr int EXIT_CONFIG = 5;
constexpr uint32_t WARMUP_SEQ_PREFIX = 0x80000000u;
constexpr uint32_t WARMUP_SEQ_MASK = 0x7FFFFFFFu;
// #define TRACER_SKIP_WARMUP
#ifdef TRACER_SKIP_WARMUP
constexpr std::chrono::seconds WARMUP_DURATION(0);
constexpr std::chrono::milliseconds PARTICIPANT_ENDPOINT_DELAY(0);
#else
constexpr std::chrono::seconds WARMUP_DURATION(3);
constexpr std::chrono::milliseconds PARTICIPANT_ENDPOINT_DELAY(1000);
#endif
constexpr int TIMEOUT_SLACK_MS = 2000;
constexpr int POST_PUBLISH_GRACE_MS = 5000;

inline rtps::HeartbeatPolicyMode tracer_heartbeat_policy_mode(
    bool hb_continuity, bool reliable_transport) {
  if (hb_continuity) {
    return rtps::HeartbeatPolicyMode::Continuity;
  }
  return rtps::HeartbeatPolicyMode::FixedFrequency;
}

inline const std::chrono::steady_clock::time_point &process_start_time() {
  static const std::chrono::steady_clock::time_point kStart =
      std::chrono::steady_clock::now();
  return kStart;
}

inline uint64_t since_start_ms() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - process_start_time())
          .count());
}

inline bool mark_first(std::atomic<bool> &flag) {
  bool expected = false;
  return flag.compare_exchange_strong(expected, true);
}

inline void emit_diag_event(const char *role, const std::string &topic,
                            const std::string &event) {
  std::cerr << "TEST_DIAG: t_ms=" << since_start_ms() << " role=" << role
            << " topic=" << topic << " " << event << std::endl;
}

struct RuntimeOptions {
  int samples = -1;
  std::string config_json;
  int timeout_ms = -1;
};

struct TraceConfig {
  bool enabled = false;
  int test_id = 0;
};

struct SharedState {
  std::atomic<bool> stop{false};
  std::atomic<bool> failed{false};
  std::atomic<int> fail_code{EXIT_OK};

  std::mutex reason_mutex;
  std::string fail_reason;

  void fail_once(int code, const std::string &reason) {
    bool expected = false;
    if (!failed.compare_exchange_strong(expected, true)) {
      return;
    }

    fail_code.store(code);
    {
      std::lock_guard<std::mutex> lock(reason_mutex);
      fail_reason = reason;
    }
    stop.store(true);
    std::cerr << "TEST_FAIL: " << reason << std::endl;
  }
};

inline bool parse_runtime_options(int argc, char **argv, RuntimeOptions &opts,
                                  std::string &error) {
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if ((arg == "--samples" || arg == "-s") && i + 1 < argc) {
      opts.samples = std::atoi(argv[++i]);
      continue;
    }
    if ((arg == "--config" || arg == "-c") && i + 1 < argc) {
      opts.config_json = argv[++i];
      continue;
    }
    if (arg == "--timeout-ms" && i + 1 < argc) {
      opts.timeout_ms = std::atoi(argv[++i]);
      continue;
    }
  }

  if (opts.samples <= 0) {
    error = "Missing or invalid --samples";
    return false;
  }
  if (opts.config_json.empty()) {
    error = "Missing --config JSON argument";
    return false;
  }
  if (opts.timeout_ms == 0 || opts.timeout_ms < -1) {
    error = "--timeout-ms must be positive when provided";
    return false;
  }
  return true;
}

inline bool is_warmup_seq(uint32_t seq) {
  return (seq & WARMUP_SEQ_PREFIX) != 0u;
}

inline void encode_payload(std::vector<uint8_t> &buffer, uint32_t seq) {
  std::memset(buffer.data(), static_cast<int>(seq & 0xFFU), buffer.size());
  std::memcpy(buffer.data(), &seq, sizeof(seq));
}

inline void encode_warmup_payload(std::vector<uint8_t> &buffer, uint32_t warmup_id) {
  const uint32_t warmup_seq = WARMUP_SEQ_PREFIX | (warmup_id & WARMUP_SEQ_MASK);
  std::memset(buffer.data(), static_cast<int>(warmup_seq & 0xFFU), buffer.size());
  std::memcpy(buffer.data(), &warmup_seq, sizeof(warmup_seq));
}

inline bool is_warmup_payload(const uint8_t *data, size_t size) {
  if (size < sizeof(uint32_t)) {
    return false;
  }
  uint32_t seq = 0;
  std::memcpy(&seq, data, sizeof(seq));
  if (!is_warmup_seq(seq)) {
    return false;
  }
  const uint8_t expected = static_cast<uint8_t>(seq & 0xFFU);
  for (size_t i = sizeof(uint32_t); i < size; ++i) {
    if (data[i] != expected) {
      return false;
    }
  }
  return true;
}

inline bool verify_payload(const uint8_t *data, size_t size, uint32_t seq) {
  if (size < sizeof(uint32_t)) {
    return false;
  }

  uint32_t encoded_seq = 0;
  std::memcpy(&encoded_seq, data, sizeof(encoded_seq));
  if (encoded_seq != seq) {
    return false;
  }

  const uint8_t expected = static_cast<uint8_t>(seq & 0xFFU);
  for (size_t i = sizeof(uint32_t); i < size; ++i) {
    if (data[i] != expected) {
      return false;
    }
  }
  return true;
}

inline std::chrono::milliseconds frequency_interval(int hz) {
  const int bounded_hz = std::max(1, hz);
  return std::chrono::milliseconds(std::max(1, 1000 / bounded_hz));
}

inline bool read_process_stats_raw(
    uint64_t &proc_ticks_out,
    uint64_t &total_ticks_out,
    uint64_t &rss_bytes_out) {
  std::ifstream stat_file("/proc/self/stat");
  if (!stat_file.is_open()) {
    return false;
  }
  std::string stat_line;
  std::getline(stat_file, stat_line);
  stat_file.close();

  std::istringstream stat_iss(stat_line);
  std::string token;
  for (int i = 0; i < 13; ++i) {
    if (!(stat_iss >> token)) {
      return false;
    }
  }
  uint64_t utime = 0;
  uint64_t stime = 0;
  if (!(stat_iss >> utime >> stime)) {
    return false;
  }
  proc_ticks_out = utime + stime;

  std::ifstream cpu_file("/proc/stat");
  if (!cpu_file.is_open()) {
    return false;
  }
  std::string cpu_line;
  std::getline(cpu_file, cpu_line);
  cpu_file.close();

  std::istringstream cpu_iss(cpu_line);
  std::string cpu_label;
  cpu_iss >> cpu_label;
  uint64_t user = 0, nice = 0, system = 0, idle = 0, iowait = 0, irq = 0,
           softirq = 0, steal = 0;
  cpu_iss >> user >> nice >> system >> idle >> iowait >> irq >> softirq >> steal;
  total_ticks_out =
      user + nice + system + idle + iowait + irq + softirq + steal;

  std::ifstream statm_file("/proc/self/statm");
  if (!statm_file.is_open()) {
    return false;
  }
  uint64_t size_pages = 0;
  uint64_t rss_pages = 0;
  statm_file >> size_pages >> rss_pages;
  statm_file.close();

  long page_size = ::sysconf(_SC_PAGESIZE);
  if (page_size <= 0) {
    page_size = 4096;
  }
  rss_bytes_out = rss_pages * static_cast<uint64_t>(page_size);

  return true;
}

inline void emit_experiment_begin(const TraceConfig &trace_cfg) {
  if (!trace_cfg.enabled) {
    return;
  }
  lttng_ust_tracepoint(soatracer_trace_provider, experiment_begin,
                       static_cast<uint32_t>(trace_cfg.test_id),
                       static_cast<uint64_t>(trace_cfg.test_id));
}

inline void emit_experiment_end(const TraceConfig &trace_cfg) {
  if (!trace_cfg.enabled) {
    return;
  }
  lttng_ust_tracepoint(soatracer_trace_provider, experiment_end,
                       static_cast<uint32_t>(trace_cfg.test_id),
                       static_cast<uint64_t>(trace_cfg.test_id));
}

struct PublisherWorker {
  ServiceConfig cfg;
  int samples;
  bool support_streams;
  bool payload_aggregation;
  bool heartbeatAggregation;
  bool heartbeat_continuity;
  rtps::HeartbeatPolicyMode heartbeat_policy_mode =
      rtps::HeartbeatPolicyMode::FixedFrequency;
  bool reliable_transport;
  TraceConfig trace_cfg;
  std::shared_ptr<SharedState> state;
  std::atomic<bool> done{false};
  std::atomic<bool> first_warmup_sent_logged{false};
  std::atomic<bool> first_regular_sent_logged{false};

  std::vector<int> topic_timing_offsets_us;

  std::vector<uint32_t> sent_counts;
  std::vector<uint32_t> last_seq_per_topic;

  void operator()() {
    const std::string &diag_label = cfg.topics.front();
    const size_t num_topics = cfg.topics.size();

    rtps::FeatureQOS qos(support_streams, payload_aggregation,
                         heartbeatAggregation, heartbeat_policy_mode);
    rtps::Domain domain(qos);
    rtps::Participant *part = domain.createParticipant();
    if (part == nullptr) {
      state->fail_once(EXIT_SEND_FAIL,
                       "publisher failed to create participant for " + diag_label);
      done.store(true);
      return;
    }

    if (!domain.completeInit()) {
      state->fail_once(EXIT_SEND_FAIL,
                       "publisher failed to complete init for " + diag_label);
      done.store(true);
      return;
    }

    emit_diag_event("publisher", diag_label,
                    "participant_ready topics=" + std::to_string(num_topics) +
                        " sleeping_before_writer_create ms=" +
                        std::to_string(PARTICIPANT_ENDPOINT_DELAY.count()));
    std::this_thread::sleep_for(PARTICIPANT_ENDPOINT_DELAY);

    std::vector<rtps::Writer *> writers;
    writers.reserve(num_topics);
    sent_counts.assign(num_topics, 0);
    last_seq_per_topic.assign(num_topics, 0);
    for (size_t t = 0; t < num_topics; ++t) {
      const bool effective_reliable = cfg.reliable || reliable_transport;
      rtps::Writer *writer =
          domain.createWriter(*part, cfg.topics[t].c_str(), "TracerPayload",
                              effective_reliable, true);
      if (writer == nullptr) {
        state->fail_once(EXIT_SEND_FAIL,
                         "publisher failed to create writer for " + cfg.topics[t]);
        done.store(true);
        return;
      }
      writer->setPlADeadline(static_cast<uint32_t>(cfg.aggregation_deadline_ms));
      writers.push_back(writer);
      emit_diag_event("publisher", cfg.topics[t],
                      "writer_created idx=" + std::to_string(t) +
                          " with PLAD=" + std::to_string(cfg.aggregation_deadline_ms));
    }

    std::vector<uint8_t> payload(static_cast<size_t>(cfg.payload_size), 0);

    const std::chrono::milliseconds interval = frequency_interval(cfg.frequency_hz);
    const std::chrono::microseconds offset(cfg.publish_offset_us);
    const std::chrono::microseconds timing_offset(cfg.timing_offset_us);
    const bool has_per_topic_offsets = !topic_timing_offsets_us.empty() &&
        topic_timing_offsets_us.size() == writers.size();
    std::chrono::steady_clock::time_point next_deadline =
        std::chrono::steady_clock::now() + interval;

    // Warm-up phase: discovery/matching settles before regular sequence IDs start at 0
    const std::chrono::steady_clock::time_point warmup_end =
        std::chrono::steady_clock::now() + WARMUP_DURATION;
    uint32_t warmup_id = 0;
    while (!state->stop.load() && std::chrono::steady_clock::now() < warmup_end) {
      if (timing_offset.count() > 0) {
        std::this_thread::sleep_for(timing_offset);
      }
      const auto period_start_wu = std::chrono::steady_clock::now();
      for (size_t t = 0; t < writers.size(); ++t) {
        if (has_per_topic_offsets && topic_timing_offsets_us[t] > 0) {
          std::this_thread::sleep_until(
              period_start_wu + std::chrono::microseconds(topic_timing_offsets_us[t]));
        }
        const uint32_t current_warmup_id = warmup_id++;
        encode_warmup_payload(payload, current_warmup_id);
        if (current_warmup_id == 0 && mark_first(first_warmup_sent_logged)) {
          emit_diag_event("publisher", cfg.topics[t],
                          "first_warmup_sent warmup_id=0");
        }
        if (writers[t]->newChange(rtps::ChangeKind_t::ALIVE, payload.data(),
                              static_cast<rtps::DataSize_t>(payload.size())) == nullptr) {
          state->fail_once(EXIT_SEND_FAIL,
                           "publisher warmup newChange failed topic=" + cfg.topics[t]);
          done.store(true);
          return;
        }
        if (!has_per_topic_offsets && offset.count() > 0 && t + 1 < writers.size()) {
          std::this_thread::sleep_for(offset);
        }
      }
      std::this_thread::sleep_until(next_deadline);
      next_deadline += interval;
    }

    uint32_t seq = 0;
    for (int i = 0; i < samples; ++i) {
      if (state->stop.load()) {
        done.store(true);
        return;
      }

      if (timing_offset.count() > 0) {
        std::this_thread::sleep_for(timing_offset);
      }

      seq = static_cast<uint32_t>(i);
      encode_payload(payload, seq);

      const auto period_start = std::chrono::steady_clock::now();
      for (size_t t = 0; t < writers.size(); ++t) {
        if (has_per_topic_offsets && topic_timing_offsets_us[t] > 0) {
          std::this_thread::sleep_until(
              period_start + std::chrono::microseconds(topic_timing_offsets_us[t]));
        }

        if (seq == 0 && t == 0 && mark_first(first_regular_sent_logged)) {
          emit_diag_event("publisher", cfg.topics[t],
                          "first_regular_sent seq=0");
        }

        if (trace_cfg.enabled) {
          lttng_ust_tracepoint(soatracer_trace_provider, pre_publish,
                               cfg.topics[t].c_str(), cfg.idx, cfg.type_index,
                               static_cast<int>(seq), trace_cfg.test_id);
        }

        if (writers[t]->newChange(rtps::ChangeKind_t::ALIVE, payload.data(),
                              static_cast<rtps::DataSize_t>(payload.size())) == nullptr) {
          state->fail_once(EXIT_SEND_FAIL,
                           "publisher newChange failed topic=" + cfg.topics[t] +
                               " seq=" + std::to_string(seq));
          done.store(true);
          return;
        }

        if (trace_cfg.enabled) {
          lttng_ust_tracepoint(soatracer_trace_provider, after_publish,
                               cfg.topics[t].c_str(), cfg.idx, cfg.type_index,
                               static_cast<int>(seq), trace_cfg.test_id);
        }

        if (t < sent_counts.size()) {
          sent_counts[t] += 1;
          last_seq_per_topic[t] = seq;
        }

        if (!has_per_topic_offsets && offset.count() > 0 && t + 1 < writers.size()) {
          std::this_thread::sleep_for(offset);
        }
      }

      if (cfg.sending_pattern == "sporadic") {
        static thread_local std::mt19937 sporadic_rng{std::random_device{}()};
        const auto min_ms = interval.count() / 4;
        const auto max_ms = interval.count() * 5 / 2;
        std::uniform_int_distribution<long> dist(
            std::max(1L, min_ms), std::max(2L, max_ms));
        std::this_thread::sleep_for(std::chrono::milliseconds(dist(sporadic_rng)));
        next_deadline = std::chrono::steady_clock::now() + interval;
      } else {
        std::this_thread::sleep_until(next_deadline);
        next_deadline += interval;
      }
    }

    for (size_t t = 0; t < writers.size(); ++t) {
      writers[t]->flushAggregators();
    }

    if (trace_cfg.enabled) {
      for (size_t t = 0; t < writers.size(); ++t) {
        lttng_ust_tracepoint(soatracer_trace_provider, published_all,
                             cfg.topics[t].c_str(), cfg.idx, cfg.type_index,
                             static_cast<int>(seq), trace_cfg.test_id);
      }
    }

    // Keep heartbeat threads alive so retransmissions can complete
    {
      const auto grace_end = std::chrono::steady_clock::now() +
          std::chrono::milliseconds(POST_PUBLISH_GRACE_MS);
      while (!state->stop.load() &&
             std::chrono::steady_clock::now() < grace_end) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    }

    done.store(true);
  }
};

struct TopicRecvCtx {
  std::string topic;
  int payload_size;
  int idx;
  int type_index;
  bool expect_stream_path;
  TraceConfig trace_cfg;
  int target_samples;
  std::shared_ptr<SharedState> shared_state;
  std::condition_variable *completion_cv;

  std::mutex mutex;
  uint32_t expected_seq = 0;
  uint32_t received = 0;
  std::atomic<bool> topic_done{false};
  std::atomic<bool> first_change_logged{false};
  std::atomic<bool> stream_path_evidence_logged{false};
  std::atomic<bool> regular_path_evidence_logged{false};
  std::atomic<bool> first_warmup_received_logged{false};
  std::atomic<bool> first_regular_received_logged{false};

  static void callback(void *callee, const rtps::ReaderCacheChange &change) {
    TopicRecvCtx *self = static_cast<TopicRecvCtx *>(callee);
    if (self != nullptr) {
      self->handle(change);
    }
  }

  void handle(const rtps::ReaderCacheChange &change) {
    if (shared_state->stop.load()) {
      return;
    }

    emit_diag_event("subscriber", topic, "received seq=(" + 
                          std::to_string(change.sn.high) + "," +
                          std::to_string(change.sn.low) + ") size=" +
                          std::to_string(change.size));

    if (mark_first(first_change_logged)) {
      emit_diag_event("subscriber", topic,
                      "first_cache_change_received sn=(" +
                          std::to_string(change.sn.high) + "," +
                          std::to_string(change.sn.low) + ") size=" +
                          std::to_string(change.size));
    }

    if (expect_stream_path) {
      if (!(change.sn.high == 0 && change.sn.low == 0)) {
        shared_state->fail_once(EXIT_RECV_FAIL,
                         "stream-path evidence mismatch topic=" + topic +
                             " sn=(" + std::to_string(change.sn.high) + "," +
                             std::to_string(change.sn.low) + ")");
        completion_cv->notify_all();
        return;
      }
      if (mark_first(stream_path_evidence_logged)) {
        emit_diag_event("subscriber", topic,
                        "stream_path_evidence_observed sn=(0,0)");
      }
    } else {
      if (change.sn.high == 0 && change.sn.low == 0) {
        shared_state->fail_once(EXIT_RECV_FAIL,
                         "regular-path evidence mismatch topic=" + topic +
                             " sn=(0,0)");
        completion_cv->notify_all();
        return;
      }
      if (mark_first(regular_path_evidence_logged)) {
        emit_diag_event("subscriber", topic,
                        "regular_path_evidence_observed sn=(" +
                            std::to_string(change.sn.high) + "," +
                            std::to_string(change.sn.low) + ")");
      }
    }

    if (change.size != static_cast<rtps::DataSize_t>(payload_size)) {
      shared_state->fail_once(EXIT_RECV_FAIL,
                       "payload size mismatch topic=" + topic +
                           " expected=" + std::to_string(payload_size) +
                           " got=" + std::to_string(change.size));
      completion_cv->notify_all();
      return;
    }

    std::vector<uint8_t> buffer(static_cast<size_t>(payload_size), 0);
    if (!change.copyInto(buffer.data(), static_cast<rtps::DataSize_t>(buffer.size()))) {
      shared_state->fail_once(EXIT_RECV_FAIL, "copyInto failed for topic " + topic);
      completion_cv->notify_all();
      return;
    }

    uint32_t seq = 0;
    std::memcpy(&seq, buffer.data(), sizeof(seq));

    if (is_warmup_payload(buffer.data(), buffer.size())) {
      if (mark_first(first_warmup_received_logged)) {
        emit_diag_event("subscriber", topic,
                        "first_warmup_received warmup_id=" +
                            std::to_string(seq & WARMUP_SEQ_MASK));
      }
      return;
    }
    if (mark_first(first_regular_received_logged)) {
      emit_diag_event("subscriber", topic,
                      "first_regular_received seq=" + std::to_string(seq));
    }

    {
      std::lock_guard<std::mutex> lock(mutex);

      if (seq != expected_seq) {
        shared_state->fail_once(EXIT_RECV_FAIL,
                         "sequence mismatch topic=" + topic +
                             " expected=" + std::to_string(expected_seq) +
                             " got=" + std::to_string(seq));
        completion_cv->notify_all();
        return;
      }

      if (!verify_payload(buffer.data(), buffer.size(), seq)) {
        shared_state->fail_once(EXIT_RECV_FAIL,
                         "payload mismatch topic=" + topic +
                             " seq=" + std::to_string(seq));
        completion_cv->notify_all();
        return;
      }

      ++expected_seq;
      ++received;

      if (trace_cfg.enabled) {
        lttng_ust_tracepoint(soatracer_trace_provider, after_receiving,
                             topic.c_str(), idx,
                             static_cast<int>(received), type_index,
                             0, static_cast<int>(seq), trace_cfg.test_id);
      }

       emit_diag_event("subscriber", topic, "received=" + std::to_string(received));

      if (received >= static_cast<uint32_t>(target_samples)) {
        if (trace_cfg.enabled) {
          lttng_ust_tracepoint(soatracer_trace_provider, received_all,
                               topic.c_str(), idx,
                               static_cast<int>(received), type_index,
                               static_cast<int>(seq), trace_cfg.test_id);
        }
        emit_diag_event("subscriber", topic, "DONE!");
        topic_done.store(true);
      }
    }

    completion_cv->notify_all();
  }
};

struct SubscriberWorker {
  ServiceConfig cfg;
  int samples;
  bool expect_stream_path;
  bool support_streams;
  bool payload_aggregation;
  bool heartbeatAggregation;
  bool heartbeat_continuity;
  rtps::HeartbeatPolicyMode heartbeat_policy_mode =
      rtps::HeartbeatPolicyMode::FixedFrequency;
  bool reliable_transport;
  TraceConfig trace_cfg;
  std::shared_ptr<SharedState> state;
  std::atomic<bool> done{false};

  std::mutex wait_mutex;
  std::condition_variable cv;
  std::vector<std::unique_ptr<TopicRecvCtx> > topic_ctxs;

  void operator()() {
    const std::string &diag_label = cfg.topics.front();
    const size_t num_topics = cfg.topics.size();

    rtps::FeatureQOS qos(support_streams, payload_aggregation,
                         heartbeatAggregation, heartbeat_policy_mode);
    rtps::Domain domain(qos);
    rtps::Participant *part = domain.createParticipant();
    if (part == nullptr) {
      state->fail_once(EXIT_RECV_FAIL,
                       "subscriber failed to create participant for " + diag_label);
      done.store(true);
      return;
    }

    if (!domain.completeInit()) {
      state->fail_once(EXIT_RECV_FAIL,
                       "subscriber failed to complete init for " + diag_label);
      done.store(true);
      return;
    }

    emit_diag_event("subscriber", diag_label,
                    "participant_ready topics=" + std::to_string(num_topics) +
                        " sleeping_before_reader_create ms=" +
                        std::to_string(PARTICIPANT_ENDPOINT_DELAY.count()));
    std::this_thread::sleep_for(PARTICIPANT_ENDPOINT_DELAY);

    topic_ctxs.reserve(num_topics);
    for (size_t t = 0; t < num_topics; ++t) {
      std::unique_ptr<TopicRecvCtx> ctx(new TopicRecvCtx());
      ctx->topic = cfg.topics[t];
      ctx->payload_size = cfg.payload_size;
      ctx->idx = cfg.idx;
      ctx->type_index = cfg.type_index;
      ctx->expect_stream_path = expect_stream_path;
      ctx->trace_cfg = trace_cfg;
      ctx->target_samples = samples;
      ctx->shared_state = state;
      ctx->completion_cv = &cv;

      const bool effective_reliable = cfg.reliable || reliable_transport;
      rtps::Reader *reader =
          domain.createReader(*part, cfg.topics[t].c_str(), "TracerPayload",
                              effective_reliable, {0});
      if (reader == nullptr) {
        state->fail_once(EXIT_RECV_FAIL,
                         "subscriber failed to create reader for " + cfg.topics[t]);
        done.store(true);
        return;
      }
      reader->registerCallback(&TopicRecvCtx::callback, ctx.get());
      emit_diag_event("subscriber", cfg.topics[t],
                      "reader_created idx=" + std::to_string(t));
      topic_ctxs.push_back(std::move(ctx));
    }

    std::unique_lock<std::mutex> lock(wait_mutex);
    while (!state->stop.load()) {
      bool all_topics_done = true;
      for (std::vector<std::unique_ptr<TopicRecvCtx> >::const_iterator it =
               topic_ctxs.begin();
           it != topic_ctxs.end(); ++it) {
        if (!(*it)->topic_done.load()) {
          all_topics_done = false;
          break;
        }
      }
      if (all_topics_done) {
        done.store(true);
        return;
      }
      cv.wait_for(lock, std::chrono::milliseconds(50));
    }

    bool all_topics_done = true;
    for (std::vector<std::unique_ptr<TopicRecvCtx> >::const_iterator it =
             topic_ctxs.begin();
         it != topic_ctxs.end(); ++it) {
      if (!(*it)->topic_done.load()) {
        all_topics_done = false;
        break;
      }
    }
    done.store(all_topics_done);
  }
};

inline int run_mode(int argc, char **argv,
                    const TracerNodeOptions &node_options) {
  RuntimeOptions options;
  std::string error;
  if (!parse_runtime_options(argc, argv, options, error)) {
    std::cerr << "Config/arg error: " << error << std::endl;
    return EXIT_CONFIG;
  }

  AppConfig app_config;
  if (!parse_app_config(options.config_json, app_config, error)) {
    std::cerr << "Config/arg error: " << error << std::endl;
    return EXIT_CONFIG;
  }

  bool use_streams = node_options.support_streams;
  bool use_aggregation = node_options.payload_aggregation;
  bool use_hb_aggregation = node_options.heartbeat_aggregation;
  bool use_hb_continuity = node_options.heartbeat_continuity;
  bool expect_stream_path = node_options.expect_stream_path;
  
  if (app_config.feature_qos_from_config) {
    use_streams = app_config.feature_qos.support_streams;
    use_aggregation = app_config.feature_qos.payload_aggregation;
    use_hb_aggregation = app_config.feature_qos.heartbeatAggregation;
    use_hb_continuity = app_config.feature_qos.heartbeat_continuity;
  }

  rtps::HeartbeatPolicyMode cfg_hb_policy =
      tracer_heartbeat_policy_mode(use_hb_continuity, node_options.reliable_transport);
  
  if (app_config.feature_qos_from_config) {
    if (app_config.feature_qos.heartbeat_policy_from_json) {
      cfg_hb_policy = app_config.feature_qos.heartbeat_policy;
    } else if (app_config.feature_qos.heartbeat_continuity) {
      cfg_hb_policy = rtps::HeartbeatPolicyMode::Continuity;
    }
  }

  const int max_hz = app_config.max_frequency_hz();
  const bool has_sporadic = [&]() {
    for (const auto &svc : app_config.services)
      if (svc.sending_pattern == "sporadic") return true;
    return false;
  }();
  const int timing_multiplier = has_sporadic ? 3 : 1;
  const int default_timeout_ms =
      std::max(15000, timing_multiplier * ((options.samples * 1000) / std::max(1, max_hz)) + 10000 + TIMEOUT_SLACK_MS +
                           POST_PUBLISH_GRACE_MS +
                           static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                                WARMUP_DURATION)
                                                .count()));
  const int timeout_ms = options.timeout_ms > 0 ? options.timeout_ms : default_timeout_ms;

  rtps::init();

  std::shared_ptr<SharedState> state(new SharedState());

  TraceConfig trace_cfg;
  trace_cfg.enabled = node_options.emit_tracepoints;
  if (app_config.test_id > 0) {
    trace_cfg.test_id = app_config.test_id;
  } else {
    trace_cfg.test_id = app_config.services.front().idx + 1;
  }

  emit_experiment_begin(trace_cfg);

  std::thread stats_thread;
  if (trace_cfg.enabled) {
    stats_thread = std::thread([state]() {
      uint64_t prev_proc_ticks = 0;
      uint64_t prev_total_ticks = 0;
      uint64_t prev_rss_bytes = 0;
      if (!read_process_stats_raw(prev_proc_ticks, prev_total_ticks, prev_rss_bytes)) {
        return;
      }

      const unsigned int hw_threads = std::thread::hardware_concurrency();
      const double num_cpus = hw_threads > 0 ? static_cast<double>(hw_threads) : 1.0;

      while (!state->stop.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));

        uint64_t proc_ticks = 0;
        uint64_t total_ticks = 0;
        uint64_t rss_bytes = 0;
        if (!read_process_stats_raw(proc_ticks, total_ticks, rss_bytes)) {
          continue;
        }

        const uint64_t delta_proc = proc_ticks - prev_proc_ticks;
        const uint64_t delta_total = total_ticks - prev_total_ticks;
        double cpu_percent = 0.0;
        if (delta_total > 0) {
          cpu_percent =
              (static_cast<double>(delta_proc) / static_cast<double>(delta_total)) *
              num_cpus * 100.0;
        }
        const double mem_mb = static_cast<double>(rss_bytes) / (1024.0 * 1024.0);

        lttng_ust_tracepoint(soatracer_trace_provider, machine_stats, cpu_percent, mem_mb);

        prev_proc_ticks = proc_ticks;
        prev_total_ticks = total_ticks;
      }
    });
  }

  const std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);

  std::vector<std::unique_ptr<PublisherWorker> > pubs;
  std::vector<std::unique_ptr<SubscriberWorker> > subs;
  std::vector<std::thread> workers;

  // Merge pub/sub services so they share one Domain/Participant
  ServiceConfig merged_pub;
  bool has_pub = false;
  std::vector<int> pub_timing_offsets;
  ServiceConfig merged_sub;
  bool has_sub = false;

  for (std::vector<ServiceConfig>::const_iterator it = app_config.services.begin();
       it != app_config.services.end(); ++it) {
    const ServiceConfig &svc = *it;
    if (svc.type == "pub") {
      if (!has_pub) {
        merged_pub = svc;
        has_pub = true;
      } else {
        for (std::vector<std::string>::const_iterator t = svc.topics.begin();
             t != svc.topics.end(); ++t) {
          merged_pub.topics.push_back(*t);
        }
      }
      for (size_t i = 0; i < svc.topics.size(); ++i) {
        pub_timing_offsets.push_back(svc.timing_offset_us);
      }
    } else if (svc.type == "sub") {
      if (!has_sub) {
        merged_sub = svc;
        has_sub = true;
      } else {
        for (std::vector<std::string>::const_iterator t = svc.topics.begin();
             t != svc.topics.end(); ++t) {
          merged_sub.topics.push_back(*t);
        }
      }
    }
  }

  // Min offset becomes the global period-start delay; rest are relative
  if (!pub_timing_offsets.empty()) {
    int min_offset = *std::min_element(pub_timing_offsets.begin(),
                                       pub_timing_offsets.end());
    merged_pub.timing_offset_us = min_offset;
    for (auto &v : pub_timing_offsets) v -= min_offset;
  }

  if (has_pub) {
    std::unique_ptr<PublisherWorker> worker(new PublisherWorker());
    worker->cfg = merged_pub;
    worker->topic_timing_offsets_us = std::move(pub_timing_offsets);
    worker->samples = options.samples;
    worker->support_streams = use_streams;
    worker->payload_aggregation = use_aggregation;
    worker->heartbeatAggregation = use_hb_aggregation;
    worker->heartbeat_continuity = use_hb_continuity;
    worker->heartbeat_policy_mode = cfg_hb_policy;
    worker->reliable_transport = node_options.reliable_transport;
    worker->trace_cfg = trace_cfg;
    worker->state = state;
    workers.push_back(std::thread(std::ref(*worker)));
    pubs.push_back(std::move(worker));
  }

  if (has_sub) {
    std::unique_ptr<SubscriberWorker> worker(new SubscriberWorker());
    worker->cfg = merged_sub;
    worker->samples = options.samples;
    worker->expect_stream_path = expect_stream_path;
    worker->support_streams = use_streams;
    worker->payload_aggregation = use_aggregation;
    worker->heartbeatAggregation = use_hb_aggregation;
    worker->heartbeat_continuity = use_hb_continuity;
    worker->heartbeat_policy_mode = cfg_hb_policy;
    worker->reliable_transport = node_options.reliable_transport;
    worker->trace_cfg = trace_cfg;
    worker->state = state;
    workers.push_back(std::thread(std::ref(*worker)));
    subs.push_back(std::move(worker));
  }

  while (!state->stop.load()) {
    bool all_done = true;

    for (std::vector<std::unique_ptr<PublisherWorker> >::const_iterator it = pubs.begin(); it != pubs.end(); ++it) {
      if (!(*it)->done.load()) {
        all_done = false;
        break;
      }
    }

    if (all_done) {
      for (std::vector<std::unique_ptr<SubscriberWorker> >::const_iterator it = subs.begin(); it != subs.end(); ++it) {
        if (!(*it)->done.load()) {
          all_done = false;
          break;
        }
      }
    }

    if (all_done) {
      break;
    }

    if (std::chrono::steady_clock::now() > deadline) {
      state->fail_once(EXIT_TIMEOUT,
                       "global timeout exceeded (" + std::to_string(timeout_ms) + " ms)");

      for (std::vector<std::unique_ptr<PublisherWorker> >::const_iterator it = pubs.begin();
           it != pubs.end(); ++it) {
        const PublisherWorker *pub = it->get();
        const size_t topics = pub->cfg.topics.size();
        for (size_t t = 0; t < topics; ++t) {
          uint32_t sent = 0;
          uint32_t last_seq = 0;
          if (t < pub->sent_counts.size()) {
            sent = pub->sent_counts[t];
            last_seq = pub->last_seq_per_topic[t];
          }
          std::cerr << "TEST_DIAG: pub[" << pub->cfg.topics[t] << "] "
                    << "sent=" << sent
                    << " expected=" << pub->samples
                    << " last_seq=" << last_seq
                    << std::endl;
        }
      }

      for (std::vector<std::unique_ptr<SubscriberWorker> >::const_iterator it = subs.begin();
           it != subs.end(); ++it) {
        const SubscriberWorker *sub = it->get();
        const size_t topics = sub->topic_ctxs.size();
        for (size_t t = 0; t < topics; ++t) {
          const TopicRecvCtx *ctx = sub->topic_ctxs[t].get();
          uint32_t received = ctx->received;
          uint32_t expected = static_cast<uint32_t>(ctx->target_samples);
          bool done = ctx->topic_done.load();
          std::cerr << "TEST_DIAG: sub[" << ctx->topic << "] "
                    << "recv=" << received
                    << " expected=" << expected
                    << " done=" << (done ? 1 : 0)
                    << std::endl;
        }
      }

      break;
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }

  state->stop.store(true);
  for (std::vector<std::unique_ptr<SubscriberWorker> >::const_iterator it = subs.begin(); it != subs.end(); ++it) {
    (*it)->cv.notify_all();
  }

  for (std::vector<std::thread>::iterator it = workers.begin(); it != workers.end(); ++it) {
    if (it->joinable()) {
      it->join();
    }
  }

  if (stats_thread.joinable()) {
    stats_thread.join();
  }

  emit_experiment_end(trace_cfg);

  if (state->failed.load()) {
    return state->fail_code.load();
  }

  for (std::vector<std::unique_ptr<PublisherWorker> >::const_iterator it = pubs.begin(); it != pubs.end(); ++it) {
    if (!(*it)->done.load()) {
      std::cerr << "TEST_FAIL: publisher did not complete" << std::endl;
      return EXIT_SEND_FAIL;
    }
  }
  for (std::vector<std::unique_ptr<SubscriberWorker> >::const_iterator it = subs.begin(); it != subs.end(); ++it) {
    if (!(*it)->done.load()) {
      std::cerr << "TEST_FAIL: subscriber did not complete" << std::endl;
      return EXIT_RECV_FAIL;
    }
  }

  std::cout << "TEST_PASS" << std::endl;
  return EXIT_OK;
}

} // namespace tracer
