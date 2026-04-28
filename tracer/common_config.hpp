#pragma once

#include <nlohmann/json.hpp>

#include <cstdint>
#include <string>
#include <vector>

#include "rtps/config/FeatureQOS.h"

namespace tracer {

using json = nlohmann::json;

struct ServiceConfig {
  std::string name;
  std::string type;
  int idx = 0;
  int type_index = 0;
  std::string topic;
  std::vector<std::string> topics;
  int frequency_hz = 10;
  int payload_size = 16;
  int aggregation_deadline_ms = 100;
  int publish_offset_us = 0;
  int timing_offset_us = 0;
  bool reliable = false;
  std::string sending_pattern = "periodic"; // "periodic", "sporadic"
};

struct FeatureQOSConfig {
  bool support_streams = false;
  bool payload_aggregation = false;
  bool heartbeatAggregation = false;
  bool heartbeat_continuity = false;
  bool heartbeat_policy_from_json = false;
  rtps::HeartbeatPolicyMode heartbeat_policy =
      rtps::HeartbeatPolicyMode::FixedFrequency;
};

struct TracerNodeOptions {
  bool support_streams = false;
  bool expect_stream_path = false;
  bool emit_tracepoints = true;
  bool payload_aggregation = false;
  bool heartbeat_aggregation = false;
  bool heartbeat_continuity = false;
  bool reliable_transport = false;

  static TracerNodeOptions be_embedded() {
    return {false, false, true, false, false, false, false};
  }

  static TracerNodeOptions rl_embedded() {
    return {false, false, true, false, false, false, true};
  }
  static TracerNodeOptions be_streams() {
    return {true, true, true, false, false, false, false};
  }
  static TracerNodeOptions rl_streams() {
    return {true, false, true, false, false, false, true};
  }
  static TracerNodeOptions be_payload_aggregated() {
    return {true, true, true, true, false, false, false};
  }
  static TracerNodeOptions rl_payload_aggregated() {
    return {true, false, true, true, false, false, true};
  }
  static TracerNodeOptions rl_heart_aggregated() {
    return {true, false, true, false, true, false, true};
  }
  static TracerNodeOptions rl_heart_continuity() {
    return {true, false, true, false, false, true, true};
  }
  static TracerNodeOptions rl_all_features() {
    return {true, false, true, false, true, true, true};
  }
};

struct AppConfig {
  int test_id = -1;
  std::vector<ServiceConfig> services;
  FeatureQOSConfig feature_qos;
  bool feature_qos_from_config = false;

  int max_frequency_hz() const {
    int max_hz = 1;
    for (std::vector<ServiceConfig>::const_iterator it = services.begin(); it != services.end(); ++it) {
      if (it->frequency_hz > max_hz) {
        max_hz = it->frequency_hz;
      }
    }
    return max_hz;
  }
};

inline bool parse_string_param(const json &node, const char *key, std::string &out) {
  if (!node.is_object() || !node.contains(key)) return false;
  const json &value = node.at(key);
  if (value.is_string()) { out = value.get<std::string>(); return true; }
  return false;
}

inline bool parse_int_param(const json &node, const char *key, int &out) {
  if (!node.is_object() || !node.contains(key)) {
    return false;
  }
  const json &value = node.at(key);
  try {
    if (value.is_number_integer()) {
      out = value.get<int>();
      return true;
    }
    if (value.is_number_float()) {
      out = static_cast<int>(value.get<double>());
      return true;
    }
    if (value.is_string()) {
      out = std::stoi(value.get<std::string>());
      return true;
    }
  } catch (...) {
    return false;
  }
  return false;
}

// Expands "{N}" (count) and "{a-b}" (range) in topic patternsinline std::vector<std::string> expand_topic_pattern(const std::string &pattern) {
  std::vector<std::string> result;

  const std::string::size_type open = pattern.find('{');
  if (open == std::string::npos) {
    result.push_back(pattern);
    return result;
  }
  const std::string::size_type close = pattern.find('}', open + 1);
  if (close == std::string::npos || close <= open + 1) {
    result.push_back(pattern);
    return result;
  }

  const std::string prefix = pattern.substr(0, open);
  const std::string suffix = pattern.substr(close + 1);
  const std::string inner = pattern.substr(open + 1, close - open - 1);

  int range_start = 0;
  int range_end = 0;
  const std::string::size_type dash = inner.find('-');
  try {
    if (dash != std::string::npos) {
      range_start = std::stoi(inner.substr(0, dash));
      range_end = std::stoi(inner.substr(dash + 1));
    } else {
      range_start = 0;
      range_end = std::stoi(inner) - 1;
    }
  } catch (...) {
    result.push_back(pattern);
    return result;
  }

  for (int i = range_start; i <= range_end; ++i) {
    result.push_back(prefix + std::to_string(i) + suffix);
  }
  return result;
}

inline bool parse_app_config(const std::string &json_config, AppConfig &out,
                             std::string &error) {
  json root;
  try {
    root = json::parse(json_config);
  } catch (const std::exception &e) {
    error = std::string("Config parse error: ") + e.what();
    return false;
  }

  if (!root.contains("services") || !root["services"].is_array()) {
    error = "Config must contain array field 'services'";
    return false;
  }

  AppConfig cfg;
  if (root.contains("id")) {
    try {
      if (root["id"].is_number_integer()) {
        cfg.test_id = root["id"].get<int>();
      } else if (root["id"].is_string()) {
        cfg.test_id = std::stoi(root["id"].get<std::string>());
      }
    } catch (...) {
      // Keep default value when parsing fails
    }
  }

  if (root.contains("feature_qos") && root["feature_qos"].is_object()) {
    cfg.feature_qos_from_config = true;
    const json &fq = root["feature_qos"];
    cfg.feature_qos.support_streams = fq.value("support_streams", false);
    cfg.feature_qos.payload_aggregation = fq.value("payload_aggregation", false);
    cfg.feature_qos.heartbeatAggregation = fq.value("heartbeatAggregation", false);
    cfg.feature_qos.heartbeat_continuity = fq.value("heartbeat_continuity", false);
    if (fq.contains("heartbeat_policy")) {
      cfg.feature_qos.heartbeat_policy_from_json = true;
      const std::string sched = fq["heartbeat_policy"].is_string()
                                    ? fq["heartbeat_policy"].get<std::string>()
                                    : std::string();
      if (sched == "continuity") {
        cfg.feature_qos.heartbeat_policy =
            rtps::HeartbeatPolicyMode::Continuity;
      } else if (sched == "adaptive") {
        cfg.feature_qos.heartbeat_policy =
            rtps::HeartbeatPolicyMode::AdaptiveFrequency;
      } else {
        cfg.feature_qos.heartbeat_policy =
            rtps::HeartbeatPolicyMode::FixedFrequency;
      }
    }
  }

  for (json::const_iterator svc_it = root["services"].begin(); svc_it != root["services"].end(); ++svc_it) {
    const json &svc_json = *svc_it;
    if (!svc_json.is_object()) {
      error = "Each service entry must be an object";
      return false;
    }

    ServiceConfig svc;
    svc.name = svc_json.value("name", std::string());
    svc.type = svc_json.value("type", std::string());
    svc.idx = svc_json.value("idx", 0);
    svc.type_index = svc_json.value("type_index", 0);
    svc.topic = svc_json.value("topic", std::string());

    if (svc_json.contains("topics") && svc_json["topics"].is_array()) {
      for (json::const_iterator t_it = svc_json["topics"].begin();
           t_it != svc_json["topics"].end(); ++t_it) {
        if (t_it->is_string()) {
          std::vector<std::string> expanded =
              expand_topic_pattern(t_it->get<std::string>());
          for (std::vector<std::string>::const_iterator e = expanded.begin();
               e != expanded.end(); ++e) {
            svc.topics.push_back(*e);
          }
        }
      }
    }

    if (svc.topics.empty() && !svc.topic.empty()) {
      svc.topics.push_back(svc.topic);
    }

    if (svc.type != "pub" && svc.type != "sub") {
      error = "Service type must be 'pub' or 'sub'";
      return false;
    }
    if (svc.topics.empty()) {
      error = "Service must specify 'topic' or non-empty 'topics'";
      return false;
    }

    if (svc.topic.empty()) {
      svc.topic = svc.topics.front();
    }

    if (svc_json.contains("parameters") && svc_json["parameters"].is_object()) {
      const json &params = svc_json["parameters"];

      int frequency = svc.frequency_hz;
      if (parse_int_param(params, "frequency", frequency) && frequency > 0) {
        svc.frequency_hz = frequency;
      }

      int size = svc.payload_size;
      bool size_found = parse_int_param(params, "size", size);
      if (!size_found && params.contains("data") && params["data"].is_object()) {
        size_found = parse_int_param(params["data"], "size", size);
      }
      if (size_found) {
        svc.payload_size = size;
      }

      int deadline = svc.aggregation_deadline_ms;
      bool deadline_found = parse_int_param(params, "aggregation_deadline_ms", deadline);
      if (!deadline_found) {
        deadline_found = parse_int_param(params, "deadline", deadline);
      }
      if (!deadline_found && params.contains("transmission_timing") && params["transmission_timing"].is_object()) {
        deadline_found = parse_int_param(params["transmission_timing"], "deadline", deadline);
      }
      if (!deadline_found && params.contains("topic_topology") && params["topic_topology"].is_object()) {
        deadline_found = parse_int_param(params["topic_topology"], "deadline", deadline);
      }
      if (deadline_found && deadline > 0) {
        svc.aggregation_deadline_ms = deadline;
      }

      int offset = svc.publish_offset_us;
      if (parse_int_param(params, "publish_offset_us", offset) && offset >= 0) {
        svc.publish_offset_us = offset;
      }

      int timing_offset = svc.timing_offset_us;
      if (parse_int_param(params, "timing_offset_us", timing_offset) && timing_offset >= 0) {
        svc.timing_offset_us = timing_offset;
      }

      parse_string_param(params, "sending_pattern", svc.sending_pattern);

      if (params.contains("reliable") && params["reliable"].is_boolean()) {
        svc.reliable = params["reliable"].get<bool>();
      } else if (params.contains("reliability") && params["reliability"].is_string()) {
        const std::string r = params["reliability"].get<std::string>();
        svc.reliable = (r == "reliable" || r == "RELIABLE");
      }
    }

    if (svc.payload_size < 4) {
      error = "Payload size must be >= 4 bytes";
      return false;
    }

    cfg.services.push_back(svc);
  }

  if (cfg.services.empty()) {
    error = "Config contains no services";
    return false;
  }

  out = cfg;
  return true;
}

} // namespace tracer
