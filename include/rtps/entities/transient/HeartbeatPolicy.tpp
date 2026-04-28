/*
This file is part of embeddedRTPS.
Author: i11 - Embedded Software, RWTH Aachen University
*/

#ifndef RTPS_HEARTBEAT_POLICY_TPP
#define RTPS_HEARTBEAT_POLICY_TPP

#include "rtps/entities/transient/HeartbeatPolicy.h"
#include "rtps/config/FeatureQOS.h"

#include <memory>

namespace rtps {

template <class NetworkDriver>
std::unique_ptr<HeartbeatPolicy> makeHeartbeatPolicy(
    HeartbeatPolicyMode mode, StatefulWriterT<NetworkDriver>*) {
  switch (mode) {
    case HeartbeatPolicyMode::AdaptiveFrequency:
      return std::make_unique<AdaptiveHeartbeatPolicy>();
    case HeartbeatPolicyMode::Continuity:
      return std::make_unique<ContinuityHeartbeatPolicy>();
    case HeartbeatPolicyMode::FixedFrequency:
    default:
      return std::make_unique<FixedFrequencyHeartbeatPolicy>();
  }
}

} // namespace rtps

#endif // RTPS_HEARTBEAT_POLICY_TPP
