/*
 * Node A - Message Exchange Peer
 *
 * This node:
 * - Sends periodic messages to Node B (topic Exchange_A2B)
 * - Receives periodic messages from Node B (topic Exchange_B2A)
 */

#include "ChainMessage.h"
#include "rtps/config/FeatureQOS.h"
#include "rtps/entities/Domain.h"
#include "rtps/rtps.h"

#include <atomic>
#include <array>
#include <chrono>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>

using namespace rtps::example;

class NodeA {
 public:
  static constexpr std::size_t kNumChannels = 4;

  NodeA() : m_sent(0), m_received(0) { prepareRTPS(); }

  void run() {
    std::cout << "=== Node A - Message Exchange Peer ===" << std::endl;
    std::cout << "Waiting 5 seconds for discovery..." << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(5));
    std::cout << "Starting periodic message exchange with Node B..." << std::endl;

    while (true) {
      const uint32_t seq = ++m_sent;
      for (std::size_t i = 0; i < kNumChannels; ++i) {
        sendMessage(seq, i);
      }
      std::this_thread::sleep_for(std::chrono::seconds(1));

      if (seq % 10 == 0) {
        std::cout << "Stats - sent: " << m_sent.load() << ", received: " << m_received.load() << std::endl;
      }
    }
  }

 private:
  rtps::Domain m_domain{rtps::FeatureQOS(
      true, true, false, rtps::HeartbeatPolicyMode::AdaptiveFrequency)};
  std::array<rtps::Writer *, kNumChannels> m_writersToB{};
  std::array<rtps::Reader *, kNumChannels> m_readersFromB{};
  std::array<std::string, kNumChannels> m_topicA2B{};
  std::array<std::string, kNumChannels> m_topicB2A{};

  std::atomic<uint32_t> m_sent;
  std::atomic<uint32_t> m_received;

  void prepareRTPS() {
    auto* part = m_domain.createParticipant();
    if (part == nullptr) {
      std::cerr << "Node A: failed to create participant" << std::endl;
      return;
    }

    m_domain.completeInit();

    for (std::size_t i = 0; i < kNumChannels; ++i) {
      m_topicA2B[i] = "Exchange_A2B_" + std::to_string(i);
      m_topicB2A[i] = "Exchange_B2A_" + std::to_string(i);

      m_writersToB[i] = m_domain.createWriter(*part, m_topicA2B[i].c_str(),
                                              "ChainMessageType", false, true);
      m_readersFromB[i] = m_domain.createReader(*part, m_topicB2A[i].c_str(),
                                                "ChainMessageType", false);
      if (m_writersToB[i] == nullptr || m_readersFromB[i] == nullptr) {
        std::cerr << "Node A: failed to create endpoints for channel " << i << std::endl;
        return;
      }
      m_readersFromB[i]->registerCallback(readerCallback, this);
    }
    std::cout << "Node A initialized" << std::endl;
  }

  void sendMessage(uint32_t sequence, std::size_t channel) {
    if (channel >= kNumChannels || m_writersToB[channel] == nullptr) {
      return;
    }

    ChainMessage msg;
    msg.sequenceNum = sequence;
    msg.timestamp = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                              std::chrono::steady_clock::now().time_since_epoch())
                                              .count());
    std::memset(msg.data, 0, sizeof(msg.data));
    msg.data[0] = 'A';

    uint8_t buffer[ChainMessage::SIZE];
    msg.serialize(buffer);

    auto *change = m_writersToB[channel]->newChange(rtps::ChangeKind_t::ALIVE,
                                                    buffer, ChainMessage::SIZE);
    if (change == nullptr) {
      std::cerr << "Node A: failed to send message #" << sequence
                << " on channel " << channel << std::endl;
      return;
    }

    std::cout << "Node A -> B[" << channel << "]: seq=" << sequence << std::endl;
  }

  static void readerCallback(void* callee, const rtps::ReaderCacheChange& cacheChange) {
    static_cast<NodeA*>(callee)->handleMessage(cacheChange);
  }

  void handleMessage(const rtps::ReaderCacheChange& cacheChange) {
    uint8_t buffer[ChainMessage::SIZE];
    if (!cacheChange.copyInto(buffer, ChainMessage::SIZE)) {
      std::cerr << "Node A: failed to copy received message" << std::endl;
      return;
    }

    ChainMessage msg;
    msg.deserialize(buffer);
    ++m_received;

    std::cout << "Node A <- B: seq=" << msg.sequenceNum << std::endl;
  }
};

int main() {
  rtps::init();
  NodeA nodeA;
  nodeA.run();
  return 0;
}
