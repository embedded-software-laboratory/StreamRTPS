macro(add_tracer_node name source)
  add_executable(${name} ${source})
  target_include_directories(${name} PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/../../tracepoints/include
  )
  # Enable both performance and debug tracepoints for all tracer binaries.
  # TRACE_PERF=1 activates RTPS_TRACE_PERF_EVENT (stream/aggregation/heartbeat paths).
  # TRACE_ALL=1  activates RTPS_TRACE_ALL_EVENT  (continuity state transitions, discovery, etc.).
  # TRACE_LOG=0  activates RTPS_TRACE_LOG_EMIT   (mirrors subsystem log messages into LTTng).
  target_compile_definitions(${name} PRIVATE TRACE_PERF=1 TRACE_ALL=1 TRACE_LOG=0)
  target_link_libraries(${name} PRIVATE embeddedrtps pthread soatracer_tp)
endmacro()

add_tracer_node(soatracer-be-embedded be_embedded_node.cpp)
add_tracer_node(soatracer-rl-embedded rl_embedded_node.cpp)
add_tracer_node(soatracer-be-streams be_streams_node.cpp)
add_tracer_node(soatracer-rl-streams rl_streams_node.cpp)
add_tracer_node(soatracer-be-payload-aggregated be_payload_aggregated_node.cpp)
add_tracer_node(soatracer-rl-payload-aggregated rl_payload_aggregated_node.cpp)
add_tracer_node(soatracer-rl-heart-aggregated rl_heart_aggregated_node.cpp)
add_tracer_node(soatracer-rl-heart-continuity rl_heart_continuity_node.cpp)
add_tracer_node(soatracer-rl-all-features rl_all_features_node.cpp)
