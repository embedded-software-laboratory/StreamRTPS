# ReqResp Example - Two Node Message Exchange

add_executable(MultiSender Sender.cpp)
target_include_directories(MultiSender PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(MultiSender embeddedrtps pthread)
configure_static_example(MultiSender)

add_executable(MultiResponder Responder.cpp)
target_include_directories(MultiResponder PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(MultiResponder embeddedrtps pthread)
configure_static_example(MultiResponder)

message(STATUS "ReqResp message exchange example configured")
