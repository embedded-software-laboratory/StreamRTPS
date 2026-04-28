# ReqResp Example - Two Node Message Exchange

add_executable(RelSender RelSender.cpp)
target_include_directories(RelSender PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(RelSender embeddedrtps pthread)
configure_static_example(RelSender)

add_executable(RelResponder RelResponder.cpp)
target_include_directories(RelResponder PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(RelResponder embeddedrtps pthread)
configure_static_example(RelResponder)


message(STATUS "ReqResp message exchange example configured")
