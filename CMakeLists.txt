cmake_minimum_required(VERSION 3.25)
project(Dynamo_inspired_NoSQL)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(ZLIB REQUIRED)

# Node server
add_executable(node
        node.cpp
        store.cpp
)

target_include_directories(node PRIVATE ${ZLIB_INCLUDE_DIRS})
target_link_libraries(node PRIVATE ZLIB::ZLIB pthread)

# Client CLI
add_executable(client
        client.cpp
        store.cpp
)

target_include_directories(client PRIVATE ${ZLIB_INCLUDE_DIRS})
target_link_libraries(client PRIVATE ZLIB::ZLIB pthread)

# Warnings
if(MSVC)
    target_compile_options(node   PRIVATE /W4 /permissive-)
    target_compile_options(client PRIVATE /W4 /permissive-)
else()
    target_compile_options(node   PRIVATE -Wall -Wextra -Wpedantic)
    target_compile_options(client PRIVATE -Wall -Wextra -Wpedantic)
endif()