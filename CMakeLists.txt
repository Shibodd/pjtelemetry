cmake_minimum_required(VERSION 3.25)

project (pjtelemetry VERSION 0.1 LANGUAGES CXX)



find_package (data_tamer)
find_package (ZeroMQ REQUIRED)
add_subdirectory (datatamer_sink)
add_subdirectory (plotjuggler_datastream)