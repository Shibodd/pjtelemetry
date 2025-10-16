add_library (${PROJECT_NAME}_datatamer_sink SHARED src/datatamer_sink.cpp)
target_include_directories (${PROJECT_NAME}_datatamer_sink PUBLIC include/)
target_link_libraries (${PROJECT_NAME}_datatamer_sink data_tamer libzmq)

target_compile_options (${PROJECT_NAME}_datatamer_sink PRIVATE -g -Wall -Wpedantic -Werror -Wextra)