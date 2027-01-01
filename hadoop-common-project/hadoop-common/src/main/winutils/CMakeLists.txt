#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

#
# Builds winutils.exe, and libwinutils.lib which hadoop.dll also links against.
# Included from hadoop-common/src/CMakeLists.txt on Windows.
#

# The caller must specify where winutils looks for its configuration file,
# relative to the directory containing winutils.exe.
if(NOT WSCE_CONFIG_DIR OR NOT WSCE_CONFIG_FILE)
    message(FATAL_ERROR "You must set the CMake variables WSCE_CONFIG_DIR and WSCE_CONFIG_FILE")
endif()

# winutils is deliberately built without optimization, which includes inlining.
foreach(FLAGS CMAKE_C_FLAGS_RELEASE CMAKE_CXX_FLAGS_RELEASE)
    string(REGEX REPLACE "/O[12x]" "/Od" ${FLAGS} "${${FLAGS}}")
    string(REGEX REPLACE "/Ob[0-3]" "" ${FLAGS} "${${FLAGS}}")
endforeach()

set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

# Generate the RPC client and server stubs.
if(CMAKE_C_COMPILER_ARCHITECTURE_ID STREQUAL "X86")
    set(MIDL_ENV win32)
else()
    string(TOLOWER "${CMAKE_C_COMPILER_ARCHITECTURE_ID}" MIDL_ENV)
endif()
add_custom_command(
    OUTPUT ${GENERATED_DIR}/hadoopwinutilsvc_h.h
           ${GENERATED_DIR}/hadoopwinutilsvc_c.c
           ${GENERATED_DIR}/hadoopwinutilsvc_s.c
    COMMAND midl /nologo /W2 /WX /char signed /env ${MIDL_ENV} /Oicf /app_config
            /robust /target NT60 /out ${GENERATED_DIR} /h hadoopwinutilsvc_h.h
            ${CMAKE_CURRENT_SOURCE_DIR}/hadoopwinutilsvc.idl
    DEPENDS hadoopwinutilsvc.idl
    COMMENT "Compiling hadoopwinutilsvc.idl"
    VERBATIM)

# Generate the event log messages.
add_custom_command(
    OUTPUT ${GENERATED_DIR}/winutils_msg.h
           ${GENERATED_DIR}/winutils_msg.rc
    COMMAND mc -U -z winutils_msg -r ${GENERATED_DIR} -h ${GENERATED_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/winutils.mc
    DEPENDS winutils.mc
    COMMENT "Compiling winutils.mc"
    VERBATIM)

add_library(libwinutils STATIC
    client.c
    config.cpp
    libwinutils.c
    ${GENERATED_DIR}/hadoopwinutilsvc_c.c
    ${GENERATED_DIR}/hadoopwinutilsvc_h.h)
target_include_directories(libwinutils PUBLIC include PRIVATE ${GENERATED_DIR})
target_compile_definitions(libwinutils PRIVATE
    WSCE_CONFIG_DIR=${WSCE_CONFIG_DIR}
    WSCE_CONFIG_FILE=${WSCE_CONFIG_FILE})

# The stubs are also listed as sources of libwinutils. Linking against it makes
# its build, and so the MIDL step, finish before winutils starts.
add_executable(winutils
    chmod.c
    chown.c
    groups.c
    hardlink.c
    ls.c
    main.c
    readlink.c
    service.c
    symlink.c
    systeminfo.c
    task.c
    ${GENERATED_DIR}/hadoopwinutilsvc_s.c
    ${GENERATED_DIR}/winutils_msg.h
    ${GENERATED_DIR}/winutils_msg.rc)
target_include_directories(winutils PRIVATE ${GENERATED_DIR})
target_compile_definitions(winutils PRIVATE _CONSOLE)
target_link_libraries(winutils PRIVATE libwinutils)
