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
# Builds hadoop.dll. Included from hadoop-common/src/CMakeLists.txt on Windows;
# on other platforms that file builds libhadoop itself.
#

set(SRC src/org/apache/hadoop)

# Build the zlib bindings if ZLIB_HOME, the directory with the zlib headers, is
# set. zlib1.dll is loaded at runtime.
if(DEFINED ENV{ZLIB_HOME})
    file(TO_CMAKE_PATH "$ENV{ZLIB_HOME}" ZLIB_HOME)
endif()
if(ZLIB_HOME AND EXISTS "${ZLIB_HOME}")
    set(ZLIB_SOURCE_FILES
        ${SRC}/io/compress/zlib/ZlibCompressor.c
        ${SRC}/io/compress/zlib/ZlibDecompressor.c)
else()
    message(STATUS "Build without zlib support. ZLIB_HOME=${ZLIB_HOME}")
    set(ZLIB_HOME "")
endif()

# Build the ISA-L bindings if the library is present. isa-l.dll is loaded at
# runtime.
file(TO_CMAKE_PATH "${CUSTOM_ISAL_PREFIX}" CUSTOM_ISAL_PREFIX)
file(TO_CMAKE_PATH "${CUSTOM_ISAL_LIB}" CUSTOM_ISAL_LIB)
set(ISAL_FOUND FALSE)
if(CUSTOM_ISAL_PREFIX)
    foreach(DIR "" /lib /bin)
        if(EXISTS "${CUSTOM_ISAL_PREFIX}${DIR}/isa-l.dll")
            set(ISAL_FOUND TRUE)
        endif()
    endforeach()
endif()
if(CUSTOM_ISAL_LIB AND EXISTS "${CUSTOM_ISAL_LIB}")
    set(ISAL_FOUND TRUE)
endif()
if(ISAL_FOUND)
    set(ISAL_SOURCE_FILES
        ${SRC}/io/erasurecode/isal_load.c
        ${SRC}/io/erasurecode/erasure_code.c
        ${SRC}/io/erasurecode/gf_util.c
        ${SRC}/io/erasurecode/erasure_coder.c
        ${SRC}/io/erasurecode/dump.c
        ${SRC}/io/erasurecode/jni_erasure_code_native.c
        ${SRC}/io/erasurecode/jni_common.c
        ${SRC}/io/erasurecode/jni_rs_encoder.c
        ${SRC}/io/erasurecode/jni_rs_decoder.c
        ${SRC}/io/erasurecode/jni_xor_encoder.c
        ${SRC}/io/erasurecode/jni_xor_decoder.c)
    set_source_files_properties(
        ${SRC}/io/erasurecode/isal_load.c
        ${SRC}/util/NativeCodeLoader.c
        PROPERTIES COMPILE_DEFINITIONS "HADOOP_ISAL_LIBRARY=L\"isa-l.dll\"")
elseif(REQUIRE_ISAL)
    message(FATAL_ERROR "Required ISA-L library could not be found. CUSTOM_ISAL_LIB=${CUSTOM_ISAL_LIB}, CUSTOM_ISAL_PREFIX=${CUSTOM_ISAL_PREFIX}")
endif()

set_source_files_properties(
    ${SRC}/yarn/server/nodemanager/windows_secure_container_executor.c
    PROPERTIES INCLUDE_DIRECTORIES ${CMAKE_CURRENT_SOURCE_DIR}/${SRC}/io/nativeio)

add_library(hadoop SHARED
    ${ZLIB_SOURCE_FILES}
    ${ISAL_SOURCE_FILES}
    ${SRC}/io/nativeio/file_descriptor.c
    ${SRC}/io/nativeio/NativeIO.c
    ${SRC}/security/JniBasedUnixGroupsMappingWin.c
    ${SRC}/util/bulk_crc32.c
    ${SRC}/util/NativeCodeLoader.c
    ${SRC}/util/NativeCrc32.c
    ${SRC}/yarn/server/nodemanager/windows_secure_container_executor.c)
target_include_directories(hadoop PRIVATE
    ${SRC}/io/erasurecode/include
    ${GENERATED_JAVAH}
    ${JNI_INCLUDE_DIRS}
    src
    ${ZLIB_HOME})
target_compile_definitions(hadoop PRIVATE _USRDLL NATIVE_EXPORTS)
target_compile_options(hadoop PRIVATE /wd4244)
target_link_libraries(hadoop PRIVATE libwinutils Ws2_32)
