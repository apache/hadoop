/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "expect.h"
#include "hdfs/hdfs.h"

#include <errno.h>
#include <jni.h>
#include <stddef.h>

#ifdef WIN32
#define DECLSPEC
#else
/* Windows rejects _JNI_IMPORT_OR_EXPORT_ on the definition; Linux requires it. */
#define DECLSPEC _JNI_IMPORT_OR_EXPORT_
#endif

/* Hook the JVM runtime functions to always fail. */
DECLSPEC jint JNICALL JNI_GetDefaultJavaVMInitArgs(void *args) {
    (void)args;
    return 1;
}

DECLSPEC jint JNICALL JNI_CreateJavaVM(JavaVM **pvm, void **penv, void *args) {
    (void)pvm;
    (void)penv;
    (void)args;
    return 1;
}

DECLSPEC jint JNICALL JNI_GetCreatedJavaVMs(JavaVM **vmBuf, jsize bufLen,
                                            jsize *nVMs) {
    (void)vmBuf;
    (void)bufLen;
    (void)nVMs;
    return 1;
}

int main(void) {
    /* Repeated failed getJNIEnv calls should return NULL without crashing. */
    EXPECT_NULL(hdfsConnectNewInstance(NULL, 0));
    EXPECT_NULL(hdfsConnectNewInstance(NULL, 0));
    return 0;
}
