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

#include "dirent.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

struct DIR_internal {
    HANDLE handle;
    WIN32_FIND_DATAA findData;
    int first;
    struct dirent entry;
};

static int mapWinErrorToErrno(DWORD err) {
    switch (err) {
    case ERROR_FILE_NOT_FOUND:
    case ERROR_PATH_NOT_FOUND:
    case ERROR_INVALID_NAME:
    case ERROR_BAD_NETPATH:
    case ERROR_BAD_NET_NAME:
        return ENOENT;
    case ERROR_ACCESS_DENIED:
        return EACCES;
    case ERROR_DIRECTORY:
        return ENOTDIR;
    default:
        return EIO;
    }
}

DIR *opendir(const char *path) {
    size_t len;
    char *pattern;
    DIR *dir;
    DWORD attrs;

    if (path == NULL || path[0] == '\0') {
        errno = ENOENT;
        return NULL;
    }

    attrs = GetFileAttributesA(path);
    if (attrs == INVALID_FILE_ATTRIBUTES) {
        errno = mapWinErrorToErrno(GetLastError());
        return NULL;
    }
    if ((attrs & FILE_ATTRIBUTE_DIRECTORY) == 0) {
        errno = ENOTDIR;
        return NULL;
    }

    len = strlen(path);
    /* Reserve room for optional '\\', '*', and trailing NUL. */
    pattern = (char *)malloc(len + 3);
    if (pattern == NULL) {
        errno = ENOMEM;
        return NULL;
    }
    memcpy(pattern, path, len);
    if (path[len - 1] != '\\' && path[len - 1] != '/') {
        pattern[len++] = '\\';
    }
    pattern[len++] = '*';
    pattern[len] = '\0';

    dir = (DIR *)calloc(1, sizeof(DIR));
    if (dir == NULL) {
        free(pattern);
        errno = ENOMEM;
        return NULL;
    }

    dir->handle = FindFirstFileA(pattern, &dir->findData);
    free(pattern);
    if (dir->handle == INVALID_HANDLE_VALUE) {
        DWORD err = GetLastError();
        free(dir);
        errno = mapWinErrorToErrno(err);
        return NULL;
    }
    dir->first = 1;
    return dir;
}

struct dirent *readdir(DIR *dir) {
    if (dir == NULL) {
        errno = EBADF;
        return NULL;
    }

    if (dir->first) {
        dir->first = 0;
    } else if (!FindNextFileA(dir->handle, &dir->findData)) {
        DWORD err = GetLastError();
        if (err != ERROR_NO_MORE_FILES) {
            errno = mapWinErrorToErrno(err);
        }
        return NULL;
    }

    strncpy(dir->entry.d_name, dir->findData.cFileName,
            sizeof(dir->entry.d_name) - 1);
    dir->entry.d_name[sizeof(dir->entry.d_name) - 1] = '\0';
    return &dir->entry;
}

int closedir(DIR *dir) {
    int rc = 0;

    if (dir == NULL) {
        errno = EBADF;
        return -1;
    }

    if (!FindClose(dir->handle)) {
        errno = mapWinErrorToErrno(GetLastError());
        rc = -1;
    }
    free(dir);
    return rc;
}
