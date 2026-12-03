# Review: PR #8927 — FileContext.Util#copy does not reject copying a directory into itself or its subdirectory when both paths have the same authority

## 1. Summary

HADOOP-20063. `isSameFS` used to return false whenever both paths had a non-null, equal authority, so `checkDependencies` never ran for HDFS, ViewFs or any authority-bearing file system; the directory-into-its-subdirectory copy recursed until the path-length limit. The change makes `isSameFS` ask the source file system's `checkPath` about the destination, and compares URI paths instead of qualified strings.

The core fix is correct. This run closed three string-handling gaps around it: a root source, a `Path(URI)` source with a trailing separator, and a file copied onto itself. Each new case was verified red against the previous code and green after the fix (`TestFileContextCopyDependencies`, 10/10).

## 2. Findings (most severe first)

### 1. [HIGH · 正确性] CONFIRMED — A trailing separator on the source bypasses the check and can truncate a file

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileContext.java:2287`
- 问题：`Path(URI)` preserves a trailing separator and `makeQualified` keeps it (`/a/`), while the string constructor strips it; the old code built `srcq = "/a//"`, so `dstq.startsWith(srcq)` never matched. Copying `/a/` onto `/a` with overwrite then recursed into the children, and the child file copy opened the source and re-created the same inode with CREATE|OVERWRITE.
- 失败场景：`copy(new Path(URI.create("file:/a/")), new Path("file:/a"), false, true)` left the file `/a/x` at 0 bytes.
- 处置：已修复（入口 `stripTrailingSeparator`；`checkDependencies` 用 `withTrailingSeparator` 并改 `equals` 判自身；新增 `testCopyTrailingSeparatorSourceToItself`，red/green 已验证）

### 2. [HIGH · 正确性] CONFIRMED — A file copied onto itself is never checked

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileContext.java:2231`
- 问题：`checkDependencies` runs only for directories; the file branch opens the source and creates the destination without any equality guard.
- 失败场景：`copy(f, f, false, true)` on `file:/a/x` truncates the file. Pre-existing, but the same call path and the same data-loss outcome as finding 1.
- 处置：已修复（入口对归一化后的路径做同 FS 判等，覆盖 URI 里省略默认端口的写法；新增 `testCopyFileToItself` 与 `testCopyFileToItselfOmittedDefaultPort`）

### 3. [MEDIUM · 正确性] CONFIRMED — A filesystem root source bypasses the check

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileContext.java:2286`
- 问题：`getPath()` of a root is `/`, so `srcq` became `//`; every destination is `/x/…`, which never starts with `//`. The same root written without the trailing slash parses to the empty path, giving `srcq = /`, and is rejected — two spellings of the same root behave differently.
- 失败场景：`copy(new Path("hdfs://nn:8020/"), new Path("hdfs://nn:8020/tmp/c"))` created `/tmp/c`, then threw a misleading "Cannot copy /tmp to its subdirectory ..." from a child copy, with no cleanup.
- 处置：已修复（`withTrailingSeparator` 把 `/` 保持为 `/`；root 源先走 `checkDependencies`；新增 `testCopyFilesystemRootToSubdirectory`，red/green 已验证）

### 4. [LOW · 正确性] CONFIRMED — An empty source name broke `checkDest`

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileContext.java:2285`
- 问题：a root source has an empty `getName()`; when the destination already exists as a file and overwrite is false, `checkDest` built `new Path(dst, "")` and threw `IllegalArgumentException` instead of a clear message.
- 失败场景：`copy(file:/, anExistingFile)` raised "Can not create a Path from an empty string".
- 处置：已修复（root 源先判依赖；`checkDest` 传入 null 时用 `dst` 拼消息；新增 `testCopyFilesystemRootToExistingFile` 覆盖该分支）

### 5. [LOW · 行为兼容] CONFIRMED — Host aliases bypass the check

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileContext.java:2310`
- 问题：`checkPath` compares host strings, so `file:/a` vs `file://localhost/a/b`, or `hdfs://localhost` vs `hdfs://127.0.0.1`, count as different file systems and skip the dependency check. Pre-existing; a full fix needs authority canonicalization.
- 失败场景：`copy(new Path("file:/a"), new Path("file://localhost/a/b"))` is allowed and can partially copy before failing; for a file, the same spelling difference can truncate it. The impact is data loss, but the trigger is a non-default authority spelling.
- 处置：未修复（原因：需要 host 规范化，hadoop-common 内没有干净改法；已在 `isSameFS` javadoc 写明 host 别名和 mount 间接都不在判断范围内）

### 6. [LOW · 可维护性] CONFIRMED — FileUtil#checkDependencies has the same string-prefix logic

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileUtil.java:336`
- 问题：the other copy entry point has its own `checkDependencies` with the same blind spots (root/trailing separator, `srcFS == dstFS`); out of this PR's diff.
- 失败场景：`FileUtil.copy` shows the same root/trailing-separator behavior.
- 处置：未修复（原因：不在本 PR 范围；留 follow-up，避免两个入口的行为继续分叉）

## 3. Conclusion

The `isSameFS` change is correct, and the ViewFs cross-mount concern from the first review round is a false positive: in the cited case the destination is not a path-prefix subdirectory of the source, so the new predicate does not fire. This run fixed the three real string-handling gaps and verified each red before the fix and green after (`TestFileContextCopyDependencies`, 10/10). Findings 5 and 6 are recorded in the dismissal ledger; the host-alias limitation is now stated in the `isSameFS` javadoc.
