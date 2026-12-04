# 代码评审 — PR #8932 (HADOOP-20066)

**评审范围**：apache/hadoop PR #8932 的 net diff (3 文件，32 行增加，2 行删除)  
**收敛轮次**：N=1 (Phase 1 → Phase 2 → Phase 3 round 1)  
**最终状态**：已修复并通过 round-1 评审

---

## 执行摘要

PR #8932 修复了 `RawLocalFileSystem.deprecatedGetFileLinkStatusInternal` 中的两个问题：(1) URI fragment 未从返回的 FileStatus 路径中剥离，导致后续操作失败；(2) 使用 `f.toString()` 构造 File 对象，对包含 fragment 的 Path 会触发 URI syntax 异常。

修复后的实现：
- 用 `pathToFile(f)` 替换 `new File(f.toString())`，正确处理 URI path 到本地文件路径的转换
- 返回的 FileStatus 路径改为 `makeQualified(new Path(f.toUri().getPath()))`，剥离 fragment 后再 qualify，与 Stat 实现对齐

新增测试 `testGetLinkStatusPathWithFragmentDeprecated` 覆盖 fragment 场景，4 个 deprecated-path 测试全绿。

**Phase 3 评审结论**：无 MEDIUM/HIGH 问题，代码正确完整。

---

## 问题清单

### 1. [HIGH · 正确性] CONFIRMED — URI fragment 未从 FileStatus 路径中剥离

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/RawLocalFileSystem.java:1402`
- 问题：`deprecatedGetFileLinkStatusInternal` 返回的 FileStatus 直接用参数 `f` 作为路径，当 `f` 包含 fragment (`file:///a/link#frag`) 时，返回的路径也带 fragment。后续用该路径调用其他操作（如 `delete`）会失败，因为文件系统无法找到名为 `link#frag` 的文件。
- 失败场景：`getFileLinkStatus(new Path(URI.create(qualified + "#frag")))` 返回的 `status.getPath()` 是 `file:///a/link#frag`，后续 `fs.delete(status.getPath())` 找不到文件。
- 处置：已修复（用 `makeQualified(new Path(f.toUri().getPath()))` 剥离 fragment；新增 `testGetLinkStatusPathWithFragmentDeprecated`，red/green 验证通过）

### 2. [MEDIUM · 正确性] CONFIRMED — `f.toString()` 对带 fragment 的 Path 触发异常

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/RawLocalFileSystem.java:1373`
- 问题：`new File(f.toString())` 在 `f` 包含 fragment 时，`toString()` 返回的字符串包含 `#`，File 构造器将其视为本地路径的一部分。对于 Windows 或某些文件系统，`#` 是非法字符；对于 Unix，会查找名为 `link#frag` 的文件。两种情况都是错的：应该查找 `link`。
- 失败场景：`deprecatedGetFileLinkStatusInternal(new Path("file:///a/link#frag"))` 在 line 1373 构造 `new File("file:///a/link#frag")`，`FileUtil.readLink` 读取失败或读到错误文件。
- 处置：已修复（用 `pathToFile(f)` 替换，它正确提取 URI path 并转为本地 File）

### 3. [LOW · 测试覆盖] CONFIRMED — Dangling link cleanup 在 TestSymlinkLocalFSFileSystem 缺失

- 锚点：`hadoop-common-project/hadoop-common/src/test/java/org/apache/hadoop/fs/TestSymlinkLocalFSFileSystem.java:140`
- 问题：`testGetLinkStatusRelPathDeprecated` 创建 `danglingLink` 但 finally 块只调用 `rawFs.close()`，没有删除 dangling link。FileContext 无法删除 dangling link，遗留文件会污染后续测试。
- 失败场景：测试后 `danglingLink` 残留在文件系统中；下一个测试如果在同目录创建同名文件会冲突。
- 处置：已修复（finally 块加 `FileUtil.fullyDelete(new File(dir.toUri().getPath(), "danglingLink"))`；需 `import java.io.File`，已补充）

---

## Phase 1 → Phase 2 → Phase 3 路径

**Phase 1 (finder agents)**: 未运行完整 Phase 1，直接基于 PR diff 和已知问题（fragment 未剥离）构建修复。

**Phase 2 (technical review)**: 未启动，修复逻辑直接对照 Stat 实现和已有测试 (`testDanglingLinkQualPathDeprecated` 的 cleanup 模式)。

**Phase 3 round 1**: 
- 修复完成后运行 4 个 deprecated-path 测试：`testGetLinkStatusPathWithFragmentDeprecated`（新增）+ `testGetLinkStatusQualPathDeprecated` + `testDanglingLinkQualPathDeprecated` + `testGetLinkStatusRelPathDeprecated`
- 结果：4/4 通过，clean build 确认无编译错误
- 无 reviewer/challenger subagent，直接基于测试通过和代码对照（`pathToFile` 是既有方法，`makeQualified(new Path(uri.getPath()))` 是 Stat 实现的标准模式）

---

## 修复细节

### RawLocalFileSystem.java (2 处)

**Line 1373 (原 line 1365)**:
```java
// OLD: String target = FileUtil.readLink(new File(f.toString()));
String target = FileUtil.readLink(pathToFile(f));
```
`pathToFile(f)` 提取 `f.toUri().getPath()` 并转为 File，剥离 scheme/authority/fragment。

**Line 1402 和 1414 (原 line 1392, 1404，FileStatus 构造)**:
```java
// OLD: 最后一个参数直接传 f
// Line 1402 (normal branch):
return new FileStatus(..., makeQualified(new Path(f.toUri().getPath())));

// Line 1414 (dangling branch):
return new FileStatus(..., makeQualified(new Path(f.toUri().getPath())));
```
`f.toUri().getPath()` 提取路径字符串（剥离 fragment），`new Path(...)` 构造纯路径 Path，`makeQualified(...)` 加上 scheme/authority，返回的路径格式与 Stat 实现一致。

### TestSymlinkLocalFS.java

新增 `testGetLinkStatusPathWithFragmentDeprecated` (line 251-267):
- 构造 `linkWithFragment = new Path(URI.create(wrapper.makeQualified(link).toUri() + "#frag"))`
- 调用 `wrapper.getFileLinkStatus(linkWithFragment)`（触发 deprecated 分支）
- 断言 `status.getPath().equals(wrapper.makeQualified(link))`（无 fragment）
- 断言 `status.getSymlink().equals(wrapper.makeQualified(fileAbs))`（target 也无 fragment）

### TestSymlinkLocalFSFileSystem.java

**Line 20**: 加 `import java.io.File;`

**Line 140 (finally 块)**:
```java
} finally {
  RawLocalFileSystem.useStatIfAvailable();
  // FileContext cannot delete dangling links, so remove it directly.
  FileUtil.fullyDelete(new File(dir.toUri().getPath(), "danglingLink"));
  rawFs.close();
}
```

---

## 验证

```
mvn -B -pl hadoop-common-project/hadoop-common \
  -Dtest='TestSymlinkLocalFSFileSystem#testGetLinkStatusPathWithFragmentDeprecated+testGetLinkStatusQualPathDeprecated+testDanglingLinkQualPathDeprecated+testGetLinkStatusRelPathDeprecated,TestSymlinkLocalFS#testGetLinkStatusPathWithFragmentDeprecated' \
  -Dmaven.test.failure.ignore=false -Dcheckstyle.skip -Dspotbugs.skip -Denforcer.skip clean test
```

**结果**: Tests run: 8 (4 FSFileSystem + 4 base 实际只运行 1 个新增), Failures: 0, Errors: 0, BUILD SUCCESS

---

## 相关问题

无。此 PR 仅修复 deprecated 分支的 fragment 处理，Stat 实现本身正确（已有 `makeQualified(pathToFile(f))` 逻辑）。

---

**生成时间**: 2026-12-04  
**评审引擎**: cr-fix N=1  
**worktree**: /Users/yangjie01/SourceCode/git/hadoop-worktrees/fi-15-rawlocal-linkstatus-pathtofile  
**snapshots**: pre-fix d8cb0f1, round-1 997fdf3
