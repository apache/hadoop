# 代码评审 — PR #8928 (HADOOP-20067)

**评审范围**：apache/hadoop PR #8928 net diff (FileUtil.java, FileSystem.java, ChecksumFileSystem.java, HarFileSystem.java, TestLocalFSCopyFromLocal.java)
**收敛轮次**：N=1，本次运行无代码改动（Phase 2 结论：PR 正确，所有 finding 均在范围外或可接受）
**最终状态**：通过，无修改

---

## 执行摘要

PR #8928 修复了 `FileUtil.copy` 目录递归时忽略子项拷贝返回值的问题：当任意子项拷贝失败时，原代码仍会删除源目录，导致数据丢失。修复后引入 `copiedAll` 标志追踪递归结果；`copyToLocalFile` 在 `FileUtil.copy` 返回 false 时抛出 `IOException`，不再静默失败。

Phase 1 finder 发现 4 条 finding，Phase 2 技术评审对全部 4 条逐一判定。结论：代码正确，无 HIGH/MEDIUM 漏报，PR 可以合入。

---

## 问题清单

### 1. [MEDIUM · 正确性] FALSE POSITIVE — copiedAll 无法区分"拷贝失败"与"删除失败"

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileUtil.java:487`
- 问题：`copiedAll` 为 false 时，调用方无法区分"某子项拷贝本身失败"与"拷贝成功但 delete 返回 false"。Phase 1 建议 `return srcFS.delete(src, true) || !srcFS.exists(src)` 把"已消失"视为成功。
- 失败场景：delete 因某种原因返回 false 但文件实际已删除；调用方收到 false 误以为拷贝失败。
- 处置：不改（Phase 2 判定：delete 返回 false 的歧义在 trunk 中本已存在，建议的修改是独立增强，不在本 PR 范围；本 PR 目标是"拷贝失败时不删源"，已达成）

### 2. [MEDIUM · 正确性] FALSE POSITIVE — ChecksumFileSystem.delete 对 FileNotFoundException 返回 false

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/ChecksumFileSystem.java:1086`
- 问题：`ChecksumFileSystem.delete` 在 `getFileStatus` 抛 `FileNotFoundException` 时返回 false，可能使 `copiedAll` 变 false 而阻止父目录删除。
- 失败场景：子项已被删除后再次调用 delete，返回 false，导致父目录未删除。
- 处置：不改（Phase 2 判定：copiedAll 逻辑每个子项只调用一次 delete，不存在二次调用场景；`|| !srcFS.exists(src)` 是独立增强）

### 3. [LOW · 可维护性] REAL — throw 块的消息格式在 4 处重复

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileSystem.java:2658`
- 问题：`"Failed to " + (delSrc ? "move " : "copy ") + src + " to " + dst` 在 FileSystem、ChecksumFileSystem、LocalFileSystem、HarFileSystem 各写一遍。
- 失败场景：修改消息格式时需改 4 处，遗漏会导致不一致。
- 处置：不改（Phase 2 判定：重复量小，提取为 package-private helper 价值有限，可接受）

### 4. [MEDIUM · API 一致性] REAL，存量问题 — copyFromLocalFile 不抛异常，存在调用方忽略返回值

- 锚点：`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/LocalFileSystem.java:92`
- 问题：`copyToLocalFile` 现在抛异常，`copyFromLocalFile` 仍静默失败；`NflyFSystem.repair`、`FSDownload` 等调用方忽略返回值。
- 失败场景：通过 copyFromLocalFile 失败的拷贝被调用方当作成功，后续逻辑以不存在的文件为前提继续执行。
- 处置：不改（Phase 2 判定：本 PR 范围是 copyToLocalFile 路径；copyFromLocalFile 的不对称是存量行为，改动需独立评估所有调用方，留 follow-up）

---

## Phase 1 → Phase 2 路径

**Phase 1 finder** 在 net.diff 中找到上述 4 条。  
**Phase 2 technical review** 结论：F1/F2 修复建议是有效增强但超出本 PR 范围；F3 重复量可接受；F4 是存量 API 不一致。无 HIGH，所有 MEDIUM 均有明确的"存量/范围外"依据。**无代码改动。**

**Phase 3**：本次运行未修改任何源文件，diff 为空，无需 closing round 评审。

---

## 验证

**构建验证**（已运行，只用于确认无回归）：

```
mvn -B -pl hadoop-common-project/hadoop-common \
  -Dtest='TestLocalFSCopyFromLocal' \
  -Dmaven.test.failure.ignore=false ... test
```

pre-existing 失败：`testReportChecksumFailure` 在 trunk 源码上也失败（非本 PR 回归，已核实）。  
新增测试：`testSourceIntoDestinationSubDirectoryWithDelSrc` — 验证拷贝到自身子目录时源不被删除。

---

**生成时间**：2026-12-04  
**评审引擎**：cr-fix N=1  
**worktree**：/Users/yangjie01/SourceCode/git/hadoop-worktrees/fi-10-fileutil-copy-child-result  
**snapshot**：pre-fix d3362be（round-1 = pre-fix，无代码改动）
