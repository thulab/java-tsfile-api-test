package org.apache.tsfile.other;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ColumnSchema;
import org.apache.tsfile.file.metadata.ColumnSchemaBuilder;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.read.query.dataset.ResultSet;
import org.apache.tsfile.read.v4.ITsFileReader;
import org.apache.tsfile.read.v4.TsFileReaderBuilder;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.v4.ITsFileWriter;
import org.apache.tsfile.write.v4.TsFileWriterBuilder;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * RN-143 用例 59/61/62：CLI 与 Java SDK 的跨实现互通（需求非功能「兼容性」）。
 *
 * <p>黑盒驱动真实 tsfile-cli 二进制（路径经 {@code TSFILE_CLI} 环境变量传入，默认 74 上
 * {@code cpp-tsfile-api-test/bin/tsfile-cli}），覆盖两个方向：
 *
 * <ul>
 *   <li>用例 59 {@code testCliWrittenFileReadByJavaSdk}：CLI 写出的 table 文件由 Java SDK 读回；
 *   <li>用例 61 {@code testSdkWrittenFileReadByCli}：Java SDK 写出的 table 文件由 CLI 的
 *       ls/schema/meta/count/head/cat 读取；
 *   <li>用例 62 {@code testTreeAlignedAndNonAlignedReadByCli}：Java SDK 写出的 aligned 与
 *       non-aligned tree 文件由 CLI 分命令组读取（Python SDK 无 aligned 写 API，故 aligned 侧仅 Java 生成）。
 * </ul>
 *
 * <p>已知缺陷：{@code sketch} 命令未实现（固定桩，PLM TsFile-156），用例 62 对 sketch 仅取证不重复断言契约。
 */
public class CliInteropTest {

  private static final String CLI =
      System.getenv("TSFILE_CLI") != null
          ? System.getenv("TSFILE_CLI")
          : "/data/test/plm-test-program/cpp-tsfile-api-test/bin/tsfile-cli";

  private Path workDir;

  @BeforeClass
  public void setUp() throws IOException {
    workDir = Files.createTempDirectory("rn143-java-interop-");
  }

  @AfterClass
  public void tearDown() throws IOException {
    if (workDir == null) {
      return;
    }
    try (Stream<Path> walk = Files.walk(workDir)) {
      walk.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
    }
  }

  // ==================== harness ====================

  private static final class CliResult {
    final int code;
    final String out;
    final String err;

    CliResult(int code, String out, String err) {
      this.code = code;
      this.out = out;
      this.err = err;
    }
  }

  private CliResult runCli(String... args) throws Exception {
    List<String> cmd = new ArrayList<>();
    cmd.add(CLI);
    cmd.addAll(Arrays.asList(args));
    Path outF = Files.createTempFile(workDir, "cli-out-", ".log");
    Path errF = Files.createTempFile(workDir, "cli-err-", ".log");
    ProcessBuilder pb = new ProcessBuilder(cmd);
    pb.redirectOutput(outF.toFile());
    pb.redirectError(errF.toFile());
    Process p = pb.start();
    if (!p.waitFor(30, TimeUnit.SECONDS)) {
      p.destroyForcibly();
      p.waitFor();
      throw new AssertionError("CLI 超时（30s）: " + cmd);
    }
    CliResult r =
        new CliResult(
            p.exitValue(),
            new String(Files.readAllBytes(outF), StandardCharsets.UTF_8),
            new String(Files.readAllBytes(errF), StandardCharsets.UTF_8));
    Files.deleteIfExists(outF);
    Files.deleteIfExists(errF);
    return r;
  }

  private static List<String[]> csvRows(String out) {
    List<String[]> rows = new ArrayList<>();
    for (String line : out.split("\n")) {
      if (!line.isEmpty()) {
        rows.add(line.split(",", -1));
      }
    }
    return rows;
  }

  private static int csvIndex(String[] header, String name) {
    for (int i = 0; i < header.length; i++) {
      if (header[i].equals(name)) {
        return i;
      }
    }
    throw new AssertionError("列不存在: " + name + " in " + Arrays.toString(header));
  }

  // ==================== 用例 59 ====================

  /** 用例 59：CLI write 产出的 table 文件，由 Java SDK 打开并逐值读回。 */
  @Test
  public void testCliWrittenFileReadByJavaSdk() throws Exception {
    Path csv = workDir.resolve("cli59-in.csv");
    Files.write(
        csv,
        Arrays.asList(
            "time,site,temp,note",
            "1000,beijing,20.5,alpha",
            "2000,beijing,21.0,beta",
            "1000,shanghai,22.5,gamma"));
    Path tsfile = workDir.resolve("cli59-out.tsfile");
    CliResult w =
        runCli(
            "write", "--table", "sensors", "--tag", "site", "STRING",
            "--field", "temp", "FLOAT", "--field", "note", "TEXT",
            "-i", csv.toString(), "-o", tsfile.toString());
    Assert.assertEquals(w.code, 0, "CLI write 失败: " + w.err);
    Assert.assertTrue(Files.exists(tsfile), "CLI 未产出文件");

    try (ITsFileReader reader = new TsFileReaderBuilder().file(tsfile.toFile()).build()) {
      Optional<TableSchema> opt = reader.getTableSchemas("sensors");
      Assert.assertTrue(opt.isPresent(), "Java SDK 读不到表 sensors");
      TableSchema schema = opt.get();
      List<IMeasurementSchema> cols = schema.getColumnSchemas();
      List<String> names = new ArrayList<>();
      for (IMeasurementSchema s : cols) {
        names.add(s.getMeasurementName());
      }
      Assert.assertEquals(names, Arrays.asList("site", "temp", "note"), "列名（含 TAG 列）");
      Assert.assertEquals(cols.get(0).getType(), TSDataType.STRING, "site 类型");
      Assert.assertEquals(cols.get(1).getType(), TSDataType.FLOAT, "temp 类型");
      Assert.assertEquals(cols.get(2).getType(), TSDataType.TEXT, "note 类型");

      Map<String, String> actual = new HashMap<>();
      int rows = 0;
      try (ResultSet rs =
          reader.query(
              "sensors",
              Arrays.asList("site", "temp", "note"),
              Long.MIN_VALUE,
              Long.MAX_VALUE)) {
        while (rs.next()) {
          String key = rs.getString("site") + "@" + rs.getLong("Time");
          actual.put(key, rs.getFloat("temp") + "|" + rs.getString("note"));
          rows++;
        }
      }
      Assert.assertEquals(rows, 3, "Java SDK 读回行数");
      Assert.assertEquals(actual.get("beijing@1000"), "20.5|alpha");
      Assert.assertEquals(actual.get("beijing@2000"), "21.0|beta");
      Assert.assertEquals(actual.get("shanghai@1000"), "22.5|gamma");
    }
  }

  // ==================== 用例 61 ====================

  /** Java SDK 写一个 table 文件（TAG site + FIELD temp FLOAT / note TEXT，3 行）。 */
  private void writeJavaTableFile(Path tsfile) throws Exception {
    List<String> colNames = Arrays.asList("site", "temp", "note");
    List<TSDataType> colTypes =
        Arrays.asList(TSDataType.STRING, TSDataType.FLOAT, TSDataType.TEXT);
    List<ColumnCategory> categories =
        Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD);
    List<ColumnSchema> columnSchemas = new ArrayList<>();
    for (int i = 0; i < colNames.size(); i++) {
      columnSchemas.add(
          new ColumnSchemaBuilder()
              .name(colNames.get(i))
              .dataType(colTypes.get(i))
              .category(categories.get(i))
              .build());
    }
    TableSchema schema = new TableSchema("sensors", columnSchemas);
    try (ITsFileWriter writer =
        new TsFileWriterBuilder().file(tsfile.toFile()).tableSchema(schema).build()) {
      Tablet tablet = new Tablet(colNames, colTypes);
      tablet.addTimestamp(0, 1000L);
      tablet.addValue("site", 0, "beijing");
      tablet.addValue("temp", 0, 20.5f);
      tablet.addValue("note", 0, "alpha");
      tablet.addTimestamp(1, 2000L);
      tablet.addValue("site", 1, "beijing");
      tablet.addValue("temp", 1, 21.0f);
      tablet.addValue("note", 1, "beta");
      tablet.addTimestamp(2, 1000L);
      tablet.addValue("site", 2, "shanghai");
      tablet.addValue("temp", 2, 22.5f);
      tablet.addValue("note", 2, "gamma");
      writer.write(tablet);
    }
  }

  /** 用例 61：Java SDK 写出的 table 文件由 CLI 的 ls/schema/meta/count/head/cat 读取。 */
  @Test
  public void testSdkWrittenFileReadByCli() throws Exception {
    Path tsfile = workDir.resolve("java61-sdk-table.tsfile");
    writeJavaTableFile(tsfile);

    // --- ls ---
    CliResult ls = runCli("ls", "-f", "csv", tsfile.toString());
    Assert.assertEquals(ls.code, 0, "ls 失败: " + ls.err);
    List<String[]> lsRows = csvRows(ls.out);
    Assert.assertEquals(Arrays.asList(lsRows.get(0)), Arrays.asList("model", "object"), "ls 表头");
    Assert.assertEquals(lsRows.size(), 2, "ls 数据行数");
    Assert.assertEquals(lsRows.get(1)[0], "table");
    Assert.assertEquals(lsRows.get(1)[1], "sensors");

    // --- schema ---
    CliResult sc = runCli("schema", "-f", "csv", tsfile.toString());
    Assert.assertEquals(sc.code, 0, "schema 失败: " + sc.err);
    List<String[]> scRows = csvRows(sc.out);
    Assert.assertEquals(
        Arrays.asList(scRows.get(0)),
        Arrays.asList("model", "object", "column", "category", "data_type", "encoding", "compression"),
        "schema 表头");
    Assert.assertEquals(scRows.size(), 4, "schema 行数 = 1 表 + 3 列");
    Assert.assertEquals(scRows.get(1)[2], "site");
    Assert.assertEquals(scRows.get(1)[3], "TAG");
    Assert.assertEquals(scRows.get(1)[4], "STRING");
    Assert.assertEquals(scRows.get(2)[2], "temp");
    Assert.assertEquals(scRows.get(2)[3], "FIELD");
    Assert.assertEquals(scRows.get(2)[4], "FLOAT");
    Assert.assertEquals(scRows.get(3)[2], "note");
    Assert.assertEquals(scRows.get(3)[3], "FIELD");
    Assert.assertEquals(scRows.get(3)[4], "TEXT");

    // --- meta ---
    CliResult meta = runCli("meta", "-f", "csv", tsfile.toString());
    Assert.assertEquals(meta.code, 0, "meta 失败: " + meta.err);
    List<String[]> metaRows = csvRows(meta.out);
    Assert.assertEquals(
        Arrays.asList(metaRows.get(0)), Arrays.asList("size_bytes", "format_version", "model"), "meta 表头");
    Assert.assertEquals(metaRows.get(1)[2], "table");
    Assert.assertEquals(
        Long.parseLong(metaRows.get(1)[0]), Files.size(tsfile), "meta size_bytes 应等于实际文件大小");

    // --- count ---
    CliResult cnt = runCli("count", "-t", "sensors", "-f", "csv", tsfile.toString());
    Assert.assertEquals(cnt.code, 0, "count 失败: " + cnt.err);
    List<String[]> cntRows = csvRows(cnt.out);
    int rcIdx = csvIndex(cntRows.get(0), "row_count");
    int nncIdx = csvIndex(cntRows.get(0), "non_null_count");
    Assert.assertEquals(cntRows.size(), 4, "count 行数 = 1 表 + 3 列");
    for (int i = 1; i <= 3; i++) {
      Assert.assertEquals(cntRows.get(i)[rcIdx], "3", "row_count 列 " + cntRows.get(i)[2]);
      Assert.assertEquals(cntRows.get(i)[nncIdx], "3", "non_null_count 列 " + cntRows.get(i)[2]);
    }

    // --- head（默认 10 / -n 2）---
    CliResult head2 = runCli("head", "-t", "sensors", "-n", "2", "-f", "csv", tsfile.toString());
    Assert.assertEquals(head2.code, 0, "head 失败: " + head2.err);
    List<String[]> headRows = csvRows(head2.out);
    Assert.assertEquals(Arrays.asList(headRows.get(0)), Arrays.asList("time", "site", "temp", "note"), "head 表头");
    Assert.assertEquals(headRows.size(), 3, "head -n 2 应产出 2 行数据");

    // --- cat（全量与逐值）---
    CliResult cat = runCli("cat", "-t", "sensors", "-f", "csv", tsfile.toString());
    Assert.assertEquals(cat.code, 0, "cat 失败: " + cat.err);
    List<String[]> catRows = csvRows(cat.out);
    Assert.assertEquals(catRows.size(), 4, "cat 行数 = 表头 + 3");
    int tIdx = csvIndex(catRows.get(0), "time");
    int sIdx = csvIndex(catRows.get(0), "site");
    int tempIdx = csvIndex(catRows.get(0), "temp");
    int nIdx = csvIndex(catRows.get(0), "note");
    Map<String, String> actual = new HashMap<>();
    for (int i = 1; i < catRows.size(); i++) {
      String[] r = catRows.get(i);
      actual.put(
          r[sIdx] + "@" + r[tIdx],
          Float.parseFloat(r[tempIdx]) + "|" + r[nIdx]);
    }
    Assert.assertEquals(actual.get("beijing@1000"), "20.5|alpha");
    Assert.assertEquals(actual.get("beijing@2000"), "21.0|beta");
    Assert.assertEquals(actual.get("shanghai@1000"), "22.5|gamma");
  }

  // ==================== 用例 62 ====================

  /** 写 non-aligned tree 文件：device root.db1.d1，m1 INT32 / m2 FLOAT，10 行。 */
  private void writeNonAlignedTreeFile(Path tsfile) throws Exception {
    String device = "root.db1.d1";
    List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("m1", TSDataType.INT32, TSEncoding.PLAIN),
            new MeasurementSchema("m2", TSDataType.FLOAT, TSEncoding.PLAIN));
    try (TsFileWriter writer = new TsFileWriter(tsfile.toFile())) {
      for (IMeasurementSchema s : schemas) {
        writer.registerTimeseries(device, s);
      }
      Tablet tablet = new Tablet(device, schemas, 4);
      for (int r = 0; r < 10; r++) {
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, 1000L + r);
        tablet.addValue("m1", row, 10 + r);
        tablet.addValue("m2", row, 0.5f + r);
        if (tablet.getRowSize() == tablet.getMaxRowNumber()) {
          writer.writeTree(tablet);
          tablet.reset();
        }
      }
      if (tablet.getRowSize() != 0) {
        writer.writeTree(tablet);
      }
    }
  }

  /** 写 aligned tree 文件：device root.db1.a1，m1 BOOLEAN / m2 INT32 / m3 INT64，6 行。 */
  private void writeAlignedTreeFile(Path tsfile) throws Exception {
    String device = "root.db1.a1";
    List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("m1", TSDataType.BOOLEAN, TSEncoding.PLAIN),
            new MeasurementSchema("m2", TSDataType.INT32, TSEncoding.PLAIN),
            new MeasurementSchema("m3", TSDataType.INT64, TSEncoding.PLAIN));
    try (TsFileWriter writer = new TsFileWriter(tsfile.toFile())) {
      writer.registerAlignedTimeseries(device, schemas);
      Tablet tablet = new Tablet(device, schemas, 4);
      for (int r = 0; r < 6; r++) {
        int row = tablet.getRowSize();
        tablet.addTimestamp(row, 2000L + r);
        tablet.addValue("m1", row, r % 2 == 0);
        tablet.addValue("m2", row, r);
        tablet.addValue("m3", row, (long) r * 100);
        if (tablet.getRowSize() == tablet.getMaxRowNumber()) {
          writer.writeAligned(tablet);
          tablet.reset();
        }
      }
      if (tablet.getRowSize() != 0) {
        writer.writeAligned(tablet);
      }
    }
  }

  /** 对单个 tree 文件执行 CLI 分命令组并断言（model=tree、device 与值正确）。 */
  private void assertTreeFileReadByCli(
      Path tsfile, String device, int expectRows, int expectFieldCount, String... measures)
      throws Exception {
    // ls
    CliResult ls = runCli("ls", "-f", "csv", tsfile.toString());
    Assert.assertEquals(ls.code, 0, "ls 失败: " + ls.err);
    List<String[]> lsRows = csvRows(ls.out);
    Assert.assertEquals(lsRows.size(), 2, "ls 行数");
    Assert.assertEquals(lsRows.get(1)[0], "tree", "ls model");
    Assert.assertEquals(lsRows.get(1)[1], device, "ls device");

    // schema
    CliResult sc = runCli("schema", "-f", "csv", tsfile.toString());
    Assert.assertEquals(sc.code, 0, "schema 失败: " + sc.err);
    List<String[]> scRows = csvRows(sc.out);
    Assert.assertEquals(scRows.size(), 1 + expectFieldCount, "schema 行数 = 测点数");
    for (int i = 1; i < scRows.size(); i++) {
      Assert.assertEquals(scRows.get(i)[0], "tree", "schema model");
      Assert.assertEquals(scRows.get(i)[1], device, "schema object");
      Assert.assertEquals(scRows.get(i)[3], "FIELD", "schema category");
    }

    // meta
    CliResult meta = runCli("meta", "-f", "csv", tsfile.toString());
    Assert.assertEquals(meta.code, 0, "meta 失败: " + meta.err);
    List<String[]> metaRows = csvRows(meta.out);
    Assert.assertEquals(metaRows.get(1)[2], "tree", "meta model");

    // count -d
    CliResult cnt = runCli("count", "-d", device, "-f", "csv", tsfile.toString());
    Assert.assertEquals(cnt.code, 0, "count 失败: " + cnt.err);
    List<String[]> cntRows = csvRows(cnt.out);
    Assert.assertEquals(cntRows.size(), 1 + expectFieldCount, "count 行数 = 测点数");
    int rcIdx = csvIndex(cntRows.get(0), "row_count");
    for (int i = 1; i < cntRows.size(); i++) {
      Assert.assertEquals(
          cntRows.get(i)[rcIdx], String.valueOf(expectRows), "row_count 测点 " + cntRows.get(i)[2]);
    }

    // head -n 2
    CliResult head = runCli("head", "-d", device, "-n", "2", "-f", "csv", tsfile.toString());
    Assert.assertEquals(head.code, 0, "head 失败: " + head.err);
    List<String[]> headRows = csvRows(head.out);
    Assert.assertEquals(headRows.size(), 3, "head -n 2 行数");

    // cat（全量、逐值）
    CliResult cat = runCli("cat", "-d", device, "-f", "csv", tsfile.toString());
    Assert.assertEquals(cat.code, 0, "cat 失败: " + cat.err);
    List<String[]> catRows = csvRows(cat.out);
    Assert.assertEquals(catRows.size(), 1 + expectRows, "cat 行数");
    String[] catHeader = catRows.get(0);
    Assert.assertEquals(catHeader[0], "time", "cat 首列应为 time");
    // 列名期望随 TsFile-158 修复更新（2026-10-10 复测口径：裸测量名；原全限定 device.mX 为修复前行为）
    Assert.assertEquals(catHeader.length, 1 + measures.length, "cat 列数 = 测点数");
    for (int c = 0; c < measures.length; c++) {
      Assert.assertEquals(catHeader[c + 1], measures[c], "cat 列名应为裸测量名");
    }

    // stats -d（记录型：断言计数与真实行数一致）
    CliResult stats = runCli("stats", "-d", device, "-f", "csv", tsfile.toString());
    Assert.assertEquals(stats.code, 0, "stats 失败: " + stats.err);
    List<String[]> stRows = csvRows(stats.out);
    Assert.assertEquals(stRows.size(), 1 + expectFieldCount, "stats 行数 = 测点数");
    int stNnc = csvIndex(stRows.get(0), "non_null_count");
    for (int i = 1; i < stRows.size(); i++) {
      Assert.assertEquals(
          stRows.get(i)[stNnc], String.valueOf(expectRows), "stats non_null_count 测点 " + stRows.get(i)[2]);
    }

    // export -d（导出文件与 cat 行数一致）
    Path exported = workDir.resolve(tsfile.getFileName() + ".export.csv");
    CliResult exp =
        runCli("export", "-d", device, "--type", "csv", "-o", exported.toString(), tsfile.toString());
    Assert.assertEquals(exp.code, 0, "export 失败: " + exp.err);
    List<String> expLines = Files.readAllLines(exported, StandardCharsets.UTF_8);
    Assert.assertEquals(expLines.size(), 1 + expectRows, "export 行数");

    // sketch：已知缺陷 TsFile-156（固定桩未实现），此处仅取证输出与 rc，不重复断言契约
    CliResult sk = runCli("sketch", tsfile.toString());
    System.out.println(
        "[已知缺陷 TsFile-156 取证] sketch rc="
            + sk.code
            + " 输出行数="
            + csvRows(sk.out).size()
            + " 首行="
            + (sk.out.isEmpty() ? "(空)" : sk.out.split("\n")[0]));
  }

  /** 用例 62：aligned / non-aligned tree 文件由 CLI 分命令组读取。 */
  @Test
  public void testTreeAlignedAndNonAlignedReadByCli() throws Exception {
    Path nonAligned = workDir.resolve("java62-tree-nonaligned.tsfile");
    writeNonAlignedTreeFile(nonAligned);
    assertTreeFileReadByCli(nonAligned, "root.db1.d1", 10, 2, "m1", "m2");

    Path aligned = workDir.resolve("java62-tree-aligned.tsfile");
    writeAlignedTreeFile(aligned);
    assertTreeFileReadByCli(aligned, "root.db1.a1", 6, 3, "m1", "m2", "m3");
  }
}
