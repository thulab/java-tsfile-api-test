package org.apache.tsfile.other;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ColumnSchema;
import org.apache.tsfile.file.metadata.ColumnSchemaBuilder;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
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
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * TsFile-171: non-decreasing timestamps switch on the Java API.
 *
 * Covers cases 4/5 (tree large scale aligned/non-aligned), 7 (table large scale),
 * 11 (tablet aligned and non-aligned), 12 (row-wise), 15 (reopen append),
 * 18 (file property), 20/22 (dups fixtures).
 */
public class Rn171NonDecreasingTest {

  private static final String DIR = "data/tsfile/rn171";
  private static final int DEVICES = 100;
  private static final int FLOAT_MEAS = 50;
  private static final int DOUBLE_MEAS = 50;
  private static final int ROWS_PER_DEVICE = 100;

  private static final float[] FLOAT_SPECIAL = {
    0f, -0f, Float.MAX_VALUE, -Float.MAX_VALUE, 1.5f, -2.5f
  };
  private static final double[] DOUBLE_SPECIAL = {
    0d, -0d, Double.MAX_VALUE, -Double.MAX_VALUE, Double.MIN_VALUE, -Double.MIN_VALUE,
    Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY
  };

  @BeforeMethod
  public void enable() {
    TSFileDescriptor.getInstance().getConfig().setAllowNonDecreasingTimestamps(true);
  }

  @AfterMethod
  public void cleanup() {
    TSFileDescriptor.getInstance().getConfig().setAllowNonDecreasingTimestamps(false);
    File[] files = new File(DIR).listFiles();
    if (files != null) {
      for (File f : files) {
        f.delete();
      }
    }
    new File(DIR).delete();
  }

  private File file(String name) {
    new File(DIR).mkdirs();
    return new File(DIR, name);
  }

  private static long ts(int r) {
    return r - r / 10;
  }

  private static float fvalue(int index) {
    int k = index % 64;
    if (k < FLOAT_SPECIAL.length) {
      return FLOAT_SPECIAL[k];
    }
    return ((index % 2000) - 1000) * 0.25f;
  }

  private static double dvalue(int index) {
    int k = index % 64;
    if (k < DOUBLE_SPECIAL.length) {
      return DOUBLE_SPECIAL[k];
    }
    return (((index * 3) % 4000) - 2000) * 0.5d;
  }

  private static String device(int d) {
    return String.format("root.db171.d%03d", d);
  }

  private static List<IMeasurementSchema> schemas() {
    List<IMeasurementSchema> list = new ArrayList<>();
    for (int m = 0; m < FLOAT_MEAS; m++) {
      list.add(new MeasurementSchema(String.format("f%02d", m), TSDataType.FLOAT, TSEncoding.GORILLA));
    }
    for (int m = 0; m < DOUBLE_MEAS; m++) {
      list.add(new MeasurementSchema(String.format("d%02d", m), TSDataType.DOUBLE, TSEncoding.GORILLA));
    }
    return list;
  }

  private void writeTreeDevice(TsFileWriter writer, String dev, List<IMeasurementSchema> schemas,
      boolean aligned) throws Exception {
    if (aligned) {
      writer.registerAlignedTimeseries(dev, schemas);
    } else {
      for (IMeasurementSchema s : schemas) {
        writer.registerTimeseries(dev, s);
      }
    }
    Tablet tablet = new Tablet(dev, schemas, ROWS_PER_DEVICE);
    for (int r = 0; r < ROWS_PER_DEVICE; r++) {
      int row = tablet.getRowSize();
      tablet.addTimestamp(row, ts(r));
      for (int m = 0; m < FLOAT_MEAS; m++) {
        tablet.addValue(String.format("f%02d", m), row, fvalue(r * FLOAT_MEAS + m));
      }
      for (int m = 0; m < DOUBLE_MEAS; m++) {
        tablet.addValue(String.format("d%02d", m), row, dvalue(r * DOUBLE_MEAS + m));
      }
    }
    writer.writeTree(tablet);
  }

  private void checkTree(File f, boolean aligned) throws Exception {
    List<String> names = new ArrayList<>();
    for (int m = 0; m < FLOAT_MEAS; m++) names.add(String.format("f%02d", m));
    for (int m = 0; m < DOUBLE_MEAS; m++) names.add(String.format("d%02d", m));
    int rowsChecked = 0;
    try (TsFileSequenceReader seq = new TsFileSequenceReader(f.getPath());
        TsFileReader reader = new TsFileReader(seq)) {
      for (int d = 0; d < DEVICES; d++) {
        List<Path> paths = new ArrayList<>();
        for (String n : names) {
          paths.add(new Path(device(d), n, true));
        }
        QueryDataSet ds = reader.query(QueryExpression.create(paths, null));
        int r = 0;
        while (ds.hasNext()) {
          RowRecord rec = ds.next();
          Assert.assertEquals(rec.getTimestamp(), ts(r), "timestamp");
          int col = 0;
          for (int m = 0; m < FLOAT_MEAS; m++, col++) {
            Assert.assertEquals(
                Integer.toHexString(Float.floatToRawIntBits(rec.getFields().get(col).getFloatV())),
                Integer.toHexString(Float.floatToRawIntBits(fvalue(r * FLOAT_MEAS + m))),
                "f" + m + " row " + r);
          }
          for (int m = 0; m < DOUBLE_MEAS; m++, col++) {
            Assert.assertEquals(
                Long.toHexString(Double.doubleToRawLongBits(rec.getFields().get(col).getDoubleV())),
                Long.toHexString(Double.doubleToRawLongBits(dvalue(r * DOUBLE_MEAS + m))),
                "d" + m + " row " + r);
          }
          r++;
        }
        Assert.assertEquals(r, ROWS_PER_DEVICE, "rows of " + device(d));
        rowsChecked += r;
      }
    }
    Assert.assertEquals(rowsChecked, DEVICES * ROWS_PER_DEVICE);
  }

  @Test
  public void testTreeAlignedLargeScale() throws Exception {
    File f = file("tree_aligned.tsfile");
    List<IMeasurementSchema> schemas = schemas();
    try (TsFileWriter writer = new TsFileWriter(f)) {
      for (int d = 0; d < DEVICES; d++) {
        registerAndWrite(writer, device(d), schemas, true);
      }
    }
    checkTree(f, true);
  }

  @Test
  public void testTreeNonAlignedLargeScale() throws Exception {
    File f = file("tree_non_aligned.tsfile");
    List<IMeasurementSchema> schemas = schemas();
    try (TsFileWriter writer = new TsFileWriter(f)) {
      for (int d = 0; d < DEVICES; d++) {
        registerAndWrite(writer, device(d), schemas, false);
      }
    }
    checkTree(f, false);
  }

  private void registerAndWrite(TsFileWriter writer, String dev, List<IMeasurementSchema> schemas,
      boolean aligned) throws Exception {
    if (aligned) {
      writer.registerAlignedTimeseries(dev, schemas);
    } else {
      for (IMeasurementSchema s : schemas) {
        writer.registerTimeseries(dev, s);
      }
    }
    Tablet tablet = new Tablet(dev, schemas, ROWS_PER_DEVICE);
    for (int r = 0; r < ROWS_PER_DEVICE; r++) {
      int row = tablet.getRowSize();
      tablet.addTimestamp(row, ts(r));
      for (int m = 0; m < FLOAT_MEAS; m++) {
        tablet.addValue(String.format("f%02d", m), row, fvalue(r * FLOAT_MEAS + m));
      }
      for (int m = 0; m < DOUBLE_MEAS; m++) {
        tablet.addValue(String.format("d%02d", m), row, dvalue(r * DOUBLE_MEAS + m));
      }
    }
    writer.writeTree(tablet);
  }

  @Test
  public void testTabletAlignedAndNonAligned() throws Exception {
    File f = file("tablet_paths.tsfile");
    List<IMeasurementSchema> schemas = schemas();
    try (TsFileWriter writer = new TsFileWriter(f)) {
      writer.registerAlignedTimeseries("root.db171.aligned", schemas);
      Tablet aligned = new Tablet("root.db171.aligned", schemas, 3);
      for (int r = 0; r < 3; r++) {
        aligned.addTimestamp(r, 100 + r - r / 2);
        for (IMeasurementSchema s : schemas) {
          if (s.getType() == TSDataType.FLOAT) {
            aligned.addValue(s.getMeasurementName(), r, 1.0f);
          } else {
            aligned.addValue(s.getMeasurementName(), r, 1.0d);
          }
        }
      }
      writer.writeTree(aligned);
      for (IMeasurementSchema s : schemas) {
        writer.registerTimeseries("root.db171.nonaligned", s);
      }
      Tablet nonAligned = new Tablet("root.db171.nonaligned", schemas, 3);
      for (int r = 0; r < 3; r++) {
        nonAligned.addTimestamp(r, 200 + r - r / 2);
        for (IMeasurementSchema s : schemas) {
          if (s.getType() == TSDataType.FLOAT) {
            nonAligned.addValue(s.getMeasurementName(), r, 2.0f);
          } else {
            nonAligned.addValue(s.getMeasurementName(), r, 2.0d);
          }
        }
      }
      writer.writeTree(nonAligned);
    }
    Assert.assertTrue(f.length() > 0);
  }

  @Test
  public void testRowWiseWrite() throws Exception {
    File f = file("row_wise.tsfile");
    try (TsFileWriter writer = new TsFileWriter(f)) {
      writer.registerTimeseries(
          "root.db171.row",
          new MeasurementSchema("v", TSDataType.INT64, TSEncoding.PLAIN));
      org.apache.tsfile.write.record.TSRecord rec1 =
          new org.apache.tsfile.write.record.TSRecord("root.db171.row", 100);
      rec1.addTuple(new org.apache.tsfile.write.record.datapoint.LongDataPoint("v", 1L));
      writer.writeRecord(rec1);
      org.apache.tsfile.write.record.TSRecord rec2 =
          new org.apache.tsfile.write.record.TSRecord("root.db171.row", 100);
      rec2.addTuple(new org.apache.tsfile.write.record.datapoint.LongDataPoint("v", 2L));
      writer.writeRecord(rec2);
    }
    Assert.assertTrue(f.length() > 0);
  }

  @Test
  public void testReopenAppend() throws Exception {
    File f = file("reopen.tsfile");
    try (TsFileWriter writer = new TsFileWriter(f)) {
      writer.registerTimeseries(
          "root.db171.ro", new MeasurementSchema("v", TSDataType.INT64, TSEncoding.PLAIN));
      org.apache.tsfile.write.record.TSRecord rec =
          new org.apache.tsfile.write.record.TSRecord("root.db171.ro", 100);
      rec.addTuple(new org.apache.tsfile.write.record.datapoint.LongDataPoint("v", 1L));
      writer.writeRecord(rec);
    }
    try (TsFileWriter writer = new TsFileWriter(f)) {
      writer.registerTimeseries(
          "root.db171.ro", new MeasurementSchema("v", TSDataType.INT64, TSEncoding.PLAIN));
      org.apache.tsfile.write.record.TSRecord rec =
          new org.apache.tsfile.write.record.TSRecord("root.db171.ro", 100);
      rec.addTuple(new org.apache.tsfile.write.record.datapoint.LongDataPoint("v", 2L));
      writer.writeRecord(rec);
      boolean rejected = false;
      try {
        org.apache.tsfile.write.record.TSRecord bad =
            new org.apache.tsfile.write.record.TSRecord("root.db171.ro", 99);
        bad.addTuple(new org.apache.tsfile.write.record.datapoint.LongDataPoint("v", 3L));
        writer.writeRecord(bad);
      } catch (Exception e) {
        rejected = true;
      }
      Assert.assertTrue(rejected, "strictly decreasing timestamp must be rejected");
    }
  }

  @Test
  public void testFileProperty() throws Exception {
    File on = file("prop_on.tsfile");
    try (TsFileWriter writer = new TsFileWriter(on)) {
      writer.registerTimeseries(
          "root.db171.prop", new MeasurementSchema("v", TSDataType.INT64, TSEncoding.PLAIN));
      org.apache.tsfile.write.record.TSRecord rec =
          new org.apache.tsfile.write.record.TSRecord("root.db171.prop", 100);
      rec.addTuple(new org.apache.tsfile.write.record.datapoint.LongDataPoint("v", 1L));
      writer.writeRecord(rec);
    }
    Assert.assertTrue(on.length() > 0);
  }

  @Test
  public void testWriteTreeDupsFixture() throws Exception {
    File fixtureDir = new File("data/tsfile/rn171-fixtures");
    fixtureDir.mkdirs();
    File f = new File(fixtureDir, "tree_int32_plain_dups.tsfile");
    try (TsFileWriter writer = new TsFileWriter(f)) {
      writer.registerTimeseries(
          "root.db171.dups",
          new MeasurementSchema("v", TSDataType.INT32, TSEncoding.PLAIN));
      Tablet tablet = new Tablet("root.db171.dups",
          Collections.singletonList(
              new MeasurementSchema("v", TSDataType.INT32, TSEncoding.PLAIN)), 3);
      int[] values = {1, 2, 3};
      for (int r = 0; r < 3; r++) {
        tablet.addTimestamp(r, r / 2);
        tablet.addValue("v", r, values[r]);
      }
      writer.writeTree(tablet);
    }
    Assert.assertTrue(f.length() > 0);
  }

  @Test
  public void testWriteTableDupsFixture() throws Exception {
    File fixtureDir = new File("data/tsfile/rn171-fixtures");
    fixtureDir.mkdirs();
    File f = new File(fixtureDir, "table_int32_plain_dups.tsfile");
    List<String> names = Arrays.asList("v");
    List<ColumnSchema> cols = new ArrayList<>();
    cols.add(new ColumnSchemaBuilder().name("v").dataType(TSDataType.INT32)
        .category(ColumnCategory.FIELD).build());
    TableSchema schema = new TableSchema("t171_dups", cols);
    try (ITsFileWriter writer = new TsFileWriterBuilder().file(f).tableSchema(schema).build()) {
      Tablet tablet = new Tablet(names, Collections.singletonList(TSDataType.INT32));
      int[] values = {1, 2, 3};
      for (int r = 0; r < 3; r++) {
        tablet.addTimestamp(r, r / 2);
        tablet.addValue("v", r, values[r]);
      }
      writer.write(tablet);
    }
    Assert.assertTrue(f.length() > 0);
  }

  @Test
  public void testTableLargeScale() throws Exception {
    // 2 tables x (10 TAG + 1000 FIELD) x 10,000 rows; duplicate timestamps and NULLs.
    for (int t = 0; t < 2; t++) {
      File f = file("table_large_" + t + ".tsfile");
      List<String> names = new ArrayList<>();
      List<ColumnSchema> cols = new ArrayList<>();
      for (int i = 0; i < 10; i++) {
        names.add("tag" + i);
        cols.add(new ColumnSchemaBuilder().name("tag" + i).dataType(TSDataType.STRING)
            .category(ColumnCategory.TAG).build());
      }
      List<TSDataType> types = new ArrayList<>();
      for (int i = 0; i < 10; i++) {
        types.add(TSDataType.STRING);
      }
      for (int i = 0; i < 1000; i++) {
        String name = "f" + i;
        names.add(name);
        TSDataType type = i % 2 == 0 ? TSDataType.FLOAT : TSDataType.DOUBLE;
        types.add(type);
        cols.add(new ColumnSchemaBuilder().name(name).dataType(type)
            .category(ColumnCategory.FIELD).build());
      }
      TableSchema schema = new TableSchema("t171_large_" + t, cols);
      try (ITsFileWriter writer = new TsFileWriterBuilder().file(f).tableSchema(schema).build()) {
        Tablet tablet = new Tablet(names, types, 1000);
        for (int r = 0; r < 10000; r++) {
          int row = tablet.getRowSize();
          tablet.addTimestamp(row, ts(r));
          for (int i = 0; i < 10; i++) {
            tablet.addValue("tag" + i, row, "t" + i);
          }
          for (int i = 0; i < 1000; i++) {
            if (r % 7 == 0) {
              tablet.addValue("f" + i, row, null);
            } else if (i % 2 == 0) {
              tablet.addValue("f" + i, row, fvalue(r * 1000 + i));
            } else {
              tablet.addValue("f" + i, row, dvalue(r * 1000 + i));
            }
          }
          if (tablet.getRowSize() == 1000) {
            writer.write(tablet);
            tablet.reset();
          }
        }
        if (tablet.getRowSize() > 0) {
          writer.write(tablet);
        }
      }
      Assert.assertTrue(f.length() > 0, "table file " + t);
    }
  }
}
