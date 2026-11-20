package org.apache.tsfile.other;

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
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.record.datapoint.FloatDataPoint;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.v4.ITsFileWriter;
import org.apache.tsfile.write.v4.TsFileWriterBuilder;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * TsFile-168 supplemental coverage: FLOAT NaN/+Inf/-Inf/FLT_MAX round trip on
 * the Java API, which has no ALP enum and no Field range validation.
 *
 * Covers tree-model Tablet, tree-model writeRecord(TSRecord) and table-model
 * Tablet paths; every supported encoding must write and read back bit-exact.
 */
public class FloatSpecialValuesTest {

  private static final String DEV = "root.float_special.java";
  private static final String TABLE = "t_float_special_java";
  private static final File DIR = new File("data/tsfile/float_special");

  private static final String[] LABELS = {"NaN", "+Inf", "-Inf", "FLT_MAX"};
  private static final float[] FLOAT_VALUES = {
    Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, Float.MAX_VALUE
  };

  private static final TSEncoding[] TABLET_ENCODINGS = {
    TSEncoding.PLAIN, TSEncoding.RLE, TSEncoding.TS_2DIFF, TSEncoding.GORILLA_V1,
    TSEncoding.GORILLA, TSEncoding.CHIMP, TSEncoding.SPRINTZ, TSEncoding.RLBE
  };

  private static final TSEncoding[] RECORD_ENCODINGS = {
    TSEncoding.GORILLA, TSEncoding.PLAIN, TSEncoding.TS_2DIFF, TSEncoding.RLE
  };

  @AfterMethod
  public void cleanup() {
    File[] files = DIR.listFiles();
    if (files != null) {
      for (File file : files) {
        file.delete();
      }
    }
    DIR.delete();
  }

  private File file(String name) {
    DIR.mkdirs();
    return new File(DIR, name);
  }

  private float readTreeFloat(File f, String measurement) throws Exception {
    try (TsFileSequenceReader seq = new TsFileSequenceReader(f.getPath());
        TsFileReader reader = new TsFileReader(seq)) {
      QueryDataSet ds =
          reader.query(
              QueryExpression.create(
                  Collections.singletonList(new Path(DEV, measurement, true)), null));
      Assert.assertTrue(ds.hasNext(), "no row for " + f.getName());
      return ds.next().getFields().get(0).getFloatV();
    }
  }

  @Test
  public void testTreeTabletFloatSpecialValues() throws Exception {
    for (TSEncoding enc : TABLET_ENCODINGS) {
      for (int i = 0; i < LABELS.length; i++) {
        File f = file("tablet_" + enc + "_" + LABELS[i] + ".tsfile");
        List<IMeasurementSchema> schemas = new ArrayList<>();
        schemas.add(new MeasurementSchema("v", TSDataType.FLOAT, enc));
        try (TsFileWriter writer = new TsFileWriter(f)) {
          writer.registerTimeseries(DEV, schemas.get(0));
          Tablet tablet = new Tablet(DEV, schemas, 1);
          tablet.addTimestamp(0, 0L);
          tablet.addValue("v", 0, Float.valueOf(FLOAT_VALUES[i]));
          writer.writeTree(tablet);
        }
        Assert.assertEquals(
            Integer.toHexString(Float.floatToRawIntBits(readTreeFloat(f, "v"))),
            Integer.toHexString(Float.floatToRawIntBits(FLOAT_VALUES[i])),
            enc + " " + LABELS[i]);
      }
    }
  }

  @Test
  public void testTreeRecordFloatSpecialValues() throws Exception {
    for (TSEncoding enc : RECORD_ENCODINGS) {
      for (int i = 0; i < LABELS.length; i++) {
        File f = file("record_" + enc + "_" + LABELS[i] + ".tsfile");
        try (TsFileWriter writer = new TsFileWriter(f)) {
          writer.registerTimeseries(
              DEV, new MeasurementSchema("v", TSDataType.FLOAT, enc));
          TSRecord record = new TSRecord(DEV, 0L);
          record.addTuple(new FloatDataPoint("v", FLOAT_VALUES[i]));
          writer.writeRecord(record);
        }
        Assert.assertEquals(
            Integer.toHexString(Float.floatToRawIntBits(readTreeFloat(f, "v"))),
            Integer.toHexString(Float.floatToRawIntBits(FLOAT_VALUES[i])),
            enc + " " + LABELS[i]);
      }
    }
  }

  @Test
  public void testTableFloatSpecialValues() throws Exception {
    List<String> names = Arrays.asList("v", "d");
    List<ColumnSchema> columns = new ArrayList<>();
    columns.add(
        new ColumnSchemaBuilder()
            .name("v").dataType(TSDataType.FLOAT).category(ColumnCategory.FIELD).build());
    columns.add(
        new ColumnSchemaBuilder()
            .name("d").dataType(TSDataType.DOUBLE).category(ColumnCategory.FIELD).build());
    TableSchema schema = new TableSchema(TABLE, columns);
    File f = file("table_float_special.tsfile");
    try (ITsFileWriter writer =
        new TsFileWriterBuilder().file(f).tableSchema(schema).build()) {
      Tablet tablet = new Tablet(names, Arrays.asList(TSDataType.FLOAT, TSDataType.DOUBLE));
      for (int i = 0; i < LABELS.length; i++) {
        tablet.addTimestamp(i, i);
        tablet.addValue("v", i, Float.valueOf(FLOAT_VALUES[i]));
        tablet.addValue("d", i, Double.valueOf(Double.NaN));
      }
      writer.write(tablet);
    }
    try (ITsFileReader reader = new TsFileReaderBuilder().file(f).build();
        ResultSet rs =
            reader.query(TABLE, Arrays.asList("v", "d"), Long.MIN_VALUE, Long.MAX_VALUE)) {
      int row = 0;
      while (rs.next()) {
        Assert.assertEquals(
            Integer.toHexString(Float.floatToRawIntBits(rs.getFloat("v"))),
            Integer.toHexString(Float.floatToRawIntBits(FLOAT_VALUES[row])),
            "table " + LABELS[row]);
        Assert.assertEquals(
            Long.toHexString(Double.doubleToRawLongBits(rs.getDouble("d"))),
            Long.toHexString(Double.doubleToRawLongBits(Double.NaN)),
            "table double NaN row " + row);
        row++;
      }
      Assert.assertEquals(row, LABELS.length, "table row count");
    }
  }
}
