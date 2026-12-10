package org.apache.tsfile.other;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.io.File;
import java.util.Arrays;
import java.util.List;

/**
 * TsFile-205: null-field contract on Java query results.
 * A selected series that exists but has no data in the query range must be
 * reported through RowRecord.isNull(i) with getField(i) == null, so callers can
 * check before dereferencing (documented contract).
 */
public class Rn205NullFieldTest {

  private static final String DEV = "root.r205.d1";
  private static final String DIR = "data/tsfile/rn205";

  @Test
  public void testNullFieldIsReportedAndCheckable() throws Exception {
    new File(DIR).mkdirs();
    File f = new File(DIR, "r205_tree.tsfile");
    f.delete();

    List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("v1", TSDataType.INT64, TSEncoding.PLAIN),
            new MeasurementSchema("v2", TSDataType.INT64, TSEncoding.PLAIN));

    try (TsFileWriter writer = new TsFileWriter(f)) {
      for (IMeasurementSchema s : schemas) {
        writer.registerTimeseries(DEV, s);
      }
      // v1 only outside [1000,1001]; v2 inside.
      Tablet t0 = new Tablet(DEV, schemas, 1);
      t0.addTimestamp(0, 100L);
      t0.addValue("v1", 0, 1L);
      writer.writeTree(t0);
      Tablet t1 = new Tablet(DEV, schemas, 2);
      int row = 0;
      for (long ts : new long[] {1000L, 1001L}) {
        t1.addTimestamp(row, ts);
        t1.addValue("v2", row, ts);
        row++;
      }
      writer.writeTree(t1);
    }

    try (TsFileSequenceReader seq = new TsFileSequenceReader(f.getAbsolutePath());
        TsFileReader reader = new TsFileReader(seq)) {
      List<Path> paths = Arrays.asList(new Path(DEV, "v1", true), new Path(DEV, "v2", true));
      QueryDataSet ds = reader.query(QueryExpression.create(paths, null));
      int rows = 0;
      int nullV1 = 0;
      int nullV2 = 0;
      while (ds.hasNext()) {
        RowRecord rec = ds.next();
        rows++;
        Assert.assertEquals(rec.getFields().size(), 2, "two value columns");
        // documented contract: check isNull before dereferencing
        for (int c = 0; c < rec.getFields().size(); c++) {
          if (rec.isNull(c)) {
            Assert.assertNull(rec.getField(c), "isNull implies getField==null");
          } else {
            Assert.assertNotNull(rec.getField(c));
            Assert.assertNotNull(rec.getField(c).getDataType(), "non-null field has type");
          }
        }
        if (rec.isNull(0)) {
          nullV1++;
        }
        if (rec.isNull(1)) {
          nullV2++;
        }
      }
      // Union of v1 (t=100) and v2 (t=1000/1001): 3 rows.
      Assert.assertEquals(rows, 3, "three union rows");
      Assert.assertEquals(nullV1, 2, "v1 empty at t=1000/1001");
      Assert.assertEquals(nullV2, 1, "v2 empty at t=100");
    }
  }
}
