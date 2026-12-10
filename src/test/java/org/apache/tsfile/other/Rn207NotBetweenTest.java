package org.apache.tsfile.other;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileReader;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.expression.impl.GlobalTimeExpression;
import org.apache.tsfile.read.expression.QueryExpression;
import org.apache.tsfile.read.filter.factory.TimeFilterApi;
import org.apache.tsfile.read.query.dataset.QueryDataSet;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.datapoint.LongDataPoint;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

/**
 * TsFile-191 / TsFile-207 (Java): NOT BETWEEN must not drop rows after fully
 * filtered pages. 3 devices x 21 rows in 3 chunks of 7 rows; page sizes
 * 2/3/4/5/7; expected 17 rows per device (t in [0,6] U [11,20]) = 51 rows.
 */
public class Rn207NotBetweenTest {

  private static final String[] DEVICES = {
    "root.r191.d1", "root.r191.d2", "root.r191.d3"
  };
  private static final String DIR = "data/tsfile/rn207";

  @Test
  public void testNotBetweenKeepsRowsAfterFullyFilteredPages() throws Exception {
    new File(DIR).mkdirs();
    TSFileConfig cfg = TSFileDescriptor.getInstance().getConfig();
    int oldPage = cfg.getMaxNumberOfPointsInPage();
    try {
      for (int pageRows : new int[] {2, 3, 4, 5, 7}) {
        File f = new File(DIR, "r191_p" + pageRows + ".tsfile");
        f.delete();
        cfg.setMaxNumberOfPointsInPage(pageRows);
        try (TsFileWriter writer = new TsFileWriter(f)) {
          for (String d : DEVICES) {
            writer.registerTimeseries(
                d, new MeasurementSchema("v", TSDataType.INT64, TSEncoding.PLAIN));
          }
          for (int chunk = 0; chunk < 3; chunk++) {
            for (String d : DEVICES) {
              for (int i = chunk * 7; i < chunk * 7 + 7; i++) {
                TSRecord r = new TSRecord(d, i);
                r.addTuple(new LongDataPoint("v", (long) i));
                writer.writeRecord(r);
              }
            }
            writer.flush();
          }
        }
        try (TsFileSequenceReader seq = new TsFileSequenceReader(f.getAbsolutePath());
            TsFileReader reader = new TsFileReader(seq)) {
          List<Path> paths = new ArrayList<>();
          for (String d : DEVICES) {
            paths.add(new Path(d, "v", true));
          }
          int total = 0;
          for (String d : DEVICES) {
            List<Path> one = new ArrayList<>();
            one.add(new Path(d, "v", true));
            QueryDataSet all = reader.query(QueryExpression.create(one, null));
            int allRows = 0;
            while (all.hasNext()) {
              all.next();
              allRows++;
            }
            Assert.assertEquals(allRows, 21, "unfiltered rows of " + d + ", pageRows=" + pageRows);
            QueryDataSet ds =
                reader.query(
                    QueryExpression.create(
                        one, new GlobalTimeExpression(TimeFilterApi.notBetween(7, 10))));
            int rows = 0;
            while (ds.hasNext()) {
              ds.next();
              rows++;
            }
            Assert.assertEquals(rows, 17, "NOT BETWEEN [7,10] rows of " + d + ", pageRows=" + pageRows);
            total += rows;
          }
          Assert.assertEquals(total, 51, "NOT BETWEEN [7,10] total, pageRows=" + pageRows);
        }
      }
    } finally {
      cfg.setMaxNumberOfPointsInPage(oldPage);
    }
  }
}
