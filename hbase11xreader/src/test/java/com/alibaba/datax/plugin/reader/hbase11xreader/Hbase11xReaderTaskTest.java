package com.alibaba.datax.plugin.reader.hbase11xreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * startRead 的异常处理（issue #275）：读取失败要让任务失败，只有数据转换失败才算脏数据。
 */
class Hbase11xReaderTaskTest {

    private final Table table = mock(Table.class);
    private final CollectingRecordSender sender = new CollectingRecordSender();

    @Test
    @DisplayName("重建 scanner 后仍然超时：任务失败，不收集脏数据")
    void persistentScannerFailureFailsTheTask() throws Exception {
        IOException timeout = new IOException("scanner timeout");
        ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.next()).thenReturn(row("r1", Bytes.toBytes(1.5d))).thenThrow(timeout);
        ResultScanner reopened = mock(ResultScanner.class);
        when(reopened.next()).thenThrow(timeout);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner, reopened);

        DataXException e = assertThrows(DataXException.class, () -> startRead("normal", TestCollectors.noDirty()));

        assertEquals(Hbase11xReaderErrorCode.READ_ERROR, e.getErrorCode());
        assertSame(timeout, e.getCause());
        assertEquals(Collections.singletonList(Arrays.asList("r1", "1.5")), sender.getRows());
        verify(table, times(2)).getScanner(any(Scan.class));
    }

    @Test
    @DisplayName("multiVersionFixedColumn 模式同样让任务失败")
    void persistentScannerFailureFailsTheMultiVersionTask() throws Exception {
        ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.next()).thenThrow(new IOException("scanner timeout"));
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);

        DataXException e = assertThrows(DataXException.class,
                () -> startRead("multiVersionFixedColumn", TestCollectors.noDirty()));

        assertEquals(Hbase11xReaderErrorCode.READ_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("重建 scanner 后恢复：从断点继续，不重复也不产生脏数据")
    void reopenedScannerContinuesAfterTheLastRow() throws Exception {
        ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.next()).thenReturn(row("r1", Bytes.toBytes(1.5d))).thenThrow(new IOException("lease expired"));
        ResultScanner reopened = mock(ResultScanner.class);
        when(reopened.next()).thenReturn(row("r1", Bytes.toBytes(1.5d)), row("r2", Bytes.toBytes(2.5d)), null);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner, reopened);

        startRead("normal", TestCollectors.noDirty());

        assertEquals(Arrays.asList(Arrays.asList("r1", "1.5"), Arrays.asList("r2", "2.5")), sender.getRows());
    }

    @Test
    @DisplayName("重建 scanner 后已没有数据：正常结束")
    void reopenedScannerWithoutRowsEndsTheTask() throws Exception {
        ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.next()).thenReturn(row("r1", Bytes.toBytes(1.5d))).thenThrow(new IOException("lease expired"));
        when(table.getScanner(any(Scan.class))).thenReturn(scanner, mock(ResultScanner.class));

        startRead("normal", TestCollectors.noDirty());

        assertEquals(Collections.singletonList(Arrays.asList("r1", "1.5")), sender.getRows());
    }

    @Test
    @DisplayName("某一行转换失败：计入脏数据，继续读后面的行")
    void conversionFailureIsStillADirtyRecord() throws Exception {
        ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.next()).thenReturn(row("bad", new byte[]{1, 2, 3}), row("r2", Bytes.toBytes(2.5d)), null);
        when(table.getScanner(any(Scan.class))).thenReturn(scanner);
        TestCollectors.Counting collector = TestCollectors.counting();

        startRead("normal", collector);

        assertEquals(1, collector.getDirtyCount());
        assertEquals(Collections.singletonList(Arrays.asList("r2", "2.5")), sender.getRows());
    }

    private void startRead(String mode, TaskPluginCollector collector) {
        Hbase11xReader.Task task = new Hbase11xReader.Task();
        task.setPluginJobConf(Configuration.from("{\"mode\":\"" + mode + "\",\"maxVersion\":-1,\"column\":["
                + "{\"name\":\"rowkey\",\"type\":\"string\"},{\"name\":\"cf:q\",\"type\":\"double\"}]}"));
        task.setTaskPluginCollector(collector);
        try (MockedStatic<Hbase11xHelper> helper = mockStatic(Hbase11xHelper.class, CALLS_REAL_METHODS)) {
            helper.when(() -> Hbase11xHelper.getTable(any(Configuration.class))).thenReturn(table);
            task.init();
        }
        task.prepare();
        task.startRead(sender);
    }

    private static Result row(String rowkey, byte[] value) {
        KeyValue cell = new KeyValue(Bytes.toBytes(rowkey), Bytes.toBytes("cf"), Bytes.toBytes("q"), value);
        return Result.create(new Cell[]{cell});
    }
}
