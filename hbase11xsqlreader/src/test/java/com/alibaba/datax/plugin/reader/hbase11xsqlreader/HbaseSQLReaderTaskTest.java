package com.alibaba.datax.plugin.reader.hbase11xsqlreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.phoenix.mapreduce.PhoenixRecordReader;
import org.apache.phoenix.mapreduce.PhoenixRecordWritable;
import org.apache.phoenix.schema.PColumn;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.schema.types.PVarchar;
import org.apache.phoenix.util.ServerUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.sql.SQLException;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * startRead 的异常处理（issue #275）：读取失败要让任务失败，只有数据转换失败才算脏数据。
 */
class HbaseSQLReaderTaskTest {

    private final PhoenixRecordReader phoenixReader = mock(PhoenixRecordReader.class);
    private final CollectingRecordSender sender = new CollectingRecordSender();

    @Test
    @DisplayName("nextKeyValue 失败：任务失败，不收集脏数据")
    void scannerFailureFailsTheTask() throws Exception {
        // PhoenixRecordReader 会把 SQLException 包成 RuntimeException
        RuntimeException timeout = new RuntimeException(new SQLException("scanner timeout"));
        when(phoenixReader.nextKeyValue()).thenReturn(true).thenThrow(timeout);
        PhoenixRecordWritable r1 = row("v1");
        when(phoenixReader.getCurrentValue()).thenReturn(r1);

        DataXException e = assertThrows(DataXException.class, () -> startRead(TestCollectors.noDirty()));

        assertEquals(HbaseSQLReaderErrorCode.PHOENIX_RECORD_READ_ERROR, e.getErrorCode());
        assertSame(timeout, e.getCause());
        assertEquals(Collections.singletonList(Collections.singletonList("v1")), sender.getRows());
    }

    @Test
    @DisplayName("服务端返回 ILLEGAL_DATA：没有读到数据，任务失败")
    void illegalDataFromTheServerFailsTheTask() throws Exception {
        SQLException serverError = ServerUtil.parseServerException(
                new DoNotRetryIOException("ERROR 201 (22000): Illegal data."));
        when(phoenixReader.nextKeyValue()).thenThrow(new RuntimeException(serverError));

        DataXException e = assertThrows(DataXException.class, () -> startRead(TestCollectors.noDirty()));

        assertEquals(HbaseSQLReaderErrorCode.PHOENIX_RECORD_READ_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("某一行解码失败：计入脏数据，继续读后面的行")
    void undecodableRowIsStillADirtyRecord() throws Exception {
        RuntimeException illegalData = assertThrows(RuntimeException.class,
                () -> PLong.INSTANCE.toObject(new byte[]{1, 2, 3}));
        when(phoenixReader.nextKeyValue()).thenThrow(illegalData).thenReturn(true, false);
        PhoenixRecordWritable r2 = row("v2");
        when(phoenixReader.getCurrentValue()).thenReturn(r2);
        TestCollectors.Counting collector = TestCollectors.counting();

        startRead(collector);

        assertEquals(1, collector.getDirtyCount());
        assertEquals(Collections.singletonList(Collections.singletonList("v2")), sender.getRows());
    }

    @Test
    @DisplayName("某一行转换失败：计入脏数据，继续读后面的行")
    void conversionFailureIsStillADirtyRecord() throws Exception {
        when(phoenixReader.nextKeyValue()).thenReturn(true, true, false);
        PhoenixRecordWritable bad = row(1);
        PhoenixRecordWritable r2 = row("v2");
        when(phoenixReader.getCurrentValue()).thenReturn(bad, r2);
        TestCollectors.Counting collector = TestCollectors.counting();

        startRead(collector);

        assertEquals(1, collector.getDirtyCount());
        assertEquals(Collections.singletonList(Collections.singletonList("v2")), sender.getRows());
    }

    /** init() 会连接 Phoenix，这里直接注入 reader 和列信息。 */
    private void startRead(TaskPluginCollector collector) throws Exception {
        HbaseSQLReaderTask readerTask = new HbaseSQLReaderTask(Configuration.from(
                "{\"hbaseConfig\":{\"hbase.zookeeper.quorum\":\"localhost\",\"zookeeper.znode.parent\":\"/hbase\"},"
                        + "\"table\":\"T\",\"column\":[\"C\"]}"));
        PColumn column = mock(PColumn.class);
        when(column.getDataType()).thenReturn(PVarchar.INSTANCE);
        setField(readerTask, "pColumns", Collections.singletonMap("C", column));
        setField(readerTask, "phoenixRecordReader", phoenixReader);

        HbaseSQLReader.Task task = new HbaseSQLReader.Task();
        setField(task, "hbase11SQLReaderTask", readerTask);
        task.setTaskPluginCollector(collector);
        task.startRead(sender);
    }

    private static PhoenixRecordWritable row(Object value) {
        PhoenixRecordWritable row = mock(PhoenixRecordWritable.class);
        when(row.getResultMap()).thenReturn(Collections.singletonMap("C", value));
        return row;
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
