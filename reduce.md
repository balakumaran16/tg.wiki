package com.scb.edmhdpif.sri;

import com.scb.edmhdpif.lib.EdmHdpIfColumnType;
import com.scb.edmhdpif.lib.EdmHdpIfCommon;
import com.scb.edmhdpif.lib.EdmHdpIfConstants;
import com.scb.edmhdpif.lib.EdmHdpIfORCHelpers;
import com.scb.edmhdpif.lib.RowCountsEntry;
import com.scb.edmhdpif.verifytypes.checker.VerifySchema;
import com.scb.edmhdpif.verifytypes.checker.VerifySchemaColumn;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.channels.ClosedChannelException;
import java.sql.Timestamp;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.type.HiveChar;
import org.apache.hadoop.hive.common.type.HiveVarchar;
import org.apache.hadoop.hive.ql.io.orc.OrcSerde;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoUtils;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.Reducer.Context;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.log4j.Logger;

public class SRIReducer
  extends Reducer<Text, Text, NullWritable, Writable>
{
  private static final String B_VALUES_TABLE = "B records";
  private static final String NON_OPEN_RECORDS_TABLE = "Non open records";
  private static final int _FIXED_CDC_COL_COUNT = 4;
  private String NON_OPEN_PATH_START;
  private String NON_OPEN_PATH_END;
  private String OPEN_PATH_START;
  private String OPEN_PATH_END;
  private String OPEN_DATABASE;
  private String NONOPEN_DATABASE;
  private String COL_SEPARATOR = EdmHdpIfConstants.COL_SEPARATOR;
  private String DATA_SEPARATOR = EdmHdpIfConstants.DATA_SEPARATOR;
  private Boolean CDC = null;
  private MultipleOutputs<NullWritable, Writable> mout;
  private Configuration conf = null;
  private final Map<RowCountsEntry, Long> rowCountPathsMap = new HashMap();
  private String tcStartDate = "";
  private String tcStartTime = "";
  private String rowCountPath = null;
  private static final Logger logger = Logger.getLogger(SRIReducer.class);
  private String lastTableProcessed = null;
  private String nonOpenPath = null;
  private String openPath = null;
  private String duplicatesPath = null;
  private Boolean writeNonOpen = Boolean.valueOf(true);
  private final OrcSerde orcSerde = new OrcSerde();
  private final String duplicatesStruct = "struct<rowid:string,duplicate_rowid:string,stepname:string,tablename:string>";
  private final ObjectInspector duplicatesOip = TypeInfoUtils.getStandardJavaObjectInspectorFromTypeInfo(TypeInfoUtils.getTypeInfoFromTypeString("struct<rowid:string,duplicate_rowid:string,stepname:string,tablename:string>"));
  private boolean ORCFormat = false;
  private Map<String, ObjectInspector> oipMap = new HashMap();
  private Map<String, VerifySchema> schemaMap = new HashMap();
  private static final SimpleDateFormat hiveDateFormat = new SimpleDateFormat("yyyy-MM-dd");
  
  protected void setup(Reducer<Text, Text, NullWritable, Writable>.Context context)
    throws IOException, InterruptedException
  {
    logger.info("Setup initiated");
    
    this.tcStartTime = EdmHdpIfCommon.getUnixTime();
    
    this.conf = context.getConfiguration();
    this.COL_SEPARATOR = EdmHdpIfCommon.unicodeReplacement(this.conf.get("edmhdpif.delimiter.framework", this.COL_SEPARATOR));
    
    this.DATA_SEPARATOR = EdmHdpIfCommon.unicodeReplacement(this.conf.get("edmhdpif.delimiter.data", this.DATA_SEPARATOR));
    
    this.CDC = Boolean.valueOf(Boolean.parseBoolean(this.conf.get("edmhdpif.cdccolumns")));
    this.conf.set("edmhdpif.delimiter.framework", this.COL_SEPARATOR);
    this.conf.set("edmhdpif.delimiter.data", this.DATA_SEPARATOR);
    this.conf.setBoolean("edmhdpif.cdccolumns.boolean", this.CDC.booleanValue());
    this.OPEN_DATABASE = this.conf.get("edmhdpif.open.database");
    this.NONOPEN_DATABASE = this.conf.get("edmhdpif.nonopen.database");
    if (this.NONOPEN_DATABASE == null)
    {
      this.writeNonOpen = Boolean.valueOf(false);
    }
    else
    {
      this.NON_OPEN_PATH_START = (this.conf.get("edmhdpif.hive.warehouse") + "/" + this.conf.get("edmhdpif.nonopen.database") + "/");
      
      this.NON_OPEN_PATH_END = ("/" + EdmHdpIfCommon.getPartition(this.conf.get("edmhdpif.nonopen.partition")) + "/");
      
      logger.info("Non open path: " + this.NON_OPEN_PATH_START + "<tablename>" + this.NON_OPEN_PATH_END);
    }
    this.OPEN_PATH_START = (this.conf.get("edmhdpif.hive.warehouse") + "/" + this.conf.get("edmhdpif.open.database") + "/");
    
    this.OPEN_PATH_END = ("/" + EdmHdpIfCommon.getPartition(this.conf.get("edmhdpif.open.partition")) + "/");
    logger.info("Open path: " + this.OPEN_PATH_START + "<tablename>" + this.OPEN_PATH_END);
    
    this.duplicatesPath = (this.conf.get("edmhdpif.hive.warehouse") + "/" + this.conf.get("edmhdpif.duplicatedrows.database") + "/" + this.conf.get("edmhdpif.duplicatedrows.table") + "/" + EdmHdpIfCommon.getPartition(this.conf.get("edmhdpif.duplicatedrows.partition")) + "/" + context.getJobName());
    




    this.ORCFormat = this.conf.get("edmhdpif.hive.outputformat", "sequencefile").equalsIgnoreCase("orc");
    this.tcStartDate = this.conf.get("edmhdpif.sri.nextworkingdate");
    
    logger.info("ORC or not : " + this.ORCFormat);
    logger.info("tcStartDate init : " + this.tcStartDate);
    if (this.tcStartDate == null) {
      if (this.ORCFormat) {
        this.tcStartDate = EdmHdpIfCommon.getPartitionDateForORC(this.conf.get("edmhdpif.open.partition"));
      } else {
        this.tcStartDate = EdmHdpIfCommon.getPartitionDateForSeqFiles(this.conf.get("edmhdpif.open.partition"));
      }
    }
    logger.info("tcStartDate final : " + this.tcStartDate);
    
    this.rowCountPath = (this.conf.get("edmhdpif.hive.warehouse", "") + "/" + this.conf.get("edmhdpif.rowcounts.database", "") + "/" + this.conf.get("edmhdpif.rowcounts.table", "") + "/" + EdmHdpIfCommon.getPartition(this.conf.get("edmhdpif.rowcounts.partition", "")));
    



    logger.info(getClass() + " setup finished");
  }
  
  protected void reduce(Text key, Iterable<Text> values, Reducer<Text, Text, NullWritable, Writable>.Context context)
    throws IOException, InterruptedException
  {
    if (EdmHdpIfConstants.B_VALUES_TEXT.equals(key))
    {
      Map<String, Integer> tables = new HashMap();
      Integer count = Integer.valueOf(0);
      for (Text val : values)
      {
        count = (Integer)tables.get(val.toString());
        if (count == null) {
          count = Integer.valueOf(0);
        }
        Integer localInteger1 = count;Integer localInteger2 = count = Integer.valueOf(count.intValue() + 1);
        tables.put(val.toString(), count);
      }
      for (Map.Entry<String, Integer> entry : tables.entrySet())
      {
        logger.info("B records for table " + (String)entry.getKey() + " : " + entry.getValue());
        writeRowCount(this.OPEN_DATABASE, "B records", ((Integer)entry.getValue()).intValue(), (String)entry.getKey());
      }
      return;
    }
    if (key.toString().startsWith("#"))
    {
      List<EdmHdpIfColumnType> valuesSet = new ArrayList();
      for (Text t : values) {
        valuesSet.add(new EdmHdpIfColumnType(t.toString(), true, this.conf));
      }
      String tableName = ((EdmHdpIfColumnType)valuesSet.get(0)).getTableName();
      
      Collections.sort(valuesSet);
      if (this.conf.getBoolean("edmhdpif.table." + tableName + ".fulldump", false)) {
        processSRIFullDump(key, valuesSet, context);
      } else {
        processSRIIncremental(key, valuesSet, context);
      }
    }
    else
    {
      writeSRI(key, values, context);
    }
  }
  
  private void processSRIFullDump(Text key, List<EdmHdpIfColumnType> valuesSet, Reducer<Text, Text, NullWritable, Writable>.Context context)
    throws IOException, InterruptedException
  {
    if (valuesSet.size() == 1)
    {
      EdmHdpIfColumnType val = (EdmHdpIfColumnType)valuesSet.get(0);
      if ((val.getStartDate() != null) && (!val.getStartDate().isEmpty())) {
        val.setOperationTypeDelete();
      }
    }
    else if (!this.conf.getBoolean("edmhdpif.fulldump.logduplicates", false))
    {
      List<EdmHdpIfColumnType> valuesSet2 = new ArrayList();
      EdmHdpIfColumnType currentValue = null;
      for (EdmHdpIfColumnType value : valuesSet) {
        if (!value.dataEquals(currentValue))
        {
          currentValue = value;
          valuesSet2.add(currentValue);
        }
      }
      valuesSet = valuesSet2;
    }
    processSRI(key, valuesSet, context);
  }
  
  private void processSRIIncremental(Text key, List<EdmHdpIfColumnType> values, Reducer<Text, Text, NullWritable, Writable>.Context context)
    throws IOException, InterruptedException
  {
    processSRI(key, values, context);
  }
  
  private void processSRI(Text key, Iterable<EdmHdpIfColumnType> valuesSet, Reducer<Text, Text, NullWritable, Writable>.Context context)
    throws IOException, InterruptedException
  {
    Iterator<EdmHdpIfColumnType> it = valuesSet.iterator();
    EdmHdpIfColumnType currentRow = (EdmHdpIfColumnType)it.next();
    String tableName = currentRow.getTableName();
    if (!tableName.equals(this.lastTableProcessed))
    {
      if (this.mout != null) {
        try
        {
          this.mout.close();
        }
        catch (ClosedChannelException e) {}
      }
      this.mout = new MultipleOutputs(context);
      this.lastTableProcessed = tableName;
      if (this.writeNonOpen.booleanValue()) {
        this.nonOpenPath = (this.NON_OPEN_PATH_START + tableName + this.NON_OPEN_PATH_END + tableName);
      }
      this.openPath = (this.OPEN_PATH_START + tableName + this.OPEN_PATH_END + tableName);
    }
    if (currentRow.getStartDate().isEmpty())
    {
      currentRow.setStartDate(this.tcStartDate);
      currentRow.setStartTime(this.tcStartTime);
    }
    int nonOpenCount = 0;
    while (it.hasNext())
    {
      EdmHdpIfColumnType nextRow = (EdmHdpIfColumnType)it.next();
      if (nextRow.getStartDate().isEmpty())
      {
        nextRow.setStartDate(this.tcStartDate);
        nextRow.setStartTime(this.tcStartTime);
      }
      if ((currentRow.dataEquals(nextRow)) && (!currentRow.isOperationTypeDelete()) && (!nextRow.isOperationTypeDelete()))
      {
        if (this.ORCFormat)
        {
          List<Object> values = new ArrayList();
          values.add(currentRow.getRowId());
          values.add(nextRow.getRowId());
          values.add(context.getJobName());
          values.add(currentRow.getTableName());
          this.mout.write("duplicates", NullWritable.get(), this.orcSerde.serialize(values, this.duplicatesOip), this.duplicatesPath + "-" + currentRow.getTableName());
        }
        else
        {
          StringBuilder duplicatedRowEntry = new StringBuilder(currentRow.getRowId()).append(this.COL_SEPARATOR).append(nextRow.getRowId()).append(this.COL_SEPARATOR).append(context.getJobName()).append(this.COL_SEPARATOR).append(currentRow.getTableName());
          
          this.mout.write("duplicates", NullWritable.get(), new Text(duplicatedRowEntry.toString()), this.duplicatesPath + "-" + currentRow.getTableName());
        }
        writeRowCount(this.conf.get("edmhdpif.duplicatedrows.database"), this.conf.get("edmhdpif.duplicatedrows.table"), 1L, tableName);
      }
      else
      {
        currentRow.setEndDate(nextRow.getStartDate());
        currentRow.setEndTime(nextRow.getStartTime());
        if (currentRow.isOperationTypeDelete()) {
          currentRow.setDeleteFlag("1");
        }
        if (this.writeNonOpen.booleanValue())
        {
          StringBuilder currentRowData = new StringBuilder();
          currentRowData.append(currentRow.getRow(this.DATA_SEPARATOR, this.DATA_SEPARATOR, true));
          if (this.ORCFormat) {
            this.mout.write("data", NullWritable.get(), this.orcSerde.serialize(getORCColumns(currentRowData.toString(), tableName), getDataOip(this.conf, tableName)), this.nonOpenPath);
          } else {
            this.mout.write("data", NullWritable.get(), new Text(currentRowData.toString()), this.nonOpenPath);
          }
        }
        nonOpenCount++;
        currentRow = nextRow;
      }
    }
    if (currentRow.isOperationTypeDelete())
    {
      currentRow.setDeleteFlag("1");
      currentRow.setEndDate(this.tcStartDate);
      currentRow.setEndTime(this.tcStartTime);
      if (this.writeNonOpen.booleanValue())
      {
        StringBuilder rowData = new StringBuilder();
        rowData.append(currentRow.getRow(this.DATA_SEPARATOR, this.DATA_SEPARATOR, true));
        if (this.ORCFormat) {
          this.mout.write("data", NullWritable.get(), this.orcSerde.serialize(getORCColumns(rowData.toString(), tableName), getDataOip(this.conf, tableName)), this.nonOpenPath);
        } else {
          this.mout.write("data", NullWritable.get(), new Text(rowData.toString()), this.nonOpenPath);
        }
      }
      nonOpenCount++;
    }
    else
    {
      StringBuilder rowData = new StringBuilder();
      rowData.append(currentRow.getRow(this.DATA_SEPARATOR, this.DATA_SEPARATOR, true));
      if (this.ORCFormat) {
        this.mout.write("data", NullWritable.get(), this.orcSerde.serialize(getORCColumns(rowData.toString(), tableName), getDataOip(this.conf, tableName)), this.openPath);
      } else {
        this.mout.write("data", NullWritable.get(), new Text(rowData.toString()), this.openPath);
      }
      writeRowCount(this.OPEN_DATABASE, tableName, 1L, tableName);
    }
    if (nonOpenCount > 0) {
      if (this.writeNonOpen.booleanValue()) {
        writeRowCount(this.NONOPEN_DATABASE, tableName, nonOpenCount, tableName);
      } else {
        writeRowCount(this.OPEN_DATABASE, "Non open records", nonOpenCount, tableName);
      }
    }
  }
  
  private void writeSRI(Text key, Iterable<Text> values, Reducer<Text, Text, NullWritable, Writable>.Context context)
    throws IOException, InterruptedException
  {
    if (this.mout != null) {
      try
      {
        this.mout.close();
      }
      catch (ClosedChannelException e) {}
    }
    this.mout = new MultipleOutputs(context);
    
    String[] outpaths = key.toString().split("/");
    if (outpaths.length < 6) {
      throw new RuntimeException("Incorrect write path: " + key.toString());
    }
    String database = outpaths[(outpaths.length - 4)];
    String outputTable = outpaths[(outpaths.length - 3)];
    
    Path writePath = new Path(key.toString());
    
    long writeCount = 0L;
    for (Text t : values)
    {
      EdmHdpIfColumnType sri = new EdmHdpIfColumnType(t.toString(), this.DATA_SEPARATOR, this.DATA_SEPARATOR, true, this.conf);
      sri.setStartDate(this.tcStartDate);
      sri.setStartTime(this.tcStartTime);
      writeCount += 1L;
      String text = sri.getRow(this.DATA_SEPARATOR, this.DATA_SEPARATOR, true);
      if (this.ORCFormat) {
        this.mout.write("data", NullWritable.get(), this.orcSerde.serialize(getORCColumns(text.toString(), outputTable), getDataOip(this.conf, outputTable)), writePath.toString());
      } else {
        this.mout.write("data", NullWritable.get(), new Text(sri.getRow(this.DATA_SEPARATOR, this.DATA_SEPARATOR, true)), writePath.toString());
      }
    }
    writeRowCount(database, outputTable, writeCount, outputTable);
  }
  
  protected void cleanup(Reducer<Text, Text, NullWritable, Writable>.Context context)
    throws IOException, InterruptedException
  {
    logger.info("Cleanup initiated");
    try
    {
      if (this.mout != null) {
        this.mout.close();
      }
    }
    catch (ClosedChannelException e) {}
    this.mout = new MultipleOutputs(context);
    String fileName = this.rowCountPath + "/sri-" + UUID.randomUUID();
    for (Map.Entry<RowCountsEntry, Long> entry : this.rowCountPathsMap.entrySet()) {
      ((RowCountsEntry)entry.getKey()).writeOutput((Long)entry.getValue(), this.mout, this.ORCFormat, fileName, this.COL_SEPARATOR, context.getJobName(), context.getTaskAttemptID().toString());
    }
    try
    {
      this.mout.close();
    }
    catch (ClosedChannelException e) {}
    logger.info(getClass() + " cleanup finished");
  }
  
  private void writeRowCount(String database, String outputTable, long writeCount, String tableName)
    throws IOException, InterruptedException
  {
    RowCountsEntry rc = new RowCountsEntry(database, outputTable, tableName);
    if (this.rowCountPathsMap.containsKey(rc)) {
      this.rowCountPathsMap.put(rc, Long.valueOf(((Long)this.rowCountPathsMap.get(rc)).longValue() + writeCount));
    } else {
      this.rowCountPathsMap.put(rc, Long.valueOf(writeCount));
    }
  }
  
  private ObjectInspector getDataOip(Configuration conf, String tableName)
  {
    if (this.oipMap.containsKey(tableName)) {
      return (ObjectInspector)this.oipMap.get(tableName);
    }
    TypeInfo dataTypeInfo = EdmHdpIfORCHelpers.getTypeInfoFromSchema(conf, getSchema(tableName));
    ObjectInspector dataOip = TypeInfoUtils.getStandardJavaObjectInspectorFromTypeInfo(dataTypeInfo);
    
    logger.info("Created Data OIP for table " + tableName);
    this.oipMap.put(tableName, dataOip);
    
    return dataOip;
  }
  
  private VerifySchema getSchema(String tableName)
  {
    if (this.schemaMap.containsKey(tableName)) {
      return (VerifySchema)this.schemaMap.get(tableName);
    }
    String colSchema = this.conf.get("edmhdpif.table." + tableName + ".col_schema");
    
    VerifySchema schema = new VerifySchema(colSchema, false);
    this.schemaMap.put(tableName, schema);
    return schema;
  }
  
  private List<Object> getORCColumns(String rowData, String tableName)
  {
    VerifySchema schema = getSchema(tableName);
    
    String[] cols = rowData.toString().split(this.DATA_SEPARATOR, -1);
    List<Object> objList = new ArrayList();
    int startCol = 1;
    if (this.conf.getBoolean("edmhdpif.cdccolumns.boolean", false)) {
      startCol += 4;
    }
    int lastCol = startCol + schema.getSchemaColumns().size();
    
    ArrayList<String> timeColDataTypes = new ArrayList();
    timeColDataTypes.add("date");
    timeColDataTypes.add("timestamp");
    timeColDataTypes.add("date");
    timeColDataTypes.add("timestamp");
    timeColDataTypes.add("boolean");
    int timeColIndex = 0;
    for (int i = 0; i < startCol; i++) {
      objList.add(new HiveChar(cols[i], cols[i].length()));
    }
    for (int i = startCol; i < lastCol; i++)
    {
      String datatype = ((VerifySchemaColumn)schema.getSchemaColumns().get(i - startCol)).getDatatype().trim().toLowerCase();
      Object obj = getJavaObjectFromDatatype(cols[i], datatype);
      
      objList.add(obj);
    }
    for (int i = lastCol; i < cols.length; i++) {
      objList.add(getJavaObjectFromDatatype(cols[i], (String)timeColDataTypes.get(timeColIndex++)));
    }
    return objList;
  }
  
  private Object getJavaObjectFromDatatype(String value, String datatype)
  {
    PrimitiveTypeInfo pinfo;
    try
    {
      pinfo = TypeInfoFactory.getPrimitiveTypeInfo(datatype.toLowerCase());
    }
    catch (RuntimeException e)
    {
      throw new RuntimeException("'" + datatype + "' not recognized" + ", only Hive Primitive types supported");
    }
    switch (1.$SwitchMap$org$apache$hadoop$hive$serde2$objectinspector$PrimitiveObjectInspector$PrimitiveCategory[pinfo.getPrimitiveCategory().ordinal()])
    {
    case 1: 
      if (("True".equalsIgnoreCase(value)) || ("1".equals(value))) {
        return Boolean.TRUE;
      }
      return Boolean.FALSE;
    case 2: 
      return Byte.valueOf(value);
    case 3: 
      return Short.valueOf(value);
    case 4: 
      return Integer.valueOf(value);
    case 5: 
      return Long.valueOf(value);
    case 6: 
      return Float.valueOf(value);
    case 7: 
    case 8: 
      return Double.valueOf(value);
    case 9: 
      return String.valueOf(value);
    case 10: 
      try
      {
        if ((value == null) || (value.equalsIgnoreCase("null")) || (value.isEmpty()) || (value.equals("-1")) || (value.equals("0"))) {
          return new java.sql.Date(hiveDateFormat.parse("9999-01-01").getTime());
        }
        return new java.sql.Date(hiveDateFormat.parse(value).getTime());
      }
      catch (ParseException pe)
      {
        System.out.println("Parse Exception occured while creating Date object for ORC serialization. Details: ");
        
        pe.printStackTrace();
        return null;
      }
    case 11: 
      if ((value == null) || (value.equalsIgnoreCase("null")) || (value.isEmpty()) || (value.equals("-1")) || (value.equals("0"))) {
        return Timestamp.valueOf("9999-01-01 00:00:00");
      }
      return Timestamp.valueOf(value);
    case 12: 
      return new HiveVarchar(value, value.length());
    case 13: 
      return new HiveChar(value, value.length());
    }
    throw new IllegalArgumentException("ORC doesn't handle primitive category " + pinfo.getPrimitiveCategory());
  }
}
