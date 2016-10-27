package com.scb.edmhdpif.verifytypes.checker;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.hive.common.type.HiveBaseChar;
import org.apache.hadoop.hive.serde2.io.DateWritable;
import org.apache.hadoop.hive.serde2.lazy.ByteArrayRef;
import org.apache.hadoop.hive.serde2.lazy.LazyFactory;
import org.apache.hadoop.hive.serde2.lazy.LazyPrimitive;
import org.apache.hadoop.hive.serde2.lazy.objectinspector.primitive.AbstractPrimitiveLazyObjectInspector;
import org.apache.hadoop.hive.serde2.lazy.objectinspector.primitive.LazyPrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.hadoop.io.Text;

public class VerifySchemaColumn
{
  private String name;
  private String datatype;
  private String comment;
  private boolean notNull = false;
  private boolean drop = false;
  private Integer width = Integer.valueOf(0);
  private boolean Default = false;
  private String defaultValue = null;
  private Map<String, String> defaultColumnValue = new HashMap();
  private List<String> rules = new ArrayList();
  private final ByteArrayRef _byteRef = new ByteArrayRef();
  private final Pattern pattern = Pattern.compile("([^\\s]+)\\s+([^\\s]+)");
  private final String otherThanCloseParenthesis = " [^\\)] ";
  private final String paranthesisString = String.format(" \\( %s* \\) ", new Object[] { " [^\\)] " });
  private final String regex = String.format("(?x),(?=(%s*%s)*%s* $ ) ", new Object[] { " [^\\)] ", this.paranthesisString, " [^\\)] " });
  
  public VerifySchemaColumn(String columnLine)
  {
    if (columnLine == null) {
      throw new RuntimeException("Null column schema");
    }
    Matcher m = this.pattern.matcher(columnLine);
    if (!m.find()) {
      throw new RuntimeException("Invalid column schema: " + columnLine);
    }
    this.name = m.group(1);
    this.datatype = m.group(2);
    if (columnLine.contains("NOT NULL")) {
      this.notNull = true;
    }
    String[] words = columnLine.split("\\s+");
    for (int i = 0; i < words.length; i++) {
      if ("DROP".equals(words[i]))
      {
        this.drop = true;
      }
      else if ("WIDTH".equals(words[i]))
      {
        i++;
        this.width = Integer.valueOf(words[i]);
      }
      else if ("RULES".equals(words[i]))
      {
        i++;
        String[] ruleNames = words[i].split(this.regex);
        for (String ruleName : ruleNames) {
          this.rules.add(ruleName);
        }
      }
      else if ("DEFAULT".equals(words[i]))
      {
        i++;
        
        this.defaultValue = words[i];
        if (((this.defaultValue.startsWith("'")) && (this.defaultValue.endsWith("'"))) || ((this.defaultValue.startsWith("\"")) && (this.defaultValue.endsWith("\"")))) {
          this.defaultValue = this.defaultValue.substring(1, this.defaultValue.length() - 1);
        }
        this.defaultColumnValue.put(this.name, this.defaultValue);
        this.Default = true;
      }
    }
    if ((this.datatype.startsWith("DECIMAL")) && (!this.datatype.contains(","))) {
      this.datatype = this.datatype.replace(")", ",0)");
    }
  }
  
  public String getName()
  {
    return this.name;
  }
  
  public String getDatatype()
  {
    return this.datatype;
  }
  
  public boolean isNotNull()
  {
    return this.notNull;
  }
  
  public boolean hasDefault()
  {
    return this.Default;
  }
  
  public String getComment()
  {
    return this.comment;
  }
  
  public boolean isDrop()
  {
    return this.drop;
  }
  
  public Integer getWidth()
  {
    return this.width;
  }
  
  public String getDefaultValue(String col)
  {
    Set<String> keys = this.defaultColumnValue.keySet();
    Iterator<String> itr = keys.iterator();
    

    String value = null;
    while (itr.hasNext())
    {
      String key = (String)itr.next();
      if (key.equals(col)) {
        value = (String)this.defaultColumnValue.get(key);
      }
    }
    return value;
  }
  
  public void setDefaultValue(String name, String value)
  {
    this.defaultColumnValue.put(name, value);
    this.notNull = true;
  }
  
  public List<String> getRules()
  {
    return this.rules;
  }
  
  public String verify(String originalData, String string)
    throws RuntimeException
  {
    String ret_val = string;
    if ((string == null) || (string.isEmpty())) {
      if (isNotNull())
      {
        if (this.defaultColumnValue.get(this.name) != null)
        {
          string = (String)this.defaultColumnValue.get(this.name);
          ret_val = "WARNING: Replacing NULL value with DEFAULT value for " + this.name + " Data$: " + string;
        }
        else
        {
          ret_val = "ERROR: NULL value for NOT NULL column " + this.name + " Null? " + isNotNull() + " HasDefault? " + hasDefault();
        }
      }
      else {
        return "";
      }
    }
    String dataTypeValidation = isValOfType(originalData, string, this.datatype);
    if (dataTypeValidation == null) {
      return ret_val;
    }
    if (this.defaultColumnValue.get(this.name) != null)
    {
      string = (String)this.defaultColumnValue.get(this.name);
      return "WARNING: Replacing NULL value with DEFAULT value for " + this.name + dataTypeValidation + " Data$: " + string;
    }
    return "ERROR: " + dataTypeValidation;
  }
  
  private String isValOfType(String originalData, String val, String datatype)
  {
    Text t = new Text(val);
    this._byteRef.setData(t.getBytes());
    PrimitiveTypeInfo p;
    try
    {
      p = TypeInfoFactory.getPrimitiveTypeInfo(datatype.toLowerCase());
    }
    catch (RuntimeException e)
    {
      throw new RuntimeException("'" + datatype + "' not recognized" + ", only Hive Primitive types supported");
    }
    AbstractPrimitiveLazyObjectInspector<?> oi = LazyPrimitiveObjectInspectorFactory.getLazyObjectInspector(p);
    LazyPrimitive<?, ?> lp = LazyFactory.createLazyPrimitiveClass(oi);
    lp.init(this._byteRef, 0, t.getLength());
    
    String d = lp.toString();
    if ((d == null) || (!d.equals(val)))
    {
      if (((lp.getWritableObject() instanceof DateWritable)) && 
        (hive8102Check(val))) {
        return null;
      }
      try
      {
        if (datatype.contains("CHAR"))
        {
          int maxLength = Integer.parseInt(datatype.substring(5, datatype.length() - 1));
          if (val.length() > maxLength) {
            return "'" + originalData + "' for column '" + this.name + "' not of type " + datatype + ", type enforced='" + d + "'";
          }
          if (val.length() == maxLength)
          {
            if (val.compareTo(d) == 0) {
              return null;
            }
          }
          else
          {
            val = HiveBaseChar.getPaddedValue(val, maxLength);
            if (val.equals(d)) {
              return null;
            }
          }
        }
        if ((datatype.equalsIgnoreCase("bigint")) && 
          (new BigInteger(val).compareTo(new BigInteger(d)) == 0)) {
          return null;
        }
        if ((datatype.toLowerCase().contains("int")) && 
          (new Integer(val).compareTo(new Integer(d)) == 0)) {
          return null;
        }
        if ((datatype.equalsIgnoreCase("float")) && 
          (new Float(val).compareTo(new Float(d)) == 0)) {
          return null;
        }
        if ((datatype.equalsIgnoreCase("boolean")) && 
          (new Boolean(val).compareTo(new Boolean(d)) == 0)) {
          return null;
        }
        if ((datatype.equalsIgnoreCase("double")) && 
          (new Double(val).compareTo(new Double(d)) == 0)) {
          return null;
        }
        if ((datatype.toLowerCase().contains("decimal")) && 
          (new BigDecimal(val).compareTo(new BigDecimal(d)) == 0)) {
          return null;
        }
      }
      catch (Exception ex)
      {
        ex.printStackTrace();
        return "'" + originalData + "' for column '" + this.name + "' not of type " + datatype + ", type enforced='" + d + "'";
      }
      return "'" + originalData + "' for column '" + this.name + "' not of type " + datatype + ", type enforced='" + d + "'";
    }
    return null;
  }
  
  private boolean hive8102Check(String d)
  {
    long MILLIS_PER_DAY = TimeUnit.DAYS.toMillis(1L);
    SimpleDateFormat formatter = new SimpleDateFormat("yyyy-MM-dd");
    TimeZone LOCAL_TIMEZONE = Calendar.getInstance().getTimeZone();
    
    java.sql.Date sqlDate = new java.sql.Date(0L);
    try
    {
      sqlDate.setTime(formatter.parse(d).getTime());
    }
    catch (ParseException e)
    {
      return false;
    }
    long millisLocal = sqlDate.getTime();
    long millisUtc = millisLocal + LOCAL_TIMEZONE.getOffset(millisLocal);
    int j;
    int j;
    if (millisUtc >= 0L) {
      j = (int)(millisUtc / MILLIS_PER_DAY);
    } else {
      j = (int)((millisUtc - 86399999L) / MILLIS_PER_DAY);
    }
    long millisUtcBack = j * MILLIS_PER_DAY;
    long tmpTime = millisUtcBack - LOCAL_TIMEZONE.getOffset(millisUtcBack);
    long milis = millisUtcBack - LOCAL_TIMEZONE.getOffset(tmpTime);
    
    sqlDate.setTime(milis);
    
    return d.equals(formatter.format(sqlDate));
  }
}
