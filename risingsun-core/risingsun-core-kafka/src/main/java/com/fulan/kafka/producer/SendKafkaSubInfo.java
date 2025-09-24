package com.fulan.kafka.producer;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.Serializable;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 21:09
 * @Description:
 * @Version: 1.0
 */
public class SendKafkaSubInfo implements Serializable {
    /**
     *
     */
    private static final long serialVersionUID = 8208517697670151266L;
    private String tableName;
    private String type;
    private String sysCode;
    private String rowkey;
    private boolean sendResult = true;
    private String partition;
    private String offset;
    /**
     * 需要投递到的目标TOPIC名称
     */
    private String tarTopic;
    /**
     * 投递分区KEY
     */
    private String partitionKey;
    /**
     * 投递的消息
     */
    private String json;

    private String jsonMd5;
    private String bakRowkey;
    private String exceptionInfo;
    /**
     * 线程名称
     */
    private String threadName;

    public SendKafkaSubInfo(String tableName, String rowkey, typeEnum type) {
        this.rowkey = rowkey;
        this.type = type.toString();
        this.tableName = tableName;
        this.sysCode = "";
    }

    public SendKafkaSubInfo(String tableName, String rowkey, typeEnum type, String tarTopic, String partitionKey, String json) {
        this.rowkey = rowkey;
        this.type = type.toString();
        this.tableName = tableName;
        this.sysCode = "";
        this.tarTopic = tarTopic;
        this.partitionKey = partitionKey;
        this.json = json;
        this.jsonMd5 = Md5Utils.md5(json);
    }

    public SendKafkaSubInfo() {

    }

    public enum typeEnum {
        SOURCE,
        MESSAGE,
        PHYSICAL
    }

    public String getExceptionKey() {
        return this.getRowkey() + "_" + this.getTableName() + "_" + this.getSysCode();
    }

    public String getTableName() {
        return tableName;
    }

    public void setTableName(String tableName) {
        this.tableName = tableName;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getSysCode() {
        return sysCode;
    }

    public void setSysCode(String sysCode) {
        this.sysCode = sysCode;
    }

    public String getRowkey() {
        return rowkey;
    }

    public void setRowkey(String rowkey) {
        this.rowkey = rowkey;
    }

    public boolean isSendResult() {
        return sendResult;
    }

    public void setSendResult(boolean sendResult) {
        this.sendResult = sendResult;
    }

    public String getPartition() {
        return partition;
    }

    public void setPartition(String partition) {
        this.partition = partition;
    }

    public String getOffset() {
        return offset;
    }

    public void setOffset(String offset) {
        this.offset = offset;
    }

    public String getTarTopic() {
        return tarTopic;
    }

    public void setTarTopic(String tarTopic) {
        this.tarTopic = tarTopic;
    }

    public String getPartitionKey() {
        return partitionKey;
    }

    public void setPartitionKey(String partitionKey) {
        this.partitionKey = partitionKey;
    }

    public String getJson() {
        return json;
    }

    public void setJson(String json) {
        this.json = json;
    }

    public String getJsonMd5() {
        return jsonMd5;
    }

    public void setJsonMd5(String jsonMd5) {
        this.jsonMd5 = jsonMd5;
    }

    public String getBakRowkey() {
        if (StringUtil.isEmpty(bakRowkey)) {
            StringBuffer sb = new StringBuffer("");
            sb.append(this.rowkey);
            sb.append("|");
            sb.append(this.tableName);
            sb.append("|");
            sb.append(this.tarTopic);
            sb.append("|");
            sb.append(this.getThreadName());
            this.bakRowkey = sb.toString();
        }
        return bakRowkey;
    }

    public void setBakRowkey(String bakRowkey) {
        this.bakRowkey = bakRowkey;
    }

    public String getThreadName() {
        return threadName;
    }

    public void setThreadName(String threadName) {
        this.threadName = threadName;
    }

    public String getExceptionInfo() {
        return exceptionInfo;
    }

    public void setExceptionInfo(Exception ex) {
        this.exceptionInfo = getExceptionAllinformation(ex);
    }

    private  String getExceptionAllinformation(Exception ex) {
        if(ex == null){
            return Constants.SPACE;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrintStream pout = new PrintStream(out);
        ex.printStackTrace(pout);
        String ret = new String(out.toByteArray());
        pout.close();
        try {
            out.close();
        } catch (Exception e) {
        }
        return ret;
    }
}