package com.fulan.data.batch.entity.sms;


public class SmsResponseHeadDTO {
    /**
     * 流水号
     */
    private String seqNo;
    /**
     *消费方流
     * 水号
     */
    private String consumerSeqNo;
    /**
     *提供方流
     * 水号
     */
    private String providerSeqNo;
    /**
     * 响应状态
     *0 - 成功, 1 - ESB失败(不允许应用返回）, 2 - 应用处理失败
     */
    private String status;
    /**
     *  ESB响应
     * 代码
     */
    private String esbCode;
    /**
     *ESB响应
     * 信息
     */
    private String esbMessage;
    /**
     *应用响应
     * 代码
     */
    private String appCode;
    /**
     *应用响应
     * 信息
     */
    private String appMessage;

    public String getSeqNo() {
        return seqNo;
    }

    public void setSeqNo(String seqNo) {
        this.seqNo = seqNo;
    }

    public String getConsumerSeqNo() {
        return consumerSeqNo;
    }

    public void setConsumerSeqNo(String consumerSeqNo) {
        this.consumerSeqNo = consumerSeqNo;
    }

    public String getProviderSeqNo() {
        return providerSeqNo;
    }

    public void setProviderSeqNo(String providerSeqNo) {
        this.providerSeqNo = providerSeqNo;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getEsbCode() {
        return esbCode;
    }

    public void setEsbCode(String esbCode) {
        this.esbCode = esbCode;
    }

    public String getEsbMessage() {
        return esbMessage;
    }

    public void setEsbMessage(String esbMessage) {
        this.esbMessage = esbMessage;
    }

    public String getAppCode() {
        return appCode;
    }

    public void setAppCode(String appCode) {
        this.appCode = appCode;
    }

    public String getAppMessage() {
        return appMessage;
    }

    public void setAppMessage(String appMessage) {
        this.appMessage = appMessage;
    }
}
