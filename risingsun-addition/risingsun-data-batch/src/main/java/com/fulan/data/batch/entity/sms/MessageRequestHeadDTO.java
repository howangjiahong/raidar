package com.fulan.data.batch.entity.sms;


public class MessageRequestHeadDTO {
    /**
     *
     */
    private String seqNo;
    /**
     *
     */
    private String consumerSeqNo;
    /**
     * 服务消费方id
     */
    private String consumerID = "claimmon";
    /**
     *
     */
    private String providerID;
    /**
     *
     */
    private String classCode;
    /**
     *
     */
    private String riskCode;
    /**
     *
     */
    private String regionCode;
    /**
     *
     */
    private String version;
}
