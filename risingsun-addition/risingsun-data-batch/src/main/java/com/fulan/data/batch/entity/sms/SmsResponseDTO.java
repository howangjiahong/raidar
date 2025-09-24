package com.fulan.data.batch.entity.sms;


public class SmsResponseDTO {
    private SmsResponseHeadDTO responseHead;
    private SmsResponseBodyDTO responseBody;

    public SmsResponseHeadDTO getResponseHead() {
        return responseHead;
    }

    public void setResponseHead(SmsResponseHeadDTO responseHead) {
        this.responseHead = responseHead;
    }

    public SmsResponseBodyDTO getResponseBody() {
        return responseBody;
    }

    public void setResponseBody(SmsResponseBodyDTO responseBody) {
        this.responseBody = responseBody;
    }
}
