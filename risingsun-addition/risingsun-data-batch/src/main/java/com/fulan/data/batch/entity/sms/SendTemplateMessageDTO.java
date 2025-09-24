package com.fulan.data.batch.entity.sms;


public class SendTemplateMessageDTO {
    private MessageRequestHeadDTO requestHead;
    private MessageRequestBodyDTO requestBody;

    public MessageRequestHeadDTO getRequestHead() {
        return requestHead;
    }

    public void setRequestHead(MessageRequestHeadDTO requestHead) {
        this.requestHead = requestHead;
    }

    public MessageRequestBodyDTO getRequestBody() {
        return requestBody;
    }

    public void setRequestBody(MessageRequestBodyDTO requestBody) {
        this.requestBody = requestBody;
    }
}
