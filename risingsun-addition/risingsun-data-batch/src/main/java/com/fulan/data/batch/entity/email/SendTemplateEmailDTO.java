package com.fulan.data.batch.entity.email;


public class SendTemplateEmailDTO {
    private EmailRequestHeadDTO requestHead;
    private EmailRequestBodyDTO requestBody;

    public EmailRequestHeadDTO getRequestHead() {
        return requestHead;
    }

    public void setRequestHead(EmailRequestHeadDTO requestHead) {
        this.requestHead = requestHead;
    }

    public EmailRequestBodyDTO getRequestBody() {
        return requestBody;
    }

    public void setRequestBody(EmailRequestBodyDTO requestBody) {
        this.requestBody = requestBody;
    }
}
