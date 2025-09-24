package com.fulan.data.batch.entity.sms;


public class ExtendsInfoDTO   {
    private String key;
    private String value;

    public ExtendsInfoDTO(String key, String value) {
        this.key = key;
        this.value = value;
    }

    public ExtendsInfoDTO() {
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }
}
