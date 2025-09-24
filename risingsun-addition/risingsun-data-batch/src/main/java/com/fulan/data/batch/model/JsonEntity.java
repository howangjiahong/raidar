package com.fulan.data.batch.model;

/**
 * @CLASSNAME JsonEntity
 * @DESCRIPTION 存放json数据
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/11/17 14:00
 * @VSERSION 1.0
 **/
public class JsonEntity {
    private String key;
    private String json;

    public JsonEntity() {
    }

    public JsonEntity(String key, String json) {
        this.key = key;
        this.json = json;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public String getJson() {
        return json;
    }

    public void setJson(String json) {
        this.json = json;
    }
}
