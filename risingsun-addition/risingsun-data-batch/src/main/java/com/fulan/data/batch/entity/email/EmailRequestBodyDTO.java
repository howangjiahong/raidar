package com.fulan.data.batch.entity.email;

import com.fulan.data.batch.entity.sms.ExtendsInfoDTO;

import java.util.List;

public class EmailRequestBodyDTO {
    /**
     * 通道：sms（短信）email（邮件）
     */
    private String channel = "email";
    /**
     * 子通道
     * 以下选一，95、106
     * 95 : 95590号码，签约客户的正式通知
     * 106 : 106号码，营销类、验证码类
     */
    private String subChannel = "106";
    /**
     * 消息类型
     * 需要与短信接入申请表的信息一致
     * 10001验证码
     * 20001通知类
     * 30001运营类
     * email（邮件）
     */
    private String messageType = "email";
    /**
     * 计费机构编码
     */
    private String comcode = "31030073";
    /**
     * 发送目标类型：1表示个人
     */
    private String targetType = "1";
    /**
     * 发送目标：邮箱
     */
    private List<String> target;
    /**
     * 模本类容
     */
    private List<ExtendsInfoDTO> extendsInfo;
    /**
     * 模板类型：短信平台中定义的模板id
     */
    private String templateType;
    /**
     * 消息优先级
     * 1-3(1最低，3最高），
     * messagetype为10001，传3
     * messagetype为20001，传2
     * messagetype为300o1，传1
     */
    private String priority = "3";
    /**
     * 邮件主题
     */
    private String title;

    public String getChannel() {
        return channel;
    }

    public void setChannel(String channel) {
        this.channel = channel;
    }

    public String getSubChannel() {
        return subChannel;
    }

    public void setSubChannel(String subChannel) {
        this.subChannel = subChannel;
    }

    public String getMessageType() {
        return messageType;
    }

    public void setMessageType(String messageType) {
        this.messageType = messageType;
    }

    public String getComcode() {
        return comcode;
    }

    public void setComcode(String comcode) {
        this.comcode = comcode;
    }

    public String getTargetType() {
        return targetType;
    }

    public void setTargetType(String targetType) {
        this.targetType = targetType;
    }

    public List<String> getTarget() {
        return target;
    }

    public void setTarget(List<String> target) {
        this.target = target;
    }

    public List<ExtendsInfoDTO> getExtendsInfo() {
        return extendsInfo;
    }

    public void setExtendsInfo(List<ExtendsInfoDTO> extendsInfo) {
        this.extendsInfo = extendsInfo;
    }

    public String getTemplateType() {
        return templateType;
    }

    public void setTemplateType(String templateType) {
        this.templateType = templateType;
    }

    public String getPriority() {
        return priority;
    }

    public void setPriority(String priority) {
        this.priority = priority;
    }

    public String getTitle() {
        return title;
    }

    public void setTitle(String title) {
        this.title = title;
    }
}
