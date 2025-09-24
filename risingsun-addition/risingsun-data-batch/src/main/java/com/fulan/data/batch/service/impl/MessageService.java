package com.fulan.data.batch.service.impl;


import com.fulan.core.base.util.DateUtil;
import com.fulan.data.batch.entity.email.EmailRequestBodyDTO;
import com.fulan.data.batch.entity.email.EmailRequestHeadDTO;
import com.fulan.data.batch.entity.email.SendTemplateEmailDTO;
import com.fulan.data.batch.entity.sms.ExtendsInfoDTO;
import com.fulan.data.batch.entity.sms.MessageRequestBodyDTO;
import com.fulan.data.batch.entity.sms.MessageRequestHeadDTO;
import com.fulan.data.batch.entity.sms.SendTemplateMessageDTO;
import com.fulan.data.batch.entity.sms.SmsResponseDTO;
import com.fulan.data.batch.gson.NullToEmptyAdapterFactory;
import com.fulan.data.batch.util.HttpClientUtil;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;

/**
 * 消息发送服务类
 */

public class MessageService {
    /**
     * 模板短信发送
     * 返回参数:-1：表示请求失败，1：成功，2：esb返回失败
     *
     * @param target      发送目标：手机号
     * @param type        模板类型：短信平台中定义的模板id
     * @param extendsInfo 具体参数
     *                    参数格式：[{
     *                    "key":"0",
     *                    "value":"test"
     *                    },{
     *                    "key":"1",
     *                    "value":"13888888888"
     *                    }]
     * @return
     */
    public String sendTemplateMessage(String target, String type, List<ExtendsInfoDTO> extendsInfo) {
        String url = "http://10.1.11.115:8080/daditestgroup/ccicsit/sendtemplatemessageservicerest/Restful";
        Gson gson = new GsonBuilder().serializeNulls().registerTypeAdapterFactory(new NullToEmptyAdapterFactory<Object>()).create();
        Gson gs = new Gson();
        if (StringUtils.isEmpty(target)) {
            return "-1";
        }
        //封装参数
        SendTemplateMessageDTO sendTemplateMessageDTO = new SendTemplateMessageDTO();
        MessageRequestBodyDTO requestBodyDTO = new MessageRequestBodyDTO();
        MessageRequestHeadDTO requestHeadDTO = new MessageRequestHeadDTO();
        sendTemplateMessageDTO.setRequestBody(requestBodyDTO);
        sendTemplateMessageDTO.setRequestHead(requestHeadDTO);
        sendTemplateMessageDTO.getRequestBody().setExtendsInfo(extendsInfo);
        sendTemplateMessageDTO.getRequestBody().setTarget(target);
        sendTemplateMessageDTO.getRequestBody().setTemplateType(type);

        System.out.println("开始调用esb短信模板接口：" + gson.toJson(sendTemplateMessageDTO));
        String result = HttpClientUtil.sendJsonStr(url, gson.toJson(sendTemplateMessageDTO));
        if (StringUtils.isEmpty(result)) {
            return "-1";
        }
        System.out.println("调用esb短信模板接口结束：" + result);
        SmsResponseDTO smsResponseDTO = gs.fromJson(result, SmsResponseDTO.class);
        //0 - 成功, 1 - ESB失败(不允许应用返回）, 2 - 应用处理失败
        if ("0".equals(smsResponseDTO.getResponseHead().getStatus())) {
            return "1";
        } else {
            return "2";
        }
    }


    /**
     * 模板邮件发送
     * 返回参数:-1：表示请求失败，1：成功，2：esb返回失败
     *
     * @param target      发送目标：邮箱列表
     * @param type        模板类型：平台中定义的模板id    claimmon50
     * @param extendsInfo 具体参数
     *                    参数格式：[{
     *                    "key":"0",
     *                    "value":"test"
     *                    },{
     *                    "key":"1",
     *                    "value":"13888888888"
     *                    }]
     * @param title       邮件标题
     * @return
     */
    public String sendEmailMessage(List<String> target, String type, List<ExtendsInfoDTO> extendsInfo, String title) {
        String url = "http://10.1.11.115:8080/daditestgroup/ccicsit/sendtemplatemessageservicerest/Restful";
        Gson gson = new GsonBuilder().serializeNulls().registerTypeAdapterFactory(new NullToEmptyAdapterFactory<Object>()).create();
        if (StringUtils.isEmpty(target)) {
            return "-1";
        }
        //封装参数
        SendTemplateEmailDTO sendTemplateEmailDTO = new SendTemplateEmailDTO();
        EmailRequestBodyDTO requestBodyDTO = new EmailRequestBodyDTO();
        EmailRequestHeadDTO requestHeadDTO = new EmailRequestHeadDTO();
        sendTemplateEmailDTO.setRequestBody(requestBodyDTO);
        sendTemplateEmailDTO.setRequestHead(requestHeadDTO);
        sendTemplateEmailDTO.getRequestBody().setExtendsInfo(extendsInfo);
        sendTemplateEmailDTO.getRequestBody().setTarget(target);
        sendTemplateEmailDTO.getRequestBody().setTemplateType(type);
        sendTemplateEmailDTO.getRequestBody().setTitle(title);

        Gson gson1 = new Gson();
        System.out.println("开始调用esb短信模板接口：" + gson1.toJson(sendTemplateEmailDTO));
        String result = HttpClientUtil.sendJsonStr(url, gson.toJson(sendTemplateEmailDTO));
        if (StringUtils.isEmpty(result)) {
            return "-1";
        }
        System.out.println("调用esb短信模板接口结束：" + result);

        SmsResponseDTO smsResponseDTO = gson1.fromJson(result, SmsResponseDTO.class);
        //0 - 成功, 1 - ESB失败(不允许应用返回）, 2 - 应用处理失败
        if ("0".equals(smsResponseDTO.getResponseHead().getStatus())) {
            return "1";
        } else {
            return "2";
        }
    }

    public static void main(String[] args) {
        String[] emails = {"liyang3rd@ccic-net.com.cn","LazyCatLee@outlook.com"};
        List<String> emailList = Arrays.asList(emails);
        String type = "claimmon50";
        String title = "KAFKA积压监控";
        MessageService ms = new MessageService();

        List<ExtendsInfoDTO> extendsInfoList = new ArrayList<>();
        ExtendsInfoDTO param1 = new ExtendsInfoDTO("1", DateUtil.DateToString(new Date(), DateUtil.PATTERN_DATE_TIME));
        ExtendsInfoDTO param2 = new ExtendsInfoDTO("2", "TEST_TOPIC1=2000000000 TEST_TOPIC=1000000000");
        extendsInfoList.add(param1);
        extendsInfoList.add(param2);
        ms.sendEmailMessage(emailList, type, extendsInfoList, title);
    }

}
