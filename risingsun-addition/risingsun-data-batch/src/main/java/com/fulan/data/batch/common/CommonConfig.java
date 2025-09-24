package com.fulan.data.batch.common;


import org.springframework.stereotype.Component;

@Component

public class CommonConfig {
    /**
     *
     */
    private String smsUrl;

    private double siteSurveyHumanInjuries;  //现场查勘（复勘）人伤
    private  double siteSurveyNotHumanInjuries;  //现场查勘（复勘）非人伤
    private double onlineSurvey; //线上查勘
    private  double zeroSubmit; //0提交
    private  double zeroOneSubmit;  //0-1万f
    private double oneThreeSubmit; //1万-3万
    private double threeTenSubmit; //3万-10万
    private  double tenAboveSubmit;  //10万以上

    public String getSmsUrl() {
        return smsUrl;
    }

    public void setSmsUrl(String smsUrl) {
        this.smsUrl = smsUrl;
    }
}
